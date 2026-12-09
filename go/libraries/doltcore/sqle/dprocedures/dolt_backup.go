// Copyright 2022 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dprocedures

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqlserver"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/datas/pull"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/types"
)

const (
	DoltBackupProcedureName = "dolt_backup"

	DoltBackupParamAdd     = "add"
	DoltBackupParamRemove  = "remove"
	DoltBackupParamRm      = "rm"
	DoltBackupParamSync    = "sync"
	DoltBackupParamSyncUrl = "sync-url"
	DoltBackupParamRestore = "restore"
)

var awsParamsUsage = []string{
	fmt.Sprintf("--%s=<region>", dbfactory.AWSRegionParam),
	fmt.Sprintf("--%s=<type>", dbfactory.AWSCredsTypeParam),
	fmt.Sprintf("--%s=<file>", dbfactory.AWSCredsFileParam),
	fmt.Sprintf("--%s=<profile>", dbfactory.AWSCredsProfile),
}

// doltBackup implements backup operations for Dolt databases. It routes |args| to the appropriate operation handler
// based on the first argument. The procedure requires superuser privileges and write access to the current database.
// Supported operations are: add, remove/rm, sync, sync-url, and restore.
func doltBackup(ctx *sql.Context, args ...string) (sql.RowIter, error) {
	apr, err := cli.CreateBackupArgParser().Parse(args)
	if err != nil {
		return nil, err
	}

	if apr.NArg() == 0 || (apr.NArg() == 1 && apr.Contains(cli.VerboseFlag)) {
		return nil, fmt.Errorf("use '%s' table to list backups", doltdb.BackupsTableName)
	}

	var dbName string
	funcParam := apr.Arg(0)
	if funcParam != DoltBackupParamRestore {
		dbName = ctx.GetCurrentDatabase()
		if dbName == "" {
			return nil, fmt.Errorf("empty database name")
		}
	}

	err = branch_control.CheckAccess(ctx, branch_control.Permissions_Write)
	if err != nil {
		return nil, err
	}

	if sqlserver.RunningInServerMode() && apr.ContainsAny(cli.AwsParams...) {
		return nil, fmt.Errorf("AWS parameters are unavailable when running in server mode")
	}

	doltSess := dsess.DSessFromSess(ctx.Session)
	dbData, ok := doltSess.GetDbData(ctx, dbName)
	if !ok && funcParam != DoltBackupParamRestore {
		return nil, sql.ErrDatabaseNotFound.New(dbName)
	}

	// Pruning is only performed as part of a sync.
	if apr.Contains(cli.PruneWithGracePeriod) && funcParam != DoltBackupParamSync && funcParam != DoltBackupParamSyncUrl {
		return nil, fmt.Errorf("--%s is only supported with '%s' and '%s'", cli.PruneWithGracePeriod, DoltBackupParamSync, DoltBackupParamSyncUrl)
	}

	switch funcParam {
	case DoltBackupParamAdd:
		if apr.NArg() != 3 {
			return nil, errDoltBackupUsage(funcParam, []string{"name", "url"}, awsParamsUsage)
		}
		err = doltBackupAdd(ctx, dbData, doltSess, apr)
	case DoltBackupParamRemove, DoltBackupParamRm:
		if apr.NArg() != 2 {
			return nil, errDoltBackupUsage(funcParam, []string{"name"}, nil)
		}
		name := apr.Arg(1)
		err = dbData.Rsw.RemoveBackup(ctx, name)
	case DoltBackupParamSync:
		if apr.NArg() != 2 {
			return nil, errDoltBackupUsage(funcParam, []string{"name"}, nil)
		}
		err = doltBackupSync(ctx, dbData, doltSess, apr)
	case DoltBackupParamSyncUrl:
		if apr.NArg() != 2 {
			return nil, errDoltBackupUsage(funcParam, []string{"remote_url"}, awsParamsUsage)
		}
		err = doltBackupSyncUrl(ctx, dbData, doltSess, apr)
	case DoltBackupParamRestore:
		if apr.NArg() != 3 {
			forceParamUsage := []string{fmt.Sprintf("--%s", cli.ForceFlag)}
			return nil, errDoltBackupUsage(funcParam, []string{"remote_url", "new_db_name"}, append(forceParamUsage, awsParamsUsage...))
		}
		err = doltBackupRestore(ctx, dbData, doltSess, apr)
	default:
		return nil, fmt.Errorf("unrecognized %s parameter '%s'", DoltBackupProcedureName, funcParam)
	}

	return rowToIter(int64(0)), err
}

// doltBackupAdd adds a new backup entry with the name and URL specified in |apr|. The URL is normalized to an absolute
// path. AWS parameters are extracted from command-line flags in |apr| if present, otherwise they are loaded from
// session variables if the URL scheme matches.
func doltBackupAdd(ctx *sql.Context, dbData env.DbData[*sql.Context], dsess *dsess.DoltSession, apr *argparser.ArgParseResults) error {
	backupName := apr.Arg(1)
	backupUrlScheme, backupUrl, err := newAbsRemoteUrl(dsess, apr.Arg(2))
	if err != nil {
		return err
	}

	backupParams, err := newParams(apr, backupUrl, backupUrlScheme)
	if err != nil {
		return err
	}

	if len(backupParams) == 0 && backupUrlScheme == dbfactory.AWSScheme {
		backupParams, err = newParamsWithAwsSessionVars(ctx, backupUrlScheme)
		if err != nil {
			return err
		}
	}

	backupRemote := env.NewRemote(backupName, backupUrl, backupParams)
	err = dbData.Rsw.AddBackup(backupRemote)
	return err
}

// doltBackupSync syncs the current database to an existing backup identified by name in |apr|. The backup is looked up
// from the repository state via |dbData.Rsr|. The sync operation copies all roots from the current database to the
// backup location, overwriting any existing data.
func doltBackupSync(ctx *sql.Context, dbData env.DbData[*sql.Context], dsess *dsess.DoltSession, apr *argparser.ArgParseResults) error {
	backupName := apr.Arg(1)

	pruneGrace, err := backupPruneGracePeriod(apr)
	if err != nil {
		return err
	}

	backups, err := dbData.Rsr.GetBackups()
	if err != nil {
		return err
	}

	backupRemote, ok := backups.Get(backupName)
	if !ok {
		return env.ErrBackupNotFound.New(backupName)
	}

	return syncRemote(ctx, dbData, dsess, backupRemote, pruneGrace)
}

// backupPruneGracePeriod returns the grace period requested by --prune-with-grace-period, or 0 if the option was not
// supplied. An unparseable or too-short duration is an error.
func backupPruneGracePeriod(apr *argparser.ArgParseResults) (time.Duration, error) {
	graceStr, ok := apr.GetValue(cli.PruneWithGracePeriod)
	if !ok {
		return 0, nil
	}
	return cli.ParseBackupPruneGracePeriod(graceStr)
}

// doltBackupSyncUrl syncs the current database to a remote URL specified in |apr| without requiring the remote to exist
// in the backups list. The URL is normalized to an absolute path. AWS parameters are extracted from command-line flags
// in |apr| if present, otherwise they are loaded from session variables if the URL scheme matches. The sync operation
// copies all roots from the current database to the remote location, overwriting any existing data.
func doltBackupSyncUrl(ctx *sql.Context, dbData env.DbData[*sql.Context], dsess *dsess.DoltSession, apr *argparser.ArgParseResults) error {
	pruneGrace, err := backupPruneGracePeriod(apr)
	if err != nil {
		return err
	}

	remoteUrlScheme, remoteUrl, err := newAbsRemoteUrl(dsess, apr.Arg(1))
	if err != nil {
		return err
	}

	remoteParams, err := newParams(apr, remoteUrl, remoteUrlScheme)
	if err != nil {
		return err
	}

	if len(remoteParams) == 0 && remoteUrlScheme == dbfactory.AWSScheme {
		remoteParams, err = newParamsWithAwsSessionVars(ctx, remoteUrlScheme)
		if err != nil {
			return err
		}
	}

	remote := env.NewRemote(DoltBackupParamSyncUrl, remoteUrl, remoteParams)
	return syncRemote(ctx, dbData, dsess, remote, pruneGrace)
}

// doltBackupRestore clones a database from the remote URL specified in |apr| into a new database with the name
// specified. The URL is normalized to an absolute path. AWS parameters are extracted from command-line flags in |apr|
// if present. If no command-line parameters are provided, AWS parameters are loaded from session variables if the URL
// scheme matches.
//
// If the target database already exists, the restore operation fails unless the --force flag is provided, in which case
// the existing database is dropped before cloning.
func doltBackupRestore(ctx *sql.Context, dbData env.DbData[*sql.Context], dsess *dsess.DoltSession, apr *argparser.ArgParseResults) error {
	remoteUrlScheme, remoteUrl, err := newAbsRemoteUrl(dsess, apr.Arg(1))
	if err != nil {
		return err
	}

	remoteParams, err := newParams(apr, remoteUrl, remoteUrlScheme)
	if err != nil {
		return err
	}

	if len(remoteParams) == 0 && remoteUrlScheme == dbfactory.AWSScheme {
		remoteParams, err = newParamsWithAwsSessionVars(ctx, remoteUrlScheme)
		if err != nil {
			return err
		}
	}

	remote := env.NewRemote(DoltBackupParamRestore, remoteUrl, remoteParams)

	remoteDb, err := dsess.Provider().GetRemoteDB(ctx, types.Format_DOLT, remote)
	if err != nil {
		return err
	}
	// Close the source backup database after restore to release its file descriptors; see the equivalent
	// comment in syncRemote. Note that remoteDb is only the source being read from — the restored
	// database (lookupDbName) is a separate database created via [dsess.DoltSessionProvider.CreateDatabase]
	// and follows the normal caching path.
	defer remoteDb.Close()

	lookupDbName := apr.Arg(2)
	hasLookupDb := dsess.Provider().HasDatabase(ctx, lookupDbName)
	// We can't only check the databases from memory since this command can be run from subdirectories.
	fileSys := dsess.GetFileSystem()
	lookupDbInFileSys, _ := fileSys.Exists(lookupDbName)
	forceRestore := apr.Contains(cli.ForceFlag)
	if (hasLookupDb || lookupDbInFileSys) && !forceRestore {
		return fmt.Errorf("database '%s' already exists, use '--%s' to overwrite", lookupDbName, cli.ForceFlag)
	}

	// Don't drop a database this transaction is writing to. A running statement, such as one whose trigger called this,
	// would flush its writes into the restored database.
	if hasLookupDb && dsess.IsWritingDatabase(lookupDbName) {
		return fmt.Errorf("cannot restore over database '%s' while the current transaction is writing to it", lookupDbName)
	}

	// Check the source before dropping anything, so that a missing backup doesn't leave an empty database behind.
	remoteRoot, err := remoteDb.NomsRoot(ctx)
	if err != nil {
		return err
	}
	if remoteRoot.IsEmpty() {
		return fmt.Errorf("no backup found at '%s'", remoteUrl)
	}

	// With --force the existing database is replaced. Download and verify the backup into a staging database first, so
	// that a failed or corrupt download leaves the existing database intact.
	srcDb := remoteDb
	if hasLookupDb || lookupDbInFileSys {
		stagingDb, cleanup, err := stageBackup(ctx, remoteDb, fileSys.TempDir(), dsess.Username(), dsess.Email())
		if err != nil {
			return err
		}
		defer cleanup()
		srcDb = stagingDb
	}

	if hasLookupDb {
		err = dsess.Provider().DropDatabase(ctx, lookupDbName)
		if err != nil {
			return err
		}
	}

	if lookupDbInFileSys && !hasLookupDb {
		err = fileSys.Delete(lookupDbName, forceRestore)
		if err != nil {
			return err
		}
	}

	err = dsess.Provider().CreateDatabase(ctx, lookupDbName)
	if err != nil {
		return err
	}

	newDb, _, err := dsess.Provider().SessionDatabase(ctx, lookupDbName)
	if err != nil {
		return err
	}

	// Unlike CloneDatabaseFromRemote which clones tracking branches (remote refs), we need all local changes.
	pull.WithDiscardingStatsCh(func(statsCh chan pull.Stats) {
		err = actions.SyncRoots(ctx, srcDb, newDb.DbData().Ddb, fileSys.TempDir(), actions.SyncRootsDBRelationshipUnrelated, statsCh)
	})
	if err == nil {
		// XXX: Old SyncRoots ProgStarter behavior.
		cli.Println()
	}
	return err
}

// stageBackup copies |remoteDb| into a new database in a temporary directory under |tempDir|, which verifies every
// table file of the backup without touching any existing database. The caller must call the returned cleanup function
// once it is done with the staging database, which closes it and deletes its directory.
func stageBackup(ctx *sql.Context, remoteDb *doltdb.DoltDB, tempDir, name, email string) (*doltdb.DoltDB, func(), error) {
	dir, err := os.MkdirTemp(tempDir, "dolt-restore-")
	if err != nil {
		return nil, nil, err
	}

	// Keep the staging database out of the singleton cache so that closing it releases its files.
	params := map[string]any{dbfactory.DisableSingletonCacheParam: struct{}{}}
	stagingDb, err := doltdb.LoadDoltDBWithParams(ctx, remoteDb.Format(), earl.FileUrlFromPath(dir, os.PathSeparator), filesys.LocalFS, params)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, nil, err
	}
	cleanup := func() {
		_ = stagingDb.Close()
		_ = os.RemoveAll(dir)
	}

	// A store with an empty root skips checking the table files added to it, so a corrupt backup would copy cleanly.
	// Write an initial commit first, as for a newly created database, so that the copy verifies every chunk.
	err = stagingDb.WriteEmptyRepo(ctx, env.DefaultInitBranch, name, email)
	if err != nil {
		cleanup()
		return nil, nil, err
	}

	pull.WithDiscardingStatsCh(func(statsCh chan pull.Stats) {
		err = actions.SyncRoots(ctx, remoteDb, stagingDb, tempDir, actions.SyncRootsDBRelationshipUnrelated, statsCh)
	})
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return stagingDb, cleanup, nil
}

// syncRemote syncs the roots from |dbData| to the remote specified by |remote|. It prepares the remote database
// location using [dbfactory.PrepareDB], which creates directories for file:// URLs if they do not exist. The sync
// operation copies all chunks from the source database to the destination, effectively overwriting the destination
// to match the source.
//
// If |pruneGrace| is non-zero, prune stale table files in the destination before running the sync.
func syncRemote(ctx *sql.Context, dbData env.DbData[*sql.Context], dsess *dsess.DoltSession, remote env.Remote, pruneGrace time.Duration) error {
	params := make(map[string]any, len(remote.Params))
	for k, v := range remote.Params {
		params[k] = v
	}

	// This fails with unsupported schemes (i.e. http[s]), but in such cases we shouldn't have to prepare the database.
	// We primarily use this to initialize the directory for file URLs without a directory.
	_ = dbfactory.PrepareDB(ctx, dbData.Ddb.Format(), remote.Url, params)

	destDb, err := dsess.Provider().GetRemoteDB(ctx, dbData.Ddb.Format(), remote)
	if err != nil {
		return err
	}
	// Close the backup database after the sync to release all file descriptors it holds. Without this,
	// the process retains open file descriptors on the backup directory until exit. On network filesystems
	// such as NFS, open file descriptors prevent the backup directory from being deleted even after
	// dolt_backup remove.
	defer destDb.Close()

	if pruneGrace > 0 {
		pruneBackupDestination(ctx, destDb, remote, pruneGrace)
	}

	pull.WithDiscardingStatsCh(func(statsCh chan pull.Stats) {
		err = actions.SyncRoots(ctx, dbData.Ddb, destDb, dsess.GetFileSystem().TempDir(), actions.SyncRootsDBRelationshipUnknown, statsCh)
	})
	if err == nil {
		// XXX: Old SyncRoots ProgStarter behavior.
		cli.Println()
	}
	if err != nil && !errors.Is(err, pull.ErrDBUpToDate) {
		return err
	}

	return nil
}

// pruneBackupDestination reclaims unreferenced table files in |destDb|. Nothing is removed if
// anything in the destination has been modified within |grace|.
//
// Failures are reported and swallowed. Pruning is best effort.
func pruneBackupDestination(ctx *sql.Context, destDb *doltdb.DoltDB, remote env.Remote, grace time.Duration) {
	stats, err := destDb.PruneUnreferencedTableFilesWithGrace(ctx, grace)
	switch {
	case errors.Is(err, nbs.ErrGracePruneUnsupported):
		ctx.GetLogger().Warnf("dolt_backup: --%s is not supported for %s; only file:// backups can be pruned",
			cli.PruneWithGracePeriod, remote.Url)
	case err != nil:
		ctx.GetLogger().Warnf("dolt_backup: pruning %s failed, continuing with sync: %v", remote.Url, err)
	default:
		ctx.GetLogger().Infof("dolt_backup: pruned %s: %s", remote.Url, stats)
		if stats.FilesDeleted > 0 || len(stats.Skipped) > 0 {
			cli.Printf("Pruning %s: %s\n", remote.Url, stats)
		}
	}
}

// newParams extracts AWS-specific parameters from command-line flags in |apr| if |urlScheme| is AWS. If the scheme is
// not AWS, it verifies that no AWS parameters are present in |apr|.
func newParams(apr *argparser.ArgParseResults, url string, urlScheme string) (map[string]string, error) {
	params := map[string]string{}

	isGitRemote := urlScheme == dbfactory.GitFileScheme || urlScheme == dbfactory.GitHTTPScheme || urlScheme == dbfactory.GitHTTPSScheme || urlScheme == dbfactory.GitSSHScheme
	if !isGitRemote {
		if _, ok := apr.GetValue("ref"); ok {
			return nil, fmt.Errorf("error: --ref is only supported for git remotes")
		}
	}

	var err error
	switch urlScheme {
	case dbfactory.AWSScheme:
		err = cli.AddAWSParams(url, apr, params)
	case dbfactory.OSSScheme:
		// TODO(elianddb): This func mainly interfaces with apr to set the OSS key-vals in params, but the backup arg
		//  parser does not include any OSS-related flags? I'm guessing they must be processed elsewhere?
		err = cli.AddOSSParams(url, apr, params)
	case dbfactory.GitFileScheme, dbfactory.GitHTTPScheme, dbfactory.GitHTTPSScheme, dbfactory.GitSSHScheme:
		err = cli.VerifyNoAwsParams(apr)
		if ref, ok := apr.GetValue("ref"); ok {
			ref = strings.TrimSpace(ref)
			if ref == "" {
				return nil, fmt.Errorf("error: --ref cannot be empty")
			}
			params[dbfactory.GitRefParam] = ref
		}
	default:
		err = cli.VerifyNoAwsParams(apr)
	}
	return params, err
}

// newParamsWithAwsSessionVars extracts AWS-specific parameters from read-only session variables in |ctx|. It reads
// aws_credentials_file, aws_credentials_profile, and aws_credentials_region session variables and builds a parameter
// map. If URL scheme is not AWS, an empty parameter map is returned.
func newParamsWithAwsSessionVars(ctx *sql.Context, urlScheme string) (map[string]string, error) {
	params := map[string]string{}

	credsFile, err := ctx.Session.GetSessionVariable(ctx, dsess.AwsCredsFile)
	if err != nil {
		return nil, err
	}
	credsFileStr, isStr := credsFile.(string)
	if isStr && len(credsFileStr) > 0 {
		params[dbfactory.AWSCredsFileParam] = credsFileStr
	}

	credsProfile, err := ctx.Session.GetSessionVariable(ctx, dsess.AwsCredsProfile)
	if err != nil {
		return nil, err
	}
	profStr, isStr := credsProfile.(string)
	if isStr && len(profStr) > 0 {
		params[dbfactory.AWSCredsProfile] = profStr
	}

	credsRegion, err := ctx.Session.GetSessionVariable(ctx, dsess.AwsCredsRegion)
	if err != nil {
		return nil, err
	}
	regionStr, isStr := credsRegion.(string)
	if isStr && len(regionStr) > 0 {
		params[dbfactory.AWSRegionParam] = regionStr
	}

	return params, nil
}

// newAbsRemoteUrl normalizes the |url| to an absolute path and returns the URL scheme and the normalized URL. It loads
// the Dolt CLI configuration from the filesystem accessible via |dsess| and uses GetAbsRemoteUrl to perform the
// normalization. HTTPS URLs without an explicit scheme default to the configured remotes API host.
func newAbsRemoteUrl(dsess *dsess.DoltSession, url string) (string, string, error) {
	if url == "" {
		return "", "", env.ErrBackupInvalidUrl.New(url)
	}
	config, err := env.LoadDoltCliConfig(env.GetCurrentUserHomeDir, dsess.GetFileSystem())
	if err != nil {
		return "", "", err
	}
	return env.GetAbsRemoteUrl(dsess.GetFileSystem(), config, url)
}

// errDoltBackupUsage constructs a usage error message for the dolt_backup procedure. It formats |funcParam| as the
// operation, |requiredParams| as required positional arguments, and |optionalParams| as optional flag arguments. The
// resulting error message follows the format:
// "usage: dolt_backup('<param>', '<required1>', ..., ['<optional1>'], ...)".
func errDoltBackupUsage(funcParam string, requiredParams, optionalParams []string) error {
	var builder strings.Builder

	builder.WriteString("usage: ")
	builder.WriteString(DoltBackupProcedureName)
	builder.WriteString("('")
	builder.WriteString(funcParam)
	builder.WriteByte('\'')

	for _, req := range requiredParams {
		builder.WriteString(", '")
		builder.WriteString(req)
		builder.WriteByte('\'')
	}

	for _, opt := range optionalParams {
		builder.WriteString(", ['")
		builder.WriteString(opt)
		builder.WriteString("']")
	}

	builder.WriteByte(')')

	return errors.New(builder.String())
}
