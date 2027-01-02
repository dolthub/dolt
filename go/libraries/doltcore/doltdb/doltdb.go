// Copyright 2019 Dolthub, Inc.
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

package doltdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/gen/fb/serial"
	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/datas/pull"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

const (
	// Working and Staged identifiers refer to the working and staged roots in special circumstances where
	// we expect to resolve a commit spec, but need working or staged
	Working = "WORKING"
	Staged  = "STAGED"

	CreationBranch = "create"

	// 1GB.
	defaultTargetFileSize = 1 << 30
)

var (
	// Keep the most recently materialized commits cached.
	//
	// This was bumped from 10,000 due to an operational issue
	// on idearoom's hosted instance on 2026/02/27.
	//
	// The cache we use grows in size up to this maximum.
	// Falling off the cache size can cause a performance cliff
	// for applications which run lots of dolt_log queries.
	//
	// This can currently be override by the environment variable
	// `DOLT_COMMIT_CACHE_SIZE`. See below.
	commitCacheSize int = 1024 * 1024
)

var ErrMissingDoltDataDir = errors.New("missing dolt data directory")

// LocalDirDoltDB stores the db in the current directory
var LocalDirDoltDB = "file://./" + dbfactory.DoltDataDir
var LocalDirStatsDB = "file://./" + dbfactory.DoltStatsDir

// InMemDoltDB stores the DoltDB db in memory and is primarily used for testing
var InMemDoltDB = "mem://"

var ErrNoRootValAtHash = errors.New("there is no dolt root value at that hash")
var ErrCannotDeleteLastBranch = errors.New("cannot delete the last branch")

func init() {
	overrideCommitCacheSizeStr := os.Getenv("DOLT_COMMIT_CACHE_SIZE")
	if overrideCommitCacheSizeStr != "" {
		overrideCommitCacheSize, err := strconv.Atoi(overrideCommitCacheSizeStr)
		if err == nil && overrideCommitCacheSize > 0 {
			commitCacheSize = overrideCommitCacheSize
		}

	}
}

// TableResolver allows the user of a DoltDB to configure how table names are resolved on roots.
// This is useful because the user-backed system table dolt_nonlocal_tables allows table names to resolve to
// tables on other refs, but sqle.Database is necessary to resolve those refs.
type TableResolver interface {
	ResolveTableInsensitive(ctx *sql.Context, root RootValue, tblName TableName) (trueTableName TableName, table *Table, found bool, err error)
	ResolveTable(ctx *sql.Context, root RootValue, tblName TableName) (table *Table, found bool, err error)
}

type SimpleTableResolver struct{}

var _ TableResolver = SimpleTableResolver{}

func (t SimpleTableResolver) ResolveTableInsensitive(ctx *sql.Context, root RootValue, tblName TableName) (trueTableName TableName, table *Table, exists bool, err error) {
	trueTableNameString, exists, err := root.ResolveTableName(ctx, tblName)
	if err != nil || !exists {
		return TableName{}, nil, false, err
	}
	trueTableName = TableName{
		Name:   trueTableNameString,
		Schema: tblName.Schema,
	}
	table, exists, err = root.GetTable(ctx, trueTableName)
	return trueTableName, table, exists, err
}

func (t SimpleTableResolver) ResolveTable(ctx *sql.Context, root RootValue, tblName TableName) (table *Table, exists bool, err error) {
	return root.GetTable(ctx, tblName)
}

// DoltDB wraps access to the underlying noms database and hides some of the details of the underlying storage.
type DoltDB struct {
	db  hooksDatabase
	vrw types.ValueReadWriter
	ns  tree.NodeStore

	// databaseName holds the name of the database for this DoltDB instance. Note that this name may not be
	// populated for all DoltDB instances. For filesystem based databases, the database name is determined
	// by looking through the filepath in reverse, finding the first .dolt directory, and then taking the
	// parent directory as the database name. For non-filesystem based databases, the database name will not
	// currently be populated.
	databaseName string

	// Keep a LRU Cache of materialized commits to speed up future commit resolutions
	commitCache *lru.Cache[hash.Hash, *OptionalCommit]
}

// IsWorkingSetRef reports whether |ref| identifies the working set or staging area rather than a commit.
func IsWorkingSetRef(ref string) bool {
	return ref == Working || ref == Staged
}

// DoltDBFromCS creates a DoltDB from a noms chunks.ChunkStore
func DoltDBFromCS(cs chunks.ChunkStore, databaseName string) (*DoltDB, error) {
	vrw := types.NewValueStore(cs)
	ns := tree.NewNodeStore(cs)
	db := datas.NewTypesDatabase(vrw, ns)
	commitCache, err := lru.New[hash.Hash, *OptionalCommit](commitCacheSize)
	if err != nil {
		return nil, err
	}
	ret := &DoltDB{
		db:           hooksDatabase{Database: db, hooks: newCommitHooks()},
		vrw:          vrw,
		ns:           ns,
		databaseName: databaseName,
		commitCache:  commitCache,
	}
	ret.db.db = ret
	return ret, nil
}

// GetDatabaseName returns the name of the database.
// Note: This can return an empty string if the database name is not populated.
func (ddb *DoltDB) GetDatabaseName() string {
	return ddb.databaseName
}

// ExposeDatabaseFromDoltDB unwraps a DoltDB to a datas.Database.
// This method should really only be used in cases where we need to get to the internals of the database, such
// as scanning for corruption or migrating data formats. Generally avoid this function.
func ExposeDatabaseFromDoltDB(ddb *DoltDB) datas.Database {
	return ddb.db
}

// LoadDoltDB will acquire a reference to the underlying noms db.  If the Location is InMemDoltDB then a reference
// to a newly created in memory database will be used. If the location is LocalDirDoltDB, the directory must exist or
// this returns nil.
func LoadDoltDB(ctx context.Context, nbf *types.NomsBinFormat, urlStr string, fs filesys.Filesys) (*DoltDB, error) {
	return LoadDoltDBWithParams(ctx, nbf, urlStr, fs, nil)
}

func LoadDoltDBWithParams(ctx context.Context, nbf *types.NomsBinFormat, urlStr string, fs filesys.Filesys, params map[string]interface{}) (*DoltDB, error) {
	if params == nil {
		params = make(map[string]any)
	}

	if urlStr == LocalDirDoltDB {
		exists, isDir := fs.Exists(dbfactory.DoltDataDir)
		if !exists {
			return nil, ErrMissingDoltDataDir
		} else if !isDir {
			return nil, errors.New("file exists where the dolt data directory should be")
		}

		absPath, err := fs.Abs(dbfactory.DoltDataDir)
		if err != nil {
			return nil, err
		}

		urlStr = earl.FileUrlFromPath(filepath.ToSlash(absPath), os.PathSeparator)

		params[dbfactory.ChunkJournalParam] = struct{}{}
	}

	// Pull the database name out of the URL string. For filesystem-based databases (e.g. in-memory or disk-based
	// filesystem implementations), we can determine the database name by looking at the filesystem path. This
	// won't work for other storage schemes though.
	name := findParentDirectory(urlStr, ".dolt")

	params[dbfactory.DatabaseNameParam] = name

	db, vrw, ns, err := dbfactory.CreateDB(ctx, nbf, urlStr, params)
	if err != nil {
		return nil, err
	}

	commitCache, err := lru.New[hash.Hash, *OptionalCommit](commitCacheSize)
	if err != nil {
		return nil, err
	}

	ret := &DoltDB{
		db:           hooksDatabase{Database: db, hooks: newCommitHooks()},
		vrw:          vrw,
		ns:           ns,
		databaseName: name,
		commitCache:  commitCache,
	}
	ret.db.db = ret
	return ret, nil
}

// NomsRoot returns the hash of the noms dataset map
func (ddb *DoltDB) NomsRoot(ctx context.Context) (hash.Hash, error) {
	return datas.ChunkStoreFromDatabase(ddb.db).Root(ctx)
}

func (ddb *DoltDB) AccessMode() chunks.ExclusiveAccessMode {
	return datas.ChunkStoreFromDatabase(ddb.db).AccessMode()
}

// CommitRoot executes a chunkStore commit, atomically swapping the root hash of the database manifest
func (ddb *DoltDB) CommitRoot(ctx context.Context, current, last hash.Hash) (bool, error) {
	return datas.ChunkStoreFromDatabase(ddb.db).Commit(ctx, current, last)
}

func (ddb *DoltDB) Has(ctx context.Context, h hash.Hash) (bool, error) {
	return datas.ChunkStoreFromDatabase(ddb.db).Has(ctx, h)
}

func (ddb *DoltDB) CSMetricsSummary() string {
	return datas.GetCSStatSummaryForDB(ddb.db)
}

// WriteEmptyRepo will create initialize the given db with a master branch which points to a commit which has valid
// metadata for the creation commit, and an empty RootValue.
func (ddb *DoltDB) WriteEmptyRepo(ctx context.Context, initBranch, name, email string) error {
	return ddb.WriteEmptyRepoWithCommitMetaGenerator(ctx, initBranch, datas.MakeCommitMetaGenerator(name, email, datas.CommitNow()))
}

func (ddb *DoltDB) WriteEmptyRepoWithCommitMetaGenerator(ctx context.Context, initBranch string, commitMeta datas.CommitMetaGenerator) error {
	return ddb.WriteEmptyRepoWithCommitMetaGeneratorAndDefaultBranch(ctx, commitMeta, ref.NewBranchRef(initBranch))
}

func (ddb *DoltDB) WriteEmptyRepoWithCommitTimeAndDefaultBranch(
	ctx context.Context,
	name, email string,
	t time.Time,
	init ref.BranchRef,
) error {
	return ddb.WriteEmptyRepoWithCommitMetaGeneratorAndDefaultBranch(ctx, datas.MakeCommitMetaGenerator(name, email, t), init)
}

func (ddb *DoltDB) WriteEmptyRepoWithCommitMetaGeneratorAndDefaultBranch(
	ctx context.Context,
	commitMetaGenerator datas.CommitMetaGenerator,
	init ref.BranchRef,
) error {
	ds, err := ddb.db.GetDataset(ctx, CreationBranch)

	if err != nil {
		return err
	}

	if ds.HasHead() {
		return errors.New("database already exists")
	}

	rv, err := EmptyRootValue(ctx, ddb.vrw, ddb.ns)

	if err != nil {
		return err
	}

	rv, _, err = ddb.WriteRootValue(ctx, rv)

	if err != nil {
		return err
	}

	var firstCommit *datas.Commit
	for {
		cm, err := commitMetaGenerator.Next()
		if err != nil {
			return err
		}

		commitOpts := datas.CommitOptions{Meta: cm}

		cb := ref.NewInternalRef(CreationBranch)
		ds, err = ddb.db.GetDataset(ctx, cb.String())
		if err != nil {
			return err
		}

		firstCommit, err = ddb.db.BuildNewCommit(ctx, ds, rv.NomsValue(), commitOpts)
		if err != nil {
			return err
		}

		if commitMetaGenerator.IsGoodCommit(firstCommit) {
			break
		}
	}

	firstCommitDs, err := ddb.db.WriteCommit(ctx, ds, firstCommit)

	if err != nil {
		return err
	}

	ds, err = ddb.db.GetDataset(ctx, init.String())

	if err != nil {
		return err
	}

	headAddr, ok := firstCommitDs.MaybeHeadAddr()
	if !ok {
		return errors.New("commit without head")
	}

	_, err = ddb.db.SetHead(ctx, ds, headAddr, "")
	return err
}

// Close closes the database and the [CloseableCommitHook]s registered on it.
func (ddb *DoltDB) Close() error {
	hooksErr := ddb.db.hooks.close()
	return errors.Join(ddb.db.Close(), hooksErr)
}

// BeginUse marks the start of an operation on a DoltDB opened with
// [dbfactory.LongLivedHandleParam]. The caller must call |end| when the operation is over. It
// does nothing for any other DoltDB.
func (ddb *DoltDB) BeginUse() (end func()) {
	handle, ok := ddb.db.Database.(dbfactory.LongLivedHandle)
	if !ok {
		return func() {}
	}
	endUse := handle.BeginUse()
	return func() {
		if err := endUse(); err != nil {
			logrus.Warnf("failed to remove temporary files of remote database: %v", err)
		}
	}
}

func (ddb *DoltDB) Teardown(ctx context.Context) error {
	return datas.ChunkStoreFromDatabase(ddb.db).Teardown(ctx)
}

// GetHashForRefStr resolves a ref string (such as a branch name or tag) and resolves it to a hash.Hash.
func (ddb *DoltDB) GetHashForRefStr(ctx context.Context, ref string) (*hash.Hash, error) {
	if err := datas.ValidateDatasetId(ref); err != nil {
		return nil, fmt.Errorf("invalid ref format: %s", ref)
	}

	ds, err := ddb.db.GetDataset(ctx, ref)

	if err != nil {
		return nil, err
	}

	return hashOfCommit(ds, ref)
}

func (ddb *DoltDB) GetHashForRefStrByNomsRoot(ctx context.Context, ref string, nomsRoot hash.Hash) (*hash.Hash, error) {
	if err := datas.ValidateDatasetId(ref); err != nil {
		return nil, fmt.Errorf("invalid ref format: %s", ref)
	}

	ds, err := ddb.db.GetDatasetByRootHash(ctx, ref, nomsRoot)
	if err != nil {
		return nil, err
	}

	return hashOfCommit(ds, ref)
}

// hashOfCommit returns the hash of the commit at the head of the dataset provided
func hashOfCommit(ds datas.Dataset, ref string) (*hash.Hash, error) {
	if !ds.HasHead() {
		return nil, ErrBranchNotFound
	}

	if ds.IsTag() {
		_, commitHash, err := ds.HeadTag()
		if err != nil {
			return nil, err
		}
		return &commitHash, nil
	} else {
		commitHash, ok := ds.MaybeHeadAddr()
		if !ok {
			return nil, fmt.Errorf("Unable to load head for %s", ref)
		}
		return &commitHash, nil
	}
}

func getCommitValForRefStr(ctx context.Context, ddb *DoltDB, ref string) (*datas.Commit, error) {
	commitHash, err := ddb.GetHashForRefStr(ctx, ref)

	if err != nil {
		return nil, err
	}

	return datas.LoadCommitAddr(ctx, ddb.vrw, *commitHash)
}

func getCommitValForRefStrByNomsRoot(ctx context.Context, ddb *DoltDB, ref string, nomsRoot hash.Hash) (*datas.Commit, error) {
	commitHash, err := ddb.GetHashForRefStrByNomsRoot(ctx, ref, nomsRoot)

	if err != nil {
		return nil, err
	}

	return datas.LoadCommitAddr(ctx, ddb.vrw, *commitHash)
}

// findParentDirectory searches the components of the specified |path| looking for a directory
// named |targetDir| and returns the name of the parent directory for |targetDir|. The search
// starts from the deepest component of |path|, so if |path| contains |targetDir| multiple times,
// the parent directory of the last occurrence in |path| is returned.
func findParentDirectory(path string, targetDir string) string {
	base := filepath.Base(path)
	dir := filepath.Dir(path)

	if base == "." || dir == "." {
		return ""
	}

	switch base {
	case "":
		return base

	case targetDir:
		return filepath.Base(dir)

	default:
		return findParentDirectory(dir, targetDir)
	}
}

// Roots is a convenience struct to package up the three roots that most library functions will need to inspect and
// modify the working set. This struct is designed to be passed by value always: functions should take a Roots as a
// param and return a modified one.
//
// It contains three root values:
// Head: The root of the head of the current working branch
// Working: The root of the current working set
// Staged: The root of the staged value
//
// See doltEnvironment.Roots(context.Context)
type Roots struct {
	Head    RootValue
	Working RootValue
	Staged  RootValue
}

func (ddb *DoltDB) getHashFromCommitSpec(ctx context.Context, cs *CommitSpec, cwb ref.DoltRef, nomsRoot hash.Hash) (*hash.Hash, error) {
	switch cs.csType {
	case hashCommitSpec:
		parsedHash, ok := hash.MaybeParse(cs.baseSpec)
		if !ok {
			return nil, errors.New("invalid hash: " + cs.baseSpec)
		}
		return &parsedHash, nil
	case refCommitSpec:
		// For a ref in a CommitSpec, we have the following behavior.
		// If it starts with `refs/`, we look for an exact match before
		// we try any suffix matches. After that, we try a match on the
		// user supplied input, with the following four prefixes, in
		// order: `refs/`, `refs/heads/`, `refs/tags/`, `refs/remotes/`.
		candidates := []string{
			"refs/" + cs.baseSpec,
			"refs/heads/" + cs.baseSpec,
			"refs/tags/" + cs.baseSpec,
			"refs/remotes/" + cs.baseSpec,
		}
		if strings.HasPrefix(cs.baseSpec, "refs/") {
			candidates = []string{
				cs.baseSpec,
				"refs/" + cs.baseSpec,
				"refs/heads/" + cs.baseSpec,
				"refs/tags/" + cs.baseSpec,
				"refs/remotes/" + cs.baseSpec,
			}
		}
		for _, candidate := range candidates {
			var valueHash *hash.Hash
			var err error
			if nomsRoot.IsEmpty() {
				valueHash, err = ddb.GetHashForRefStr(ctx, candidate)
			} else {
				valueHash, err = ddb.GetHashForRefStrByNomsRoot(ctx, candidate, nomsRoot)
			}
			if err == nil {
				return valueHash, nil
			}
			if err != ErrBranchNotFound {
				return nil, err
			}
		}
		return nil, fmt.Errorf("%w: %s", ErrBranchNotFound, cs.baseSpec)
	case headCommitSpec:
		if cwb == nil {
			return nil, fmt.Errorf("cannot use a nil current working branch with a HEAD commit spec")
		}
		if nomsRoot.IsEmpty() {
			return ddb.GetHashForRefStr(ctx, cwb.String())
		} else {
			return ddb.GetHashForRefStrByNomsRoot(ctx, cwb.String(), nomsRoot)
		}
	default:
		panic("unrecognized commit spec csType: " + cs.csType)
	}
}

// Resolve takes a CommitSpec and returns a Commit, or an error if the commit cannot be found.
// If the CommitSpec is HEAD, Resolve also needs the DoltRef of the current working branch.
func (ddb *DoltDB) Resolve(ctx context.Context, cs *CommitSpec, cwb ref.DoltRef) (*OptionalCommit, error) {
	if cs == nil {
		panic("nil commit spec")
	}

	hash, err := ddb.getHashFromCommitSpec(ctx, cs, cwb, hash.Hash{})
	if err != nil {
		return nil, err
	}

	commitValue, err := datas.LoadCommitAddr(ctx, ddb.vrw, *hash)
	if err != nil {
		return nil, err
	}

	if commitValue.IsGhost() {
		return &OptionalCommit{nil, *hash}, nil
	}

	commit, err := NewCommit(ctx, ddb.vrw, ddb.ns, commitValue)
	if err != nil {
		return nil, err
	}

	return commit.GetAncestor(ctx, cs.aSpec)
}

// ResolveHash takes a hash and returns an OptionalCommit directly.
// This assumes no ancestor spec resolution and no current working branch (cwb) needed.
func (ddb *DoltDB) ResolveHash(ctx context.Context, h hash.Hash) (*OptionalCommit, error) {
	if oc, ok := ddb.commitCache.Get(h); ok {
		return oc, nil
	}
	commitValue, err := datas.LoadCommitAddr(ctx, ddb.vrw, h)
	if err != nil {
		return nil, err
	}
	oc := &OptionalCommit{Addr: h}
	if !commitValue.IsGhost() {
		commit, err := NewCommit(ctx, ddb.vrw, ddb.ns, commitValue)
		if err != nil {
			return nil, err
		}
		oc.Commit = commit
	}
	ddb.commitCache.Add(h, oc)
	return oc, nil
}

// BootstrapShallowResolve is a special case of Resolve that is used to resolve a commit prior to pulling it's history
// in a shallow clone. In general, application code should call Resolve and get an OptionalCommit. This is a special case
// where we need to get the head commit for the commit closure used to determine what commits should skipped.
func (ddb *DoltDB) BootstrapShallowResolve(ctx context.Context, cs *CommitSpec) (prolly.CommitClosure, error) {
	if cs == nil {
		panic("nil commit spec")
	}

	hash, err := ddb.getHashFromCommitSpec(ctx, cs, nil, hash.Hash{})
	if err != nil {
		return prolly.CommitClosure{}, err
	}

	commitValue, err := datas.LoadCommitAddr(ctx, ddb.vrw, *hash)
	if err != nil {
		return prolly.CommitClosure{}, err
	}

	if commitValue.IsGhost() {
		return prolly.CommitClosure{}, ErrGhostCommitEncountered
	}

	return getCommitClosure(ctx, commitValue, ddb.vrw, ddb.ns)
}

func (ddb *DoltDB) ResolveByNomsRoot(ctx *sql.Context, cs *CommitSpec, cwb ref.DoltRef, root hash.Hash) (*OptionalCommit, error) {
	if cs == nil {
		panic("nil commit spec")
	}

	hash, err := ddb.getHashFromCommitSpec(ctx, cs, cwb, root)
	if err != nil {
		return nil, err
	}

	commitValue, err := datas.LoadCommitAddr(ctx, ddb.vrw, *hash)
	if err != nil {
		return nil, err
	}

	if commitValue.IsGhost() {
		return &OptionalCommit{nil, *hash}, nil
	}

	commit, err := NewCommit(ctx, ddb.vrw, ddb.ns, commitValue)
	if err != nil {
		return nil, err
	}
	return commit.GetAncestor(ctx, cs.aSpec)
}

// ResolveCommitRef takes a DoltRef and returns a Commit, or an error if the commit cannot be found. The ref given must
// point to a Commit.
func (ddb *DoltDB) ResolveCommitRef(ctx context.Context, doltRef ref.DoltRef) (*Commit, error) {
	commitVal, err := getCommitValForRefStr(ctx, ddb, doltRef.String())
	if err != nil {
		return nil, err
	}

	if commitVal.IsGhost() {
		return nil, ErrGhostCommitEncountered
	}

	return NewCommit(ctx, ddb.vrw, ddb.ns, commitVal)
}

// ResolveCommitRefAtRoot takes a DoltRef and returns a Commit, or an error if the commit cannot be found. The ref given must
// point to a Commit.
func (ddb *DoltDB) ResolveCommitRefAtRoot(ctx context.Context, ref ref.DoltRef, nomsRoot hash.Hash) (*Commit, error) {
	commitVal, err := getCommitValForRefStrByNomsRoot(ctx, ddb, ref.String(), nomsRoot)
	if err != nil {
		return nil, err
	}

	if commitVal.IsGhost() {
		return nil, ErrGhostCommitEncountered
	}

	return NewCommit(ctx, ddb.vrw, ddb.ns, commitVal)
}

// ResolveBranchRoots returns the Roots for the branch given
func (ddb *DoltDB) ResolveBranchRoots(ctx context.Context, branch ref.BranchRef) (Roots, error) {
	commitRef, err := ddb.ResolveCommitRef(ctx, branch)
	if err != nil {
		return Roots{}, err
	}

	headRoot, err := commitRef.GetRootValue(ctx)
	if err != nil {
		return Roots{}, err
	}

	wsRef, err := ref.WorkingSetRefForHead(branch)
	if err != nil {
		return Roots{}, err
	}

	ws, err := ddb.ResolveWorkingSet(ctx, wsRef)
	if err != nil {
		return Roots{}, err
	}

	return Roots{
		Head:    headRoot,
		Working: ws.WorkingRoot(),
		Staged:  ws.StagedRoot(),
	}, nil
}

// ResolveTag takes a TagRef and returns the corresponding Tag object.
func (ddb *DoltDB) ResolveTag(ctx context.Context, tagRef ref.TagRef) (*Tag, error) {
	ds, err := ddb.db.GetDataset(ctx, tagRef.String())
	if err != nil {
		return nil, ErrTagNotFound
	}

	if !ds.HasHead() {
		return nil, ErrTagNotFound
	}

	if !ds.IsTag() {
		return nil, fmt.Errorf("tagRef %s head is not a tag", tagRef)
	}

	return NewTag(ctx, tagRef.GetPath(), ds, ddb.vrw, ddb.ns)
}

// ResolveTagAtRoot resolves a tag from the given ref-map snapshot.
func (ddb *DoltDB) ResolveTagAtRoot(ctx context.Context, tagRef ref.TagRef, root hash.Hash) (*Tag, error) {
	ds, err := ddb.db.GetDatasetByRootHash(ctx, tagRef.String(), root)
	if err != nil {
		return nil, err
	}
	if !ds.HasHead() {
		return nil, ErrTagNotFound
	}
	if !ds.IsTag() {
		return nil, fmt.Errorf("tagRef %s head is not a tag", tagRef)
	}
	return NewTag(ctx, tagRef.GetPath(), ds, ddb.vrw, ddb.ns)
}

// TagResolver is used to late load tag metadata resolution. There are situations where we need to list all the tags, but
// don't necessarily need to load their metadata. See GetTagResolvers
type TagResolver struct {
	ddb *DoltDB
	ref ref.TagRef
	h   hash.Hash
}

// Addr returns the hash of the object storing the Tag data. It is loaded and deserialize by the Resolve method.
func (tr *TagResolver) Addr() hash.Hash {
	return tr.h
}

// Resolve resolves the tag reference to a *Tag, complete with its metadata.
func (tr *TagResolver) Resolve(ctx context.Context) (*Tag, error) {
	return tr.ddb.ResolveTag(ctx, tr.ref)
}

// GetTagResolvers takes a slice of TagRefs and returns the corresponding Tag objects.
func (ddb *DoltDB) GetTagResolvers(ctx context.Context, tagRefs []ref.DoltRef) ([]TagResolver, error) {
	datasets, err := ddb.db.Datasets(ctx)
	if err != nil {
		return nil, err
	}

	tagMap := make(map[string]ref.TagRef)
	for _, tagRef := range tagRefs {
		if tr, ok := tagRef.(ref.TagRef); ok {
			tagMap[tagRef.String()] = tr
		} else {
			panic(fmt.Sprintf("runtime error: expected TagRef, got %T", tagRef))
		}
	}

	results := make([]TagResolver, 0, len(tagRefs))

	err = datasets.IterAll(ctx, func(id string, addr hash.Hash) error {
		if val, ok := tagMap[id]; ok {
			tr := TagResolver{ddb: ddb, ref: val, h: addr}
			results = append(results, tr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return results, nil
}

// ResolveWorkingSet takes a WorkingSetRef and returns the corresponding WorkingSet object.
func (ddb *DoltDB) ResolveWorkingSet(ctx context.Context, workingSetRef ref.WorkingSetRef) (*WorkingSet, error) {
	ds, err := ddb.db.GetDataset(ctx, workingSetRef.String())

	if err != nil {
		return nil, ErrWorkingSetNotFound
	}

	return ddb.workingSetFromDataset(ctx, workingSetRef, ds)
}

// ResolveWorkingSetAtRoot returns the working set object as it existed at the given root hash.
func (ddb *DoltDB) ResolveWorkingSetAtRoot(ctx context.Context, workingSetRef ref.WorkingSetRef, nomsRoot hash.Hash) (*WorkingSet, error) {
	ds, err := ddb.db.GetDatasetByRootHash(ctx, workingSetRef.String(), nomsRoot)

	if err != nil {
		return nil, ErrWorkingSetNotFound
	}

	return ddb.workingSetFromDataset(ctx, workingSetRef, ds)
}

// ResolveUniqueBranchRootValues resolves the distinct RootValues across all local branches (and remote tracking
// branches when |includeRemotes| is true), excluding |excludeWS| if non-nil. Working-set, commit, and root-value
// addresses are deduplicated before reading chunks so branches that share roots are only loaded once.
func (ddb *DoltDB) ResolveUniqueBranchRootValues(
	ctx context.Context,
	excludeWS *ref.WorkingSetRef,
	includeRemotes bool,
) ([]RootValue, error) {
	dss, err := ddb.db.Datasets(ctx)
	if err != nil {
		return nil, err
	}

	wsAddrs := make(map[string]hash.Hash)
	var branches []RefWithHash
	var remotes []RefWithHash
	err = dss.IterAll(ctx, func(key string, addr hash.Hash) error {
		if addr.IsEmpty() {
			return nil
		}

		if ref.IsWorkingSet(key) {
			wsAddrs[key] = addr
			return nil
		}

		if !ref.IsRef(key) {
			return nil
		}

		dref, err := ref.Parse(key)
		if err != nil {
			return err
		}

		switch dref.GetType() {
		case ref.BranchRefType:
			branches = append(branches, RefWithHash{Ref: dref, Hash: addr})
		case ref.RemoteRefType:
			if includeRemotes {
				remotes = append(remotes, RefWithHash{Ref: dref, Hash: addr})
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	type rootObj struct {
		addr hash.Hash
		isWS bool
	}

	seenObjAddrs := make(map[hash.Hash]struct{}, len(branches)+len(remotes))
	objs := make([]rootObj, 0, len(branches)+len(remotes))
	for _, b := range branches {
		wsRef, err := ref.WorkingSetRefForHead(b.Ref)
		if err != nil {
			return nil, err
		}

		if excludeWS != nil && wsRef == *excludeWS {
			continue
		}

		if wsAddr, ok := wsAddrs[wsRef.String()]; ok {
			if _, seen := seenObjAddrs[wsAddr]; !seen {
				seenObjAddrs[wsAddr] = struct{}{}
				objs = append(objs, rootObj{addr: wsAddr, isWS: true})
			}
		} else {
			if _, seen := seenObjAddrs[b.Hash]; !seen {
				seenObjAddrs[b.Hash] = struct{}{}
				objs = append(objs, rootObj{addr: b.Hash})
			}
		}
	}

	for _, r := range remotes {
		if _, seen := seenObjAddrs[r.Hash]; !seen {
			seenObjAddrs[r.Hash] = struct{}{}
			objs = append(objs, rootObj{addr: r.Hash})
		}
	}

	if len(objs) == 0 {
		return nil, nil
	}

	resolveRootAddr := func(ctx context.Context, obj rootObj) (hash.Hash, error) {
		v, err := ddb.vrw.ReadValue(ctx, obj.addr)
		if err != nil {
			return hash.Hash{}, err
		}

		if v == nil {
			if obj.isWS {
				return hash.Hash{}, ErrWorkingSetNotFound
			}

			return hash.Hash{}, datas.ErrCommitNotFound
		}

		if obj.isWS {
			sm, ok := v.(types.SerialMessage)
			if !ok {
				return hash.Hash{}, fmt.Errorf("expected SerialMessage type for working set, found %T", v)
			}

			data := []byte(sm)
			if serial.GetFileID(data) != serial.WorkingSetFileID {
				return hash.Hash{}, fmt.Errorf("workingSetRef head is not a workingSetRef")
			}

			wsMsg, err := serial.TryGetRootAsWorkingSet(data, serial.MessagePrefixSz)
			if err != nil {
				return hash.Hash{}, err
			}

			return hash.New(wsMsg.WorkingRootAddrBytes()), nil
		}

		cm, err := datas.CommitFromValue(ddb.vrw.Format(), v)
		if err != nil {
			return hash.Hash{}, err
		}

		if cm.IsGhost() {
			return hash.Hash{}, ErrGhostCommitEncountered
		}

		return datas.GetCommitRootHash(cm.NomsValue())
	}

	rootAddrs := make([]hash.Hash, len(objs))
	if len(objs) == 1 {
		rootAddrs[0], err = resolveRootAddr(ctx, objs[0])
		if err != nil {
			return nil, err
		}
	} else {
		eg, egCtx := errgroup.WithContext(ctx)
		eg.SetLimit(128)
		for i, obj := range objs {
			i, obj := i, obj
			eg.Go(func() error {
				if egCtx.Err() != nil {
					return context.Cause(egCtx)
				}

				addr, err := resolveRootAddr(egCtx, obj)
				if err != nil {
					return err
				}

				rootAddrs[i] = addr
				return nil
			})
		}

		if err = eg.Wait(); err != nil {
			return nil, err
		}
	}

	seenRootAddrs := make(map[hash.Hash]struct{}, len(rootAddrs))
	uniqueRootAddrs := make([]hash.Hash, 0, len(rootAddrs))
	for _, addr := range rootAddrs {
		if addr.IsEmpty() {
			continue
		}

		if _, seen := seenRootAddrs[addr]; !seen {
			seenRootAddrs[addr] = struct{}{}
			uniqueRootAddrs = append(uniqueRootAddrs, addr)
		}
	}

	if len(uniqueRootAddrs) == 0 {
		return nil, nil
	}

	loadRoot := func(ctx context.Context, addr hash.Hash) (RootValue, error) {
		val, err := ddb.vrw.MustReadValue(ctx, addr)
		if err != nil {
			return nil, err
		}

		return NewRootValue(ctx, ddb.vrw, ddb.ns, val)
	}

	roots := make([]RootValue, len(uniqueRootAddrs))
	if len(uniqueRootAddrs) == 1 {
		roots[0], err = loadRoot(ctx, uniqueRootAddrs[0])
		if err != nil {
			return nil, err
		}

		return roots, nil
	}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(128)
	for i, addr := range uniqueRootAddrs {
		i, addr := i, addr
		eg.Go(func() error {
			if egCtx.Err() != nil {
				return context.Cause(egCtx)
			}

			rv, err := loadRoot(egCtx, addr)
			if err != nil {
				return err
			}

			roots[i] = rv
			return nil
		})
	}

	if err = eg.Wait(); err != nil {
		return nil, err
	}

	return roots, nil
}

func (ddb *DoltDB) workingSetFromDataset(ctx context.Context, workingSetRef ref.WorkingSetRef, ds datas.Dataset) (*WorkingSet, error) {
	if !ds.HasHead() {
		return nil, ErrWorkingSetNotFound
	}

	if !ds.IsWorkingSet() {
		return nil, fmt.Errorf("workingSetRef head is not a workingSetRef")
	}

	return newWorkingSet(ctx, workingSetRef.GetPath(), ddb.vrw, ddb.ns, ds)
}

// TODO: convenience method to resolve the head commit of a branch.

// WriteRootValue will write a doltdb.RootValue instance to the database.  This
// value will not be associated with a commit and can be committed by hash at a
// later time.  Returns an updated root value and the hash of the value
// written.  This method is the primary place in doltcore that handles setting
// the FeatureVersion of root values to the current value, so all writes of
// RootValues should happen here.
func (ddb *DoltDB) WriteRootValue(ctx context.Context, rv RootValue) (RootValue, hash.Hash, error) {
	nrv, ref, err := ddb.writeRootValue(ctx, rv)
	if err != nil {
		return nil, hash.Hash{}, err
	}
	return nrv, ref.TargetHash(), nil
}

func (ddb *DoltDB) writeRootValue(ctx context.Context, rv RootValue) (RootValue, types.Ref, error) {
	return ddb.doWriteRootValue(ctx, rv, false)
}

// doWriteRootValue persists |rv| to the database and returns the updated root
// value (with its FeatureVersion set) and a Ref to it. If |skipIfPresent| is
// true and the root value is already present in the database, the write is
// skipped and a Ref to the existing value is returned.
//
// |skipIfPresent| is used by GC safepoint root collection (see
// WorkingSetGCHashes, RootValueGCHash and DoltSession.VisitGCRoots), where the returned hash is
// immediately handed to the GC keeper. There, persisting an already-present
// root value is redundant, and--because it dirties the store's memtable--it
// defeats the no-op GC fast path (see NomsBlockStore.hasLocalGCNovelty), so
// that an online GC of an unchanged database would needlessly rewrite the
// store every time. Skipping the write is safe in that path because the caller
// keeps the chunk via the keeper whether or not we wrote it. It must NOT be
// used on a path that relies on the write being observed by an in-progress GC
// (the keeperFunc), since skipping the Put skips that bookkeeping.
func (ddb *DoltDB) doWriteRootValue(ctx context.Context, rv RootValue, skipIfPresent bool) (RootValue, types.Ref, error) {
	rv, err := rv.SetFeatureVersion(DoltFeatureVersion)
	if err != nil {
		return nil, types.Ref{}, err
	}
	if skipIfPresent {
		ref, err := types.NewRef(rv.NomsValue(), ddb.db.Format())
		if err != nil {
			return nil, types.Ref{}, err
		}
		existing, err := ddb.vrw.ReadValue(ctx, ref.TargetHash())
		if err != nil {
			return nil, types.Ref{}, err
		}
		if existing != nil {
			return rv, ref, nil
		}
	}
	ref, err := ddb.vrw.WriteValue(ctx, rv.NomsValue())
	if err != nil {
		return nil, types.Ref{}, err
	}
	return rv, ref, nil
}

// RootValueGCHash returns the hash that GC must keep to retain |rv|, first
// persisting |rv| if it is not already in the database. Like
// WorkingSetGCHashes, it is only for GC root collection. See doWriteRootValue.
func (ddb *DoltDB) RootValueGCHash(ctx context.Context, rv RootValue) (hash.Hash, error) {
	_, ref, err := ddb.doWriteRootValue(ctx, rv, true)
	if err != nil {
		return hash.Hash{}, err
	}
	return ref.TargetHash(), nil
}

// WorkingSetGCHashes returns the hashes that GC must keep to retain |ws|,
// first persisting any of its root values that are not already in the
// database. It is only for GC root collection. See doWriteRootValue.
func (ddb *DoltDB) WorkingSetGCHashes(ctx context.Context, ws *WorkingSet) ([]hash.Hash, error) {
	spec, err := ws.writeValues(ctx, ddb, nil, true)
	if err != nil {
		return nil, err
	}
	ret := make([]hash.Hash, 0)
	ret = append(ret, spec.StagedRoot.TargetHash())
	ret = append(ret, spec.WorkingRoot.TargetHash())
	if spec.MergeState != nil {
		fromCommit, err := spec.MergeState.FromCommit(ctx, ddb.vrw)
		if err != nil {
			return nil, err
		}
		h, err := fromCommit.NomsValue().Hash(ddb.db.Format())
		if err != nil {
			return nil, err
		}
		ret = append(ret, h)
		h, err = spec.MergeState.PreMergeWorkingAddr()
		ret = append(ret, h)
		preMergeHead, err := spec.MergeState.PreMergeHeadCommit(ctx, ddb.vrw)
		if err != nil {
			return nil, err
		}
		if preMergeHead != nil {
			ret = append(ret, preMergeHead.Addr())
		}
	}
	if spec.RebaseState != nil {
		ret = append(ret, spec.RebaseState.PreRebaseWorkingAddr())
		commit, err := spec.RebaseState.OntoCommit(ctx, ddb.vrw)
		if err != nil {
			return nil, err
		}
		h, err := commit.NomsValue().Hash(ddb.db.Format())
		if err != nil {
			return nil, err
		}
		ret = append(ret, h)
	}
	return ret, nil
}

// WriteGCTable is RootValueGCHash for a table which no root value references.
func (ddb *DoltDB) WriteGCTable(ctx context.Context, tbl *Table) (hash.Hash, error) {
	h, err := tbl.HashOf()
	if err != nil {
		return hash.Hash{}, err
	}
	existing, err := ddb.vrw.ReadValue(ctx, h)
	if err != nil {
		return hash.Hash{}, err
	}
	if existing != nil {
		return h, nil
	}
	ref, err := RefFromNomsTable(ctx, tbl)
	if err != nil {
		return hash.Hash{}, err
	}
	return ref.TargetHash(), nil
}

// ReadRootValue reads the RootValue associated with the hash given and returns it. Returns an error if the value cannot
// be read, or if the hash given doesn't represent a dolt RootValue.
func (ddb *DoltDB) ReadRootValue(ctx context.Context, h hash.Hash) (RootValue, error) {
	val, err := ddb.vrw.ReadValue(ctx, h)
	if err != nil {
		return nil, err
	}
	// decodeRootNomsValue handles val != nil.
	return decodeRootNomsValue(ctx, ddb.vrw, ddb.ns, val)
}

// ReadCommit reads the Commit whose hash is |h|, if one exists.
func (ddb *DoltDB) ReadCommit(ctx context.Context, h hash.Hash) (*OptionalCommit, error) {
	c, err := datas.LoadCommitAddr(ctx, ddb.vrw, h)
	if err != nil {
		return nil, err
	}

	if c.IsGhost() {
		return &OptionalCommit{nil, h}, nil
	}

	newC, err := NewCommit(ctx, ddb.vrw, ddb.ns, c)
	if err != nil {
		return nil, err
	}
	return &OptionalCommit{newC, h}, nil
}

// Commit will update a branch's head value to be that of a previously committed root value hash
func (ddb *DoltDB) Commit(ctx context.Context, valHash hash.Hash, dref ref.DoltRef, cm *datas.CommitMeta) (*Commit, error) {
	return ddb.CommitWithParentSpecs(ctx, valHash, dref, nil, cm)
}

// FastForwardWithWorkspaceCheck performs a fast-forward of |branch| to |commit| only if the remote
// working set is in sync with its HEAD, then updates the working set to match the new HEAD.
// This is used when pushing to a remote. If the remote does not maintain a working set, no working
// set update is performed.
// If |newWorking| is non-nil, the remote working root may have unstaged changes, such as ignored
// tables, provided it is still |currWorking|. It is then replaced with |newWorking|.
func (ddb *DoltDB) FastForwardWithWorkspaceCheck(ctx context.Context, branch ref.DoltRef, commit *Commit, currWorking, newWorking RootValue) error {
	ds, err := ddb.db.GetDataset(ctx, branch.String())
	if err != nil {
		return err
	}

	addr, err := commit.HashOf()
	if err != nil {
		return err
	}

	ws := ""
	var dirtyWorking *datas.DirtyWorkingRootUpdate
	pushConcurrencyControl := chunks.GetPushConcurrencyControl(datas.ChunkStoreFromDatabase(ddb.db))
	if pushConcurrencyControl == chunks.PushConcurrencyControl_AssertWorkingSet {
		wsRef, err := ref.WorkingSetRefForHead(branch)
		if err != nil {
			return err
		}
		ws = wsRef.String()
		if newWorking != nil {
			currWorkingHash, err := currWorking.HashOf()
			if err != nil {
				return err
			}
			_, newWorkingHash, err := ddb.WriteRootValue(ctx, newWorking)
			if err != nil {
				return err
			}
			dirtyWorking = &datas.DirtyWorkingRootUpdate{ExpectedWorkingRoot: currWorkingHash, NewWorkingRoot: newWorkingHash}
		}
	}

	_, err = ddb.db.FastForward(ctx, ds, addr, ws, dirtyWorking)

	return err
}

// FastForward fast-forwards the branch given to the commit given.
func (ddb *DoltDB) FastForward(ctx context.Context, branch ref.DoltRef, commit *Commit) error {
	addr, err := commit.HashOf()
	if err != nil {
		return err
	}

	return ddb.FastForwardToHash(ctx, branch, addr)
}

// FastForwardToHash fast-forwards the branch given to the commit hash given.
func (ddb *DoltDB) FastForwardToHash(ctx context.Context, branch ref.DoltRef, hash hash.Hash) error {
	ds, err := ddb.db.GetDataset(ctx, branch.String())
	if err != nil {
		return err
	}

	_, err = ddb.db.FastForward(ctx, ds, hash, "", nil)

	return err
}

// CanFastForward returns whether the given branch can be fast-forwarded to the commit given.
func (ddb *DoltDB) CanFastForward(ctx context.Context, branch ref.DoltRef, new *Commit) (bool, error) {
	current, err := ddb.ResolveCommitRef(ctx, branch)

	if err != nil {
		if err == ErrBranchNotFound {
			return true, nil
		}

		return false, err
	}

	return current.CanFastForwardTo(ctx, new)
}

// SetHeadToCommit sets the given ref to point at the given commit. It is used in the course of 'force' updates.
func (ddb *DoltDB) SetHeadToCommit(ctx context.Context, ref ref.DoltRef, cm *Commit) error {
	addr, err := cm.HashOf()
	if err != nil {
		return err
	}

	return ddb.SetHead(ctx, ref, addr)
}

// SetHeadAndWorkingSetToCommit sets the given ref to the given commit, and ensures that working is in sync
// with the head. Used for 'force' pushes.
func (ddb *DoltDB) SetHeadAndWorkingSetToCommit(ctx context.Context, rf ref.DoltRef, cm *Commit) error {
	addr, err := cm.HashOf()
	if err != nil {
		return err
	}

	wsRef, err := ref.WorkingSetRefForHead(rf)
	if err != nil {
		return err
	}

	ds, err := ddb.db.GetDataset(ctx, rf.String())
	if err != nil {
		return err
	}

	_, err = ddb.db.SetHead(ctx, ds, addr, wsRef.String())
	return err
}

func (ddb *DoltDB) SetHead(ctx context.Context, ref ref.DoltRef, addr hash.Hash) error {
	ds, err := ddb.db.GetDataset(ctx, ref.String())

	if err != nil {
		return err
	}

	_, err = ddb.db.SetHead(ctx, ds, addr, "")
	return err
}

// CommitWithParentSpecs commits the value hash given to the branch given, using the list of parent hashes given. Returns an
// error if the value or any parents can't be resolved, or if anything goes wrong accessing the underlying storage.
func (ddb *DoltDB) CommitWithParentSpecs(ctx context.Context, valHash hash.Hash, dref ref.DoltRef, parentCmSpecs []*CommitSpec, cm *datas.CommitMeta) (*Commit, error) {
	var parentCommits []*Commit
	for _, parentCmSpec := range parentCmSpecs {
		cm, err := ddb.Resolve(ctx, parentCmSpec, nil)
		if err != nil {
			return nil, err
		}

		hardCommit, ok := cm.ToCommit()
		if !ok {
			return nil, ErrGhostCommitEncountered
		}

		parentCommits = append(parentCommits, hardCommit)
	}
	return ddb.CommitWithParentCommits(ctx, valHash, dref, parentCommits, cm)
}

func (ddb *DoltDB) CommitWithParentCommits(ctx context.Context, valHash hash.Hash, dref ref.DoltRef, parentCommits []*Commit, cm *datas.CommitMeta) (*Commit, error) {
	val, err := ddb.vrw.MustReadValue(ctx, valHash)
	if err != nil {
		return nil, err
	}

	if !isRootValue(ddb.vrw.Format(), val) {
		return nil, errors.New("can't commit a value that is not a valid root value")
	}

	ds, err := ddb.db.GetDataset(ctx, dref.String())

	if err != nil {
		return nil, err
	}

	var parents []hash.Hash
	headAddr, hasHead := ds.MaybeHeadAddr()
	if err != nil {
		return nil, err
	}
	if hasHead {
		parents = append(parents, headAddr)
	}

	for _, cm := range parentCommits {
		addr, err := cm.HashOf()
		if err != nil {
			return nil, err
		}
		if addr != headAddr {
			parents = append(parents, addr)
		}
	}
	commitOpts := datas.CommitOptions{Parents: parents, Meta: cm}

	return ddb.CommitValue(ctx, dref, val, commitOpts)
}

// CommitValue commits the value given to the branch given, using the commit options provided.
// This is a naked write to the dataset without any of the checks usually performed when writing a new commit.
// It's only for specialized admin use cases. Use Commit instead.
func (ddb *DoltDB) CommitValue(ctx context.Context, dref ref.DoltRef, val types.Value, commitOpts datas.CommitOptions) (*Commit, error) {
	ds, err := ddb.db.GetDataset(ctx, dref.String())
	if err != nil {
		return nil, err
	}

	ds, err = ddb.db.Commit(ctx, ds, val, commitOpts)
	if err != nil {
		return nil, err
	}

	r, ok, err := ds.MaybeHeadRef()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("Commit has no head but commit succeeded. This is a bug.")
	}

	dc, err := datas.LoadCommitRef(ctx, ddb.vrw, r)
	if err != nil {
		return nil, err
	}

	if dc.IsGhost() {
		return nil, ErrGhostCommitEncountered
	}

	return NewCommit(ctx, ddb.vrw, ddb.ns, dc)
}

// dangling commits are unreferenced by any branch or ref. They are created in the course of programmatic updates
// such as rebase. You must create a ref to a dangling commit for it to be reachable
func (ddb *DoltDB) CommitDanglingWithParentCommits(ctx context.Context, valHash hash.Hash, parentCommits []*Commit, cm *datas.CommitMeta) (*Commit, error) {
	val, err := ddb.vrw.MustReadValue(ctx, valHash)
	if err != nil {
		return nil, err
	}

	if !isRootValue(ddb.vrw.Format(), val) {
		return nil, errors.New("can't commit a value that is not a valid root value")
	}

	var parents []hash.Hash
	for _, cm := range parentCommits {
		addr, err := cm.HashOf()
		if err != nil {
			return nil, err
		}
		parents = append(parents, addr)
	}
	commitOpts := datas.CommitOptions{Parents: parents, Meta: cm}

	return ddb.CommitDangling(ctx, val, commitOpts)
}

// CommitDanglingRoot creates a parentless Commit for |root| that is not referenced by any DoltRef. |root| must already be
// stored.
func (ddb *DoltDB) CommitDanglingRoot(ctx context.Context, root RootValue, cm *datas.CommitMeta) (*Commit, error) {
	dcommit, err := datas.NewCommitForValue(ctx, datas.ChunkStoreFromDatabase(ddb.db), ddb.vrw, ddb.ns, root.NomsValue(), datas.CommitOptions{Meta: cm})
	if err != nil {
		return nil, err
	}
	return ddb.writeDanglingCommit(ctx, dcommit)
}

// CommitDangling creates a new Commit for |val| that is not referenced by any DoltRef. |opts| must name at least one
// parent; use CommitDanglingRoot for a commit with none.
func (ddb *DoltDB) CommitDangling(ctx context.Context, val types.Value, opts datas.CommitOptions) (*Commit, error) {
	if len(opts.Parents) == 0 {
		return nil, errors.New("cannot create commit without parents")
	}
	cs := datas.ChunkStoreFromDatabase(ddb.db)

	dcommit, err := datas.NewCommitForValue(ctx, cs, ddb.vrw, ddb.ns, val, opts)
	if err != nil {
		return nil, err
	}
	return ddb.writeDanglingCommit(ctx, dcommit)
}

func (ddb *DoltDB) writeDanglingCommit(ctx context.Context, dcommit *datas.Commit) (*Commit, error) {
	if _, err := ddb.vrw.WriteValue(ctx, dcommit.NomsValue()); err != nil {
		return nil, err
	}
	return NewCommit(ctx, ddb.vrw, ddb.ns, dcommit)
}

// ValueReadWriter returns the underlying noms database as a types.ValueReadWriter.
func (ddb *DoltDB) ValueReadWriter() types.ValueReadWriter {
	return ddb.vrw
}

func (ddb *DoltDB) NodeStore() tree.NodeStore {
	return ddb.ns
}

func (ddb *DoltDB) Format() *types.NomsBinFormat {
	return ddb.vrw.Format()
}

// ResolveParent returns the n-th ancestor of a given commit (direct parent is index 0). error return value will be
// non-nil in the case that the commit cannot be resolved, there aren't as many ancestors as requested, or the
// underlying storage cannot be accessed.
func (ddb *DoltDB) ResolveParent(ctx context.Context, commit *Commit, parentIdx int) (*OptionalCommit, error) {
	return commit.GetParent(ctx, parentIdx)
}

func (ddb *DoltDB) ResolveAllParents(ctx context.Context, commit *Commit) ([]*OptionalCommit, error) {
	num := commit.NumParents()
	resolved := make([]*OptionalCommit, num)
	for i := 0; i < num; i++ {
		parent, err := ddb.ResolveParent(ctx, commit, i)
		if err != nil {
			return nil, err
		}
		resolved[i] = parent
	}
	return resolved, nil
}

// HasRef returns whether the branch given exists in this database.
func (ddb *DoltDB) HasRef(ctx context.Context, doltRef ref.DoltRef) (bool, error) {
	ds, err := ddb.db.GetDataset(ctx, doltRef.String())
	if err != nil {
		if errors.Is(err, datas.ErrInvalidDatasetID) {
			return false, nil
		}
		return false, err
	}
	return ds.HasHead(), nil
}

var branchRefFilter = map[ref.RefType]struct{}{ref.BranchRefType: {}}

// GetBranches returns a list of all branches in the database.
func (ddb *DoltDB) GetBranches(ctx context.Context) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfType(ctx, branchRefFilter)
}

// GetBranches returns a list of all branches in the database.
func (ddb *DoltDB) GetBranchesByNomsRoot(ctx context.Context, nomsRoot hash.Hash) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfTypeByNomsRoot(ctx, branchRefFilter, nomsRoot)
}

// HasBranch returns whether the DB has a branch with the name given, case-insensitive. Returns the case-sensitive
// matching branch if found, as well as a bool indicating if there was a case-insensitive match, and any error.
func (ddb *DoltDB) HasBranch(ctx context.Context, branchName string) (string, bool, error) {
	branches, err := ddb.GetRefsOfType(ctx, branchRefFilter)
	if err != nil {
		return "", false, err
	}

	for _, b := range branches {
		if path := b.GetPath(); strings.EqualFold(path, branchName) {
			return path, true, nil
		}
	}

	return "", false, nil
}

// BranchByNameInsensitive returns the branch whose name matches ignoring case, or nil if none does.
// Matching more than one is ErrAmbiguousRefName.
func (ddb *DoltDB) BranchByNameInsensitive(ctx context.Context, name string) (ref.DoltRef, error) {
	branches, err := ddb.GetBranches(ctx)
	if err != nil {
		return nil, err
	}
	return matchRefInsensitive(branches, name)
}

// HasRemoteTrackingBranch returns whether the DB has a remote tracking branch with the name given, case-insensitive.
// Returns the case-sensitive matching branch if found, as well as a bool indicating if there was a case-insensitive match,
// remote tracking branchRef that is the only match for the branchName and any error.
func (ddb *DoltDB) HasRemoteTrackingBranch(ctx context.Context, branchName string) (string, bool, ref.RemoteRef, error) {
	remoteRefFound := false
	var remoteRef ref.RemoteRef

	remoteRefs, err := ddb.GetRemoteRefs(ctx)
	if err != nil {
		return "", false, ref.RemoteRef{}, err
	}

	for _, rf := range remoteRefs {
		if remRef, ok := rf.(ref.RemoteRef); ok && remRef.GetBranch() == branchName {
			if remoteRefFound {
				// if there are multiple remotes with matching branch names with defined branch name, it errors
				return "", false, ref.RemoteRef{}, fmt.Errorf("'%s' matched multiple remote tracking branches", branchName)
			}
			remoteRefFound = true
			remoteRef = remRef
		}
	}

	if remoteRefFound {
		return branchName, true, remoteRef, nil
	}

	return "", false, ref.RemoteRef{}, nil
}

type RefWithHash struct {
	Ref  ref.DoltRef
	Hash hash.Hash
}

// GetBranchesWithHashes returns all the branches in the database with their hashes
func (ddb *DoltDB) GetBranchesWithHashes(ctx context.Context) ([]RefWithHash, error) {
	var refs []RefWithHash
	err := ddb.VisitRefsOfType(ctx, branchRefFilter, func(r ref.DoltRef, addr hash.Hash) error {
		refs = append(refs, RefWithHash{r, addr})
		return nil
	})
	return refs, err
}

var allRefsFilter = map[ref.RefType]struct{}{
	ref.BranchRefType:    {},
	ref.TagRefType:       {},
	ref.WorkspaceRefType: {},
}

// GetRefsWithHashes returns the list of all commit refs in the database: tags, branches, and workspaces.
func (ddb *DoltDB) GetRefsWithHashes(ctx context.Context) ([]RefWithHash, error) {
	var refs []RefWithHash
	err := ddb.VisitRefsOfType(ctx, allRefsFilter, func(r ref.DoltRef, addr hash.Hash) error {
		refs = append(refs, RefWithHash{r, addr})
		return nil
	})
	return refs, err
}

var tagsRefFilter = map[ref.RefType]struct{}{ref.TagRefType: {}}
var tuplesRefFilter = map[ref.RefType]struct{}{ref.TupleRefType: {}}

// GetTags returns a list of all tags in the database.
func (ddb *DoltDB) GetTags(ctx context.Context) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfType(ctx, tagsRefFilter)
}

// HasTag returns whether the DB has a tag with the name given
func (ddb *DoltDB) HasTag(ctx context.Context, tagName string) (string, bool, error) {
	tags, err := ddb.GetRefsOfType(ctx, tagsRefFilter)
	if err != nil {
		return "", false, err
	}

	for _, t := range tags {
		if path := t.GetPath(); strings.EqualFold(path, tagName) {
			return path, true, nil
		}
	}

	return "", false, nil
}

type TagWithHash struct {
	Tag  *Tag
	Hash hash.Hash
}

// GetTagsWithHashes returns a list of objects containing Tags with their associated Commit's hashes
func (ddb *DoltDB) GetTagsWithHashes(ctx context.Context) ([]TagWithHash, error) {
	var refs []TagWithHash
	err := ddb.VisitRefsOfType(ctx, tagsRefFilter, func(r ref.DoltRef, h hash.Hash) error {
		if tr, ok := r.(ref.TagRef); ok {
			tag, err := ddb.ResolveTag(ctx, tr)
			if err != nil {
				return err
			}
			h, err := tag.Commit.HashOf()
			if err != nil {
				return err
			}
			refs = append(refs, TagWithHash{tag, h})
		}
		return nil
	})
	return refs, err
}

func (ddb *DoltDB) GetTagRefsWithHashes(ctx context.Context) ([]RefWithHash, error) {
	var refs []RefWithHash
	resolveTagHash := func(id string) (hash.Hash, error) {
		ds, err := ddb.db.GetDataset(ctx, id)
		if err != nil {
			return hash.Hash{}, errors.New("tag ref not found")
		}
		if !ds.HasHead() {
			return hash.Hash{}, errors.New("tag ref not found")
		}
		if !ds.IsTag() {
			return hash.Hash{}, errors.New("tagRef head is not a tag")
		}
		_, addr, err := ds.HeadTag()
		if err != nil {
			return hash.Hash{}, err
		}
		return addr, nil
	}
	err := ddb.VisitRefsOfType(ctx, tagsRefFilter, func(r ref.DoltRef, h hash.Hash) error {
		if tr, ok := r.(ref.TagRef); ok {
			addr, err := resolveTagHash(tr.String())
			if err != nil {
				return err
			}
			refs = append(refs, RefWithHash{tr, addr})
		}
		return nil
	})
	return refs, err
}

// SetTuple sets a key ref value
func (ddb *DoltDB) SetTuple(ctx context.Context, key string, value []byte) error {
	ds, err := ddb.db.GetDataset(ctx, ref.NewTupleRef(key).String())
	if err != nil {
		return err
	}
	_, err = ddb.db.SetTuple(ctx, ds, value)
	return err
}

// GetTuple returns a key's value, whether the key was valid, and an optional error.
func (ddb *DoltDB) GetTuple(ctx context.Context, key string) ([]byte, bool, error) {
	ds, err := ddb.db.GetDataset(ctx, ref.NewTupleRef(key).String())
	if err != nil {
		return nil, false, err
	}

	if !ds.HasHead() {
		return nil, false, nil
	}

	tup, err := datas.LoadTuple(ctx, ddb.NodeStore(), ddb.ValueReadWriter(), ds)
	if err != nil {
		return nil, false, err
	}

	return tup.Bytes(), true, nil
}

var workspacesRefFilter = map[ref.RefType]struct{}{ref.WorkspaceRefType: {}}

// GetWorkspaces returns a list of all workspaces in the database.
func (ddb *DoltDB) GetWorkspaces(ctx context.Context) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfType(ctx, workspacesRefFilter)
}

var remotesRefFilter = map[ref.RefType]struct{}{ref.RemoteRefType: {}}

// GetRemoteRefs returns a list of all remotes in the database.
func (ddb *DoltDB) GetRemoteRefs(ctx context.Context) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfType(ctx, remotesRefFilter)
}

type RemoteWithHash struct {
	Ref  ref.DoltRef
	Hash hash.Hash
}

func (ddb *DoltDB) GetRemotesWithHashes(ctx context.Context) ([]RemoteWithHash, error) {
	var refs []RemoteWithHash
	err := ddb.VisitRefsOfType(ctx, remotesRefFilter, func(r ref.DoltRef, addr hash.Hash) error {
		refs = append(refs, RemoteWithHash{r, addr})
		return nil
	})
	return refs, err
}

// GetHeadRefs returns a list of all refs that point to a Commit
func (ddb *DoltDB) GetHeadRefs(ctx context.Context) ([]ref.DoltRef, error) {
	return ddb.GetRefsOfType(ctx, ref.HeadRefTypes)
}

func (ddb *DoltDB) VisitRefsOfType(ctx context.Context, refTypeFilter map[ref.RefType]struct{}, visit func(r ref.DoltRef, addr hash.Hash) error) error {
	dss, err := ddb.db.Datasets(ctx)
	if err != nil {
		return err
	}

	return visitDatasets(ctx, refTypeFilter, visit, dss)
}

func (ddb *DoltDB) VisitRefsOfTypeByNomsRoot(ctx context.Context, refTypeFilter map[ref.RefType]struct{}, nomsRoot hash.Hash, visit func(r ref.DoltRef, addr hash.Hash) error) error {
	dss, err := ddb.db.DatasetsByRootHash(ctx, nomsRoot)
	if err != nil {
		return err
	}

	return visitDatasets(ctx, refTypeFilter, visit, dss)
}

func visitDatasets(ctx context.Context, refTypeFilter map[ref.RefType]struct{}, visit func(r ref.DoltRef, addr hash.Hash) error, dss datas.DatasetsMap) error {
	return dss.IterAll(ctx, func(key string, addr hash.Hash) error {
		keyStr := key

		if ref.IsRef(keyStr) {
			dref, err := ref.Parse(keyStr)
			if err != nil {
				return err
			}

			if _, ok := refTypeFilter[dref.GetType()]; ok {
				err = visit(dref, addr)
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
}

// GetRefByNameInsensitive searches this Dolt database's branch, tag, and head refs
// for a case-insensitive match of |refName|. If more than one ref differs by case,
// ErrAmbiguousRefName is returned.
func (ddb *DoltDB) GetRefByNameInsensitive(ctx context.Context, refName string) (ref.DoltRef, error) {
	for _, refs := range []func(context.Context) ([]ref.DoltRef, error){ddb.GetBranches, ddb.GetHeadRefs, ddb.GetTags} {
		candidates, err := refs(ctx)
		if err != nil {
			return nil, err
		}
		match, err := matchRefInsensitive(candidates, refName)
		if err != nil {
			return nil, err
		}
		if match != nil {
			return match, nil
		}
	}

	return nil, ref.ErrInvalidRefSpec
}

// matchRefInsensitive returns a ref.DoltRef with a path case-insensitively matches
// |name|, or nil. If more than one ref differs by case, ErrAmbiguousRefName is returned.
func matchRefInsensitive(refs []ref.DoltRef, name string) (ref.DoltRef, error) {
	var matches []ref.DoltRef
	for _, r := range refs {
		if strings.EqualFold(r.GetPath(), name) {
			matches = append(matches, r)
		}
	}

	switch len(matches) {
	case 0:
		return nil, nil
	case 1:
		return matches[0], nil
	}

	names := make([]string, len(matches))
	for i, m := range matches {
		names[i] = m.GetPath()
	}
	slices.Sort(names)
	return nil, fmt.Errorf("%w: %q could be %s", ErrAmbiguousRefName, name, strings.Join(names, ", "))
}

func (ddb *DoltDB) GetRefsOfType(ctx context.Context, refTypeFilter map[ref.RefType]struct{}) ([]ref.DoltRef, error) {
	var refs []ref.DoltRef
	err := ddb.VisitRefsOfType(ctx, refTypeFilter, func(r ref.DoltRef, _ hash.Hash) error {
		refs = append(refs, r)
		return nil
	})
	return refs, err
}

func (ddb *DoltDB) GetRefsOfTypeByNomsRoot(ctx context.Context, refTypeFilter map[ref.RefType]struct{}, nomsRoot hash.Hash) ([]ref.DoltRef, error) {
	var refs []ref.DoltRef
	err := ddb.VisitRefsOfTypeByNomsRoot(ctx, refTypeFilter, nomsRoot, func(r ref.DoltRef, _ hash.Hash) error {
		refs = append(refs, r)
		return nil
	})
	return refs, err
}

// failOnCaseConflict returns a datas.Precondition that rejects creating
// a ref when an existing ref of the same type differs from it only by case,
// with an ExistingRefError.
//
// Consequently, tags and branches can share names. Explictily |except| refs
// from collisions when, for example, a branch is renamed to a different casing.
func failOnCaseConflict(except ...ref.DoltRef) datas.Precondition {
	return func(ctx context.Context, datasets prolly.AddressMap, targetID string) error {
		targetRef, err := ref.Parse(targetID) // defaults to ref.BranchRefType prefix
		if err != nil {
			return nil
		}
		sameType := []byte(ref.PrefixForType(targetRef.GetType()))
		target := []byte(targetID)
		return datasets.IterAllBytes(ctx, func(name []byte, _ hash.Hash) error {
			if !bytes.HasPrefix(name, sameType) || bytes.Equal(name, target) || !bytes.EqualFold(name, target) {
				return nil
			}
			existing, err := ref.Parse(string(name))
			if err != nil {
				return err
			}
			for _, e := range except {
				if ref.Equals(e, existing) {
					return nil
				}
			}
			return &ExistingRefError{Ref: existing}
		})
	}
}

// maxNewBranchWorkingSetRetries bounds the number of times NewBranchAtCommit will
// re-resolve and retry its working set update after losing a race with another
// concurrent writer to the same working set ref (e.g. a background auto-GC cycle
// finalizing at the same time), mirroring dsess's maxTxCommitRetries.
const maxNewBranchWorkingSetRetries = 5

// NewBranchAtCommit creates a new branch pointing at the given commit
// and updates its working set. Branch names must pass IsValidUserBranchName
// and avoid case-conflicting names.
//
// |except| an existing branch if the case conflict is intended. A name
// that exactly matches an existing name overwrites its branch, repointing
// it at the given commit.
func (ddb *DoltDB) NewBranchAtCommit(ctx context.Context, branchRef ref.DoltRef, commit *Commit, replicationStatus *ReplicationStatusController, except ...ref.DoltRef) error {
	return ddb.newBranchAtCommit(ctx, branchRef, commit, replicationStatus, failOnCaseConflict(except...))
}

// NewBranchAtCommitAllowCaseConflict is NewBranchAtCommit without the
// case conflict check, for reproducing branches that already exist
// elsewhere (e.g., replication, rewriting history).
func (ddb *DoltDB) NewBranchAtCommitAllowCaseConflict(ctx context.Context, branchRef ref.DoltRef, commit *Commit, replicationStatus *ReplicationStatusController) error {
	return ddb.newBranchAtCommit(ctx, branchRef, commit, replicationStatus)
}

func (ddb *DoltDB) newBranchAtCommit(ctx context.Context, branchRef ref.DoltRef, commit *Commit, replicationStatus *ReplicationStatusController, preconditions ...datas.Precondition) error {
	if !IsValidBranchRef(branchRef) {
		return ErrInvBranchName
	}

	ds, err := ddb.db.GetDataset(ctx, branchRef.String())
	if err != nil {
		return err
	}

	addr, err := commit.HashOf()
	if err != nil {
		return err
	}

	_, err = ddb.db.SetHead(ctx, ds, addr, "", preconditions...)
	if err != nil {
		return err
	}

	// Update the corresponding working set at the same time, either by updating it or creating a new one
	// TODO: find all the places HEAD can change, update working set too. This is only necessary when we don't already
	//  update the working set when the head changes.
	commitRoot, err := commit.GetRootValue(ctx)
	if err != nil {
		return err
	}

	wsRef, _ := ref.WorkingSetRefForHead(branchRef)

	// If another writer (e.g. a background auto-GC cycle) updates the same working set
	// we can hit an ErrOptimisticLockFailedailure error here, so we retry here, similar
	// to how the SQL transaction-commit path retries on this error.
	for attempt := 0; ; attempt++ {
		var ws *WorkingSet
		var currWsHash hash.Hash
		ws, err = ddb.ResolveWorkingSet(ctx, wsRef)
		if errors.Is(err, ErrWorkingSetNotFound) {
			ws = EmptyWorkingSet(wsRef)
		} else if err != nil {
			return err
		} else {
			currWsHash, err = ws.HashOf()
			if err != nil {
				return err
			}
		}

		ws = ws.WithWorkingRoot(commitRoot).WithStagedRoot(commitRoot)
		err = ddb.UpdateWorkingSet(ctx, wsRef, ws, currWsHash, TodoWorkingSetMeta(), replicationStatus)
		if err != datas.ErrOptimisticLockFailed || attempt >= maxNewBranchWorkingSetRetries-1 {
			return err
		}
	}
}

// CopyWorkingSet copies a WorkingSetRef from one ref to another. If `force` is
// true, will overwrite any existing value in the destination ref. Otherwise
// will fail if the destination ref exists.
//
// If fromWSRef does not exist, this method does not return an error, but
// returns `nil`. In that case, the destination ref is left alone.
func (ddb *DoltDB) CopyWorkingSet(ctx context.Context, fromWSRef ref.WorkingSetRef, toWSRef ref.WorkingSetRef, force bool) error {
	ws, err := ddb.ResolveWorkingSet(ctx, fromWSRef)
	if err == ErrWorkingSetNotFound {
		return nil
	} else if err != nil {
		return err
	}

	var currWsHash hash.Hash
	toWS, err := ddb.ResolveWorkingSet(ctx, toWSRef)
	if err != nil && err != ErrWorkingSetNotFound {
		return err
	}
	if !force && err != ErrWorkingSetNotFound {
		return errors.New("cannot overwrite existing working set " + toWSRef.String() + " without force.")
	} else if err == nil {
		currWsHash, err = toWS.HashOf()
		if err != nil {
			return err
		}
	}

	return ddb.UpdateWorkingSet(ctx, toWSRef, ws.WithRef(toWSRef), currWsHash, TodoWorkingSetMeta(), nil)
}

func (ddb *DoltDB) DeleteBranchWithWorkspaceCheck(ctx context.Context, branch ref.DoltRef, replicationStatus *ReplicationStatusController, wsPath string) error {
	return ddb.deleteRef(ctx, branch, replicationStatus, wsPath)
}

// DeleteBranch deletes the branch given, returning an error if it doesn't exist.
func (ddb *DoltDB) DeleteBranch(ctx context.Context, branch ref.DoltRef, replicationStatus *ReplicationStatusController) error {
	return ddb.deleteRef(ctx, branch, replicationStatus, "")
}

func (ddb *DoltDB) deleteRef(ctx context.Context, dref ref.DoltRef, replicationStatus *ReplicationStatusController, wsPath string) error {
	ds, err := ddb.db.GetDataset(ctx, dref.String())

	if err != nil {
		return err
	}

	if !ds.HasHead() {
		return ErrBranchNotFound
	}

	if dref.GetType() == ref.BranchRefType {
		branches, err := ddb.GetBranches(ctx)
		if err != nil {
			return err
		}
		if len(branches) == 1 {
			return ErrCannotDeleteLastBranch
		}
	}

	_, err = ddb.db.withReplicationStatusController(replicationStatus).Delete(ctx, ds, wsPath)
	return err
}

// DeleteAllRefs Very destructive, use with caution. Not only does this drop all data, Dolt assume there is always
// a reference in the DB, so do not call this and walk away. The only use case for this method is the
// `dolt clone` command which strip everything from the remote's root object - dolt_clone stored procedure doesn't currently
// use this code path (TODO).
func (ddb *DoltDB) DeleteAllRefs(ctx context.Context) error {
	dss, err := ddb.db.Datasets(ctx)
	if err != nil {
		return err
	}
	err = dss.IterAll(ctx, func(key string, addr hash.Hash) error {
		ds, e := ddb.db.GetDataset(ctx, key)
		if e != nil {
			return e
		}

		_, e = ddb.db.Delete(ctx, ds, "")
		return e
	})
	return err
}

// NewTagAtCommit create a new tag at the commit given.
func (ddb *DoltDB) NewTagAtCommit(ctx context.Context, tagRef ref.DoltRef, c *Commit, meta *datas.TagMeta) error {
	if !IsValidTagRef(tagRef) {
		return ErrInvTagName
	}

	ds, err := ddb.db.GetDataset(ctx, tagRef.String())

	if err != nil {
		return err
	}

	if ds.HasHead() {
		return fmt.Errorf("dataset already exists for tag %s", tagRef.String())
	}

	commitAddr, err := c.HashOf()
	if err != nil {
		return err
	}

	tag := datas.TagOptions{Meta: meta}

	ds, err = ddb.db.Tag(ctx, ds, commitAddr, tag)

	return err
}

// This should be used as the cancel cause for the context passed to a
// ReplicationStatusController Wait function when the wait has been canceled
// because it timed out. Seeing this error from a passed in context may be used
// by some agents to open circuit breakers or tune timeouts.
var ErrReplicationWaitFailed = errors.New("replication wait failed")

type ReplicationStatusController struct {
	// A slice of funcs which can be called to wait for the replication
	// associated with a commithook to complete. Must return if the
	// associated Context is canceled.
	Wait []func(ctx context.Context) error

	// There is an entry here for each function in Wait. If a Wait fails,
	// you can notify the corresponding function in this slice. This might
	// control resiliency behaviors like adaptive retry and timeouts,
	// circuit breakers, etc. and might feed into exposed replication
	// metrics.
	NotifyWaitFailed []func()
}

// DatabaseUpdateListener allows callbacks on a registered listener when a database is created, dropped, or when
// the working root is updated new changes are visible to other sessions.
type DatabaseUpdateListener interface {
	// WorkingRootUpdated is called when a branch working root is updated on a database and other sessions are
	// given visibility to the changes. |ctx| provides the current session information, |databaseName| indicates
	// the database being updated, and |before| and |after| are the previous and new RootValues for the working root.
	// If callers encounter any errors while processing a root update notification, they can return an error, which
	// will be logged.
	WorkingRootUpdated(ctx *sql.Context, databaseName string, branchName string, before RootValue, after RootValue) error

	// DatabaseCreated is called when a new database, named |databaseName|, has been created.
	DatabaseCreated(ctx *sql.Context, databaseName string) error

	// DatabaseDropped is called with the database named |databaseName| has been dropped.
	DatabaseDropped(ctx *sql.Context, databaseName string) error
}

var DatabaseUpdateListeners = make([]DatabaseUpdateListener, 0)

// RegisterDatabaseUpdateListener registers |listener| to receive callbacks when databases are updated.
func RegisterDatabaseUpdateListener(listener DatabaseUpdateListener) {
	DatabaseUpdateListeners = append(DatabaseUpdateListeners, listener)
}

// UpdateWorkingSet updates the working set with the ref given to the root value given
// |prevHash| is the hash of the expected WorkingSet struct stored in the ref, not the hash of the RootValue there.
func (ddb *DoltDB) UpdateWorkingSet(
	ctx context.Context,
	workingSetRef ref.WorkingSetRef,
	workingSet *WorkingSet,
	prevHash hash.Hash,
	meta *datas.WorkingSetMeta,
	replicationStatus *ReplicationStatusController,
) error {
	if workingSet.Ref() != workingSetRef {
		return fmt.Errorf("working set ref %s does not match target %s", workingSet.Ref(), workingSetRef)
	}
	_, err := ddb.CommitHeadUpdates(ctx, []HeadUpdate{WorkingSetUpdate{
		WorkingSet: workingSet,
		PrevHash:   prevHash,
		Meta:       meta,
	}}, replicationStatus)

	if err == nil {
		if headRef, e2 := workingSetRef.ToHeadRef(); e2 == nil && headRef.GetType() == ref.BranchRefType {
			branchName := headRef.GetPath()

			sqlCtx, ok := ctx.(*sql.Context)
			if ok {
				db := sqlCtx.GetCurrentDatabase()
				db, _ = SplitRevisionDbName(db)

				// record branch write activity for dolt_branch_activity. Errors here are non-fatal, ignored.
				BranchActivityWriteEvent(sqlCtx, db, branchName)
			}
		}
	}

	return err
}

// CommitHeadUpdates publishes all updates in one storage transaction. Each returned
// hash is the new dataset head for the input at the same index.
func (ddb *DoltDB) CommitHeadUpdates(
	ctx context.Context,
	updates []HeadUpdate,
	replicationStatus *ReplicationStatusController,
) ([]hash.Hash, error) {
	_, sqlContext := ctx.(*sql.Context)
	notifyListeners := sqlContext && len(DatabaseUpdateListeners) > 0
	var previousRoot hash.Hash
	var workingSetsBefore []*WorkingSet
	var err error
	if notifyListeners {
		// Only listeners need a snapshot and before / after working set values.
		previousRoot, err = ddb.NomsRoot(ctx)
		if err != nil {
			return nil, err
		}
		workingSetsBefore = make([]*WorkingSet, len(updates))
	}

	dsUpdates := make([]datas.DatasetUpdate, len(updates))
	for i, update := range updates {
		dsUpdates[i], err = update.BuildDatasetUpdate(ctx, ddb)
		if err != nil {
			return nil, err
		}

		if notifyListeners && ref.IsWorkingSet(dsUpdates[i].DatasetID()) {
			wsRef := ref.NewWorkingSetRef(dsUpdates[i].DatasetID())
			workingSetsBefore[i], err = ddb.ResolveWorkingSetAtRoot(ctx, wsRef, previousRoot)
			if errors.Is(err, ErrWorkingSetNotFound) {
				root, emptyErr := EmptyRootValue(ctx, ddb.vrw, ddb.ns)
				if emptyErr != nil {
					return nil, emptyErr
				}
				workingSetsBefore[i] = EmptyWorkingSet(wsRef).WithWorkingRoot(root)
			} else if err != nil {
				return nil, err
			}
		}
	}

	datasets, err := ddb.db.withReplicationStatusController(replicationStatus).CommitDatasets(ctx, dsUpdates)
	if err != nil {
		return nil, err
	}

	heads := make([]hash.Hash, len(datasets))
	for i, ds := range datasets {
		heads[i], _ = ds.MaybeHeadAddr()
		if notifyListeners && ds.IsWorkingSet() {
			after, err := newWorkingSet(ctx, ds.ID(), ddb.vrw, ddb.ns, ds)
			if err != nil {
				logrus.Errorf("error reading published working set for listeners: %s", err)
				continue
			}
			ddb.notifyWorkingRootUpdated(ctx, workingSetsBefore[i], after)
		}
	}

	return heads, nil
}

// notifyWorkingRootUpdated notifies listeners using the working sets from before
// and after a published batch. Listener failures are non-fatal.
func (ddb *DoltDB) notifyWorkingRootUpdated(ctx context.Context, before, after *WorkingSet) {
	sqlCtx, ok := ctx.(*sql.Context)
	if !ok || len(DatabaseUpdateListeners) == 0 {
		return
	}

	headRef, err := after.Ref().ToHeadRef()
	if err != nil {
		logrus.Errorf("error resolving working set head for listeners: %s", err)
		return
	}
	if headRef.GetType() != ref.BranchRefType {
		return
	}

	for _, listener := range DatabaseUpdateListeners {
		if err := listener.WorkingRootUpdated(sqlCtx, ddb.databaseName, headRef.GetPath(), before.WorkingRoot(), after.WorkingRoot()); err != nil {
			logrus.Errorf("error notifying working root listener of update: %s", err)
		}
	}
}

// DeleteWorkingSet deletes the working set given
func (ddb *DoltDB) DeleteWorkingSet(ctx context.Context, workingSetRef ref.WorkingSetRef) error {
	ds, err := ddb.db.GetDataset(ctx, workingSetRef.String())
	if err != nil {
		return err
	}

	_, err = ddb.db.Delete(ctx, ds, "")
	return err
}

func (ddb *DoltDB) DeleteTuple(ctx context.Context, key string) error {
	err := ddb.deleteRef(ctx, ref.NewTupleRef(key), nil, "")
	if err == ErrBranchNotFound {
		return ErrTupleNotFound
	}
	return err
}

func (ddb *DoltDB) DeleteTag(ctx context.Context, tag ref.DoltRef) error {
	err := ddb.deleteRef(ctx, tag, nil, "")

	if err == ErrBranchNotFound {
		return ErrTagNotFound
	}

	return err
}

// NewWorkspaceAtCommit create a new workspace at the commit given.
func (ddb *DoltDB) NewWorkspaceAtCommit(ctx context.Context, workRef ref.DoltRef, c *Commit) error {
	ds, err := ddb.db.GetDataset(ctx, workRef.String())
	if err != nil {
		return err
	}

	addr, err := c.HashOf()
	if err != nil {
		return err
	}

	ds, err = ddb.db.SetHead(ctx, ds, addr, "")

	return err
}

func (ddb *DoltDB) DeleteWorkspace(ctx context.Context, workRef ref.DoltRef) error {
	err := ddb.deleteRef(ctx, workRef, nil, "")

	if err == ErrBranchNotFound {
		return ErrWorkspaceNotFound
	}

	return err
}

// Rebase rebases the underlying db from disk, re-loading the manifest. Useful when another process might have made
// changes to the database we need to read.
func (ddb *DoltDB) Rebase(ctx context.Context) error {
	return datas.ChunkStoreFromDatabase(ddb.db).Rebase(ctx)
}

// GC performs garbage collection on this ddb.
//
// If |safepointF| is non-nil, it will be called at some point after the GC begins
// and before the GC ends. It will be called without
// Database/ValueStore/NomsBlockStore locks held. If should establish
// safepoints in every application-level in-progress read and write workflow
// against this DoltDB. Examples of doing this include, for example, blocking
// until no possibly-stale ChunkStore state is retained in memory, or failing
// certain in-progress operations which cannot be finalized in a timely manner,
// etc.
func (ddb *DoltDB) GC(ctx context.Context, gcConfig chunks.GCConfig, safepointController types.GCSafepointController) error {
	collector, ok := ddb.db.Database.(datas.GarbageCollector)
	if !ok {
		return fmt.Errorf("this database does not support garbage collection")
	}

	err := ddb.pruneUnreferencedDatasets(ctx)
	if err != nil {
		return err
	}

	datasets, err := ddb.db.Datasets(ctx)
	if err != nil {
		return err
	}

	newGen := make(hash.HashSet)
	oldGen := make(hash.HashSet)
	err = datasets.IterAll(ctx, func(keyStr string, h hash.Hash) error {
		var isOldGen bool
		switch {
		case ref.IsRef(keyStr):
			parsed, err := ref.Parse(keyStr)
			if err != nil && !errors.Is(err, ref.ErrUnknownRefType) {
				return err
			}

			refType := parsed.GetType()
			isOldGen = refType == ref.BranchRefType || refType == ref.RemoteRefType || refType == ref.InternalRefType
		}

		if isOldGen {
			oldGen.Insert(h)
		} else {
			newGen.Insert(h)
		}

		return nil
	})

	if err != nil {
		return err
	}

	return collector.GC(ctx, gcConfig, oldGen, newGen, safepointController)
}

func (ddb *DoltDB) ShallowGC(ctx context.Context) error {
	return datas.PruneTableFiles(ctx, ddb.db)
}

func (ddb *DoltDB) pruneUnreferencedDatasets(ctx context.Context) error {
	dd, err := ddb.db.Datasets(ctx)
	if err != nil {
		return err
	}

	var deletes []string
	_ = dd.IterAll(ctx, func(dsID string, _ hash.Hash) (err error) {
		if !ref.IsRef(dsID) && !ref.IsWorkingSet(dsID) {
			deletes = append(deletes, dsID)
		}
		return nil
	})

	// e.g. flushes
	for _, dsID := range deletes {
		ds, err := ddb.db.GetDataset(ctx, dsID)
		if err != nil {
			return err
		}

		ds, err = ddb.db.Delete(ctx, ds, "")
		if err != nil {
			return err
		}

		if ds.HasHead() {
			return fmt.Errorf("unsuccessful delete for dataset %s", ds.ID())
		}
	}

	return nil
}

// PullChunks initiates a pull into this database from the source database
// given, pulling all chunks reachable from the given targetHash. Pull progress
// is communicated over the provided channel.
func (ddb *DoltDB) PullChunks(
	ctx context.Context,
	tempDir string,
	srcDB *DoltDB,
	targetHashes []hash.Hash,
	statsCh chan pull.Stats,
	skipHashes hash.HashSet,
) error {
	return pullHash(ctx, ddb.db, srcDB.db, targetHashes, tempDir, statsCh, skipHashes)
}

func pullHash(
	ctx context.Context,
	destDB, srcDB datas.Database,
	targetHashes []hash.Hash,
	tempDir string,
	statsCh chan pull.Stats,
	skipHashes hash.HashSet,
) error {
	srcCS := datas.ChunkStoreFromDatabase(srcDB)
	destCS := datas.ChunkStoreFromDatabase(destDB)
	waf := types.WalkAddrsForNBF(srcDB.Format(), skipHashes)

	srcCanUsePuller, err := datas.CanUsePuller(ctx, srcDB)
	if err != nil {
		return err
	}
	destCanUsePuller, err := datas.CanUsePuller(ctx, destDB)
	if err != nil {
		return err
	}
	if srcCanUsePuller && destCanUsePuller {
		puller, err := pull.NewPuller(ctx, tempDir, defaultTargetFileSize, srcCS, destCS, waf, targetHashes, statsCh)
		if err == pull.ErrDBUpToDate {
			return nil
		} else if err != nil {
			return err
		}

		return puller.Pull(ctx)
	} else {
		return errors.New("Puller not supported")
	}
}

func (ddb *DoltDB) getAddrs(c chunks.Chunk) chunks.InsertAddrsCb {
	return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
		return types.InsertAddrsFromNomsValue(c, ddb.Format(), addrs)
	}
}

func (ddb *DoltDB) Clone(ctx context.Context, tempTableDir string, destDB *DoltDB, eventCh chan<- pull.TableFileEvent) error {
	// When cloning into destDB, we don't want to immediately conjoin
	// whatever table files we end copying into destDB. If destDB
	// goes on to be used as a normal database, then its default
	// conjoin strategy can prevail, but especially for something
	// like taking a backup, conjoining immediately just because
	// newgen + oldgen was near the threshold is contrary to our
	// immediate goals.
	destDB.disableConjoin()
	defer destDB.restoreDefaultConjoinBehavior()
	return pull.Clone(ctx,
		datas.ChunkStoreFromDatabase(ddb.db),
		datas.ChunkStoreFromDatabase(destDB.db),
		ddb.getAddrs,
		tempTableDir,
		eventCh)
}

// PruneUnreferencedTableFilesWithGrace reclaims table files in this database's
// storage directories that no manifest references, provided nothing in those
// directories has been modified within |grace|.
//
// This exists for backup destinations, which are opened without a chunk
// journal and so are written without a cross-process lock: an interrupted sync
// strands a complete, unreferenced table file that nothing else reclaims.
//
// Returns [nbs.ErrGracePruneUnsupported] for stores this does not apply to.
func (ddb *DoltDB) PruneUnreferencedTableFilesWithGrace(ctx context.Context, grace time.Duration) (nbs.PruneStats, error) {
	cs := datas.ChunkStoreFromDatabase(ddb.db)
	pruner, ok := cs.(nbs.GracePruner)
	if !ok {
		return nbs.PruneStats{}, nbs.ErrGracePruneUnsupported
	}
	return pruner.PruneUnreferencedWithGrace(ctx, grace)
}

// Returns |true| if the underlying ChunkStore for this DoltDB implements |chunks.TableFileStore|.
func (ddb *DoltDB) IsTableFileStore() bool {
	_, ok := datas.ChunkStoreFromDatabase(ddb.db).(chunks.TableFileStore)
	return ok
}

// Internally used to temporarily disable conjoin.  Only works on
// NomsBlockStore and some friends (MetricsWrapper,
// GenerationalNBS...)
func (ddb *DoltDB) disableConjoin() {
	cs := datas.ChunkStoreFromDatabase(ddb.db)
	if i, ok := cs.(nbs.DynamicConjoin); ok {
		i.DisableConjoin()
	}
}

// If disableConjoin is called, this will restore the behavior back to
// its default.  NomsBlockStore and some friends (MetricsWrapper,
// GenerationalNBS...).
func (ddb *DoltDB) restoreDefaultConjoinBehavior() {
	cs := datas.ChunkStoreFromDatabase(ddb.db)
	if i, ok := cs.(nbs.DynamicConjoin); ok {
		i.RestoreDefaultConjoinBehavior()
	}
}

// Iterates an unspecified number of previous root hashes for this
// DoltDB, including the time at which they were written. Ends by
// visiting the current root hash.
//
// Only works in the case that the underlying store is a
// NomsBlockStore instance which exposes its roots through
// IterateRoots.  Otherwise returns |nil| without visiting any roots,
// including the current one.
func (ddb *DoltDB) IterateRoots(ctx context.Context, cb func(root string, timestamp *time.Time) error) error {
	cs := datas.ChunkStoreFromDatabase(ddb.db)

	if generationalNBS, ok := cs.(*nbs.GenerationalNBS); ok {
		cs = generationalNBS.NewGen()
	}

	if nbsStore, ok := cs.(*nbs.NomsBlockStore); ok {
		return nbsStore.IterateRoots(ctx, cb)
	} else {
		return nil
	}
}

// SetCrashOnFatalError puts the store into a mode where it will
// crash the running process is there is a fatal I/O error which
// prevents Dolt from being able to continue safely while
// continuing to accept writes to this database. This is typically
// the correct behavior for a long-lived process working with a
// local, non-read-only database.
func (ddb *DoltDB) SetCrashOnFatalError() {
	cs := datas.ChunkStoreFromDatabase(ddb.db)
	if nbs, ok := cs.(interface {
		SetFatalBehavior(dherrors.FatalBehavior)
	}); ok {
		nbs.SetFatalBehavior(dherrors.FatalBehaviorCrash)
	}
}

// An approximate representation of how large the on-disk storage is for a DoltDB.
type StoreSizes struct {
	// For ChunkJournal stores, this will be size of the journal file. A size
	// of zero does not mean the store is not journaled. The store could be
	// journaled, and the journal could be empty.
	JournalBytes uint64
	// For Generational storages this will be the size of the new gen. It will
	// include any JournalBytes. A size of zero does not mean the store is not
	// generational, since it could be the case that the store is generational
	// but everything in it is in the old gen. In practice, given how we build
	// oldgen references today, this will never be the case--there is always
	// a little bit of data that only goes in the newgen.
	NewGenBytes uint64
	// This is the approximate total on-disk storage overhead of the store.
	// It includes Journal and NewGenBytes, if there are any.
	TotalBytes uint64
}

func (ddb *DoltDB) StoreSizes(ctx context.Context) (StoreSizes, error) {
	cs := datas.ChunkStoreFromDatabase(ddb.db)
	if generationalNBS, ok := cs.(*nbs.GenerationalNBS); ok {
		newgen := generationalNBS.NewGen()
		newGenTFS, newGenTFSOk := newgen.(chunks.TableFileStore)
		totalTFS, totalTFSOk := cs.(chunks.TableFileStore)
		newGenNBS, newGenNBSOk := newgen.(*nbs.NomsBlockStore)
		if !(newGenTFSOk && totalTFSOk && newGenNBSOk) {
			return StoreSizes{}, fmt.Errorf("unexpected newgen or chunk store type for *nbs.GenerationalNBS instance; cannot take store sizes: cs: %T, newgen: %T", cs, newgen)
		}
		newgenSz, err := newGenTFS.Size(ctx)
		if err != nil {
			return StoreSizes{}, err
		}
		totalSz, err := totalTFS.Size(ctx)
		if err != nil {
			return StoreSizes{}, err
		}
		journalSz, ok, err := newGenNBS.ChunkJournalSize(ctx)
		if err != nil {
			return StoreSizes{}, err
		}
		if ok {
			return StoreSizes{
				JournalBytes: uint64(journalSz),
				NewGenBytes:  newgenSz,
				TotalBytes:   totalSz,
			}, nil
		} else {
			return StoreSizes{
				NewGenBytes: newgenSz,
				TotalBytes:  totalSz,
			}, nil
		}
	} else {
		totalTFS, totalTFSOk := cs.(chunks.TableFileStore)
		if !totalTFSOk {
			return StoreSizes{}, fmt.Errorf("unexpected chunk store type for non-*nbs.GenerationalNBS ddb.db instance; cannot take store sizes: cs: %T", cs)
		}
		totalSz, err := totalTFS.Size(ctx)
		if err != nil {
			return StoreSizes{}, err
		}
		return StoreSizes{
			TotalBytes: totalSz,
		}, nil
	}
}

// DatasetsByRootHash returns the DatasetsMap for the specified root |hashof|.
func (ddb *DoltDB) DatasetsByRootHash(ctx context.Context, hashof hash.Hash) (datas.DatasetsMap, error) {
	return ddb.db.DatasetsByRootHash(ctx, hashof)
}

func (ddb *DoltDB) PrependCommitHooks(ctx context.Context, hooks ...CommitHook) *DoltDB {
	ddb.db.hooks.prepend(hooks...)
	return ddb
}

func (ddb *DoltDB) ExecuteCommitHooks(ctx context.Context, datasetId string) error {
	ds, err := ddb.db.GetDataset(ctx, datasetId)
	if err != nil {
		return err
	}
	ddb.db.ExecuteCommitHooks(ctx, ds, false)
	return nil
}

// ExecuteReplicaCommitHooks is like ExecuteCommitHooks but only fires hooks
// that return true from ExecuteForReplicaWrite(). This is used when the write
// comes through the cluster replication endpoint on a standby replica, where
// replication hooks should not fire to avoid loops, but maintenance hooks like
// auto GC and stats should still run.
func (ddb *DoltDB) ExecuteReplicaCommitHooks(ctx context.Context, datasetId string) error {
	ds, err := ddb.db.GetDataset(ctx, datasetId)
	if err != nil {
		return err
	}
	ddb.db.ExecuteCommitHooks(ctx, ds, true)
	return nil
}

func (ddb *DoltDB) GetBranchesByRootHash(ctx context.Context, rootHash hash.Hash) ([]RefWithHash, error) {
	dss, err := ddb.db.DatasetsByRootHash(ctx, rootHash)
	if err != nil {
		return nil, err
	}

	var refs []RefWithHash

	err = dss.IterAll(ctx, func(key string, addr hash.Hash) error {
		keyStr := key

		var dref ref.DoltRef
		if ref.IsRef(keyStr) {
			dref, err = ref.Parse(keyStr)
			if err != nil {
				return err
			}

			if _, ok := branchRefFilter[dref.GetType()]; ok {
				refs = append(refs, RefWithHash{dref, addr})
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return refs, nil
}

// AddStash takes current branch head commit, stash root value and stash metadata to create a new stash.
// It stores the new stash object in stash list Dataset, which can be created if it does not exist.
// Otherwise, it updates the stash list Dataset as there can only be one stashes Dataset.
func (ddb *DoltDB) AddStash(ctx context.Context, head *Commit, stash RootValue, meta *datas.StashMeta, stashName string) error {
	stashesDS, err := ddb.db.GetDataset(ctx, ref.NewStashRef(stashName).String())
	if err != nil {
		return err
	}

	headCommitAddr, err := head.HashOf()
	if err != nil {
		return err
	}

	_, stashVal, err := ddb.writeRootValue(ctx, stash)
	if err != nil {
		return err
	}

	nbf := ddb.Format()
	vrw := ddb.ValueReadWriter()
	stashAddr, _, err := datas.NewStash(ctx, nbf, vrw, stashVal, headCommitAddr, meta)
	if err != nil {
		return err
	}

	// this either creates new stash list dataset or loads current stash list dataset if exists.
	stashList, err := datas.LoadStashList(ctx, ddb.NodeStore(), vrw, stashesDS)
	if err != nil {
		return err
	}

	stashListAddr, err := stashList.AddStash(ctx, vrw, stashAddr)
	if err != nil {
		return err
	}

	stashesDS, err = ddb.db.UpdateStashList(ctx, stashesDS, stashListAddr)
	return err
}

func (ddb *DoltDB) SetStatistics(ctx context.Context, branch string, addr hash.Hash) error {
	statsDs, err := ddb.db.GetDataset(ctx, ref.NewStatsRef().String())
	if err != nil {
		return err
	}
	_, err = ddb.db.SetStatsRef(ctx, statsDs, addr)
	return err
}

func (ddb *DoltDB) DropStatisics(ctx context.Context) error {
	statsDs, err := ddb.db.GetDataset(ctx, ref.NewStatsRef().String())

	_, err = ddb.db.Delete(ctx, statsDs, "")
	if err != nil {
		return err
	}
	return nil
}

var ErrNoStatistics = errors.New("no statistics found")

// GetStatistics returns the value of the singleton ref.StatsRef for this database
func (ddb *DoltDB) GetStatistics(ctx context.Context) (prolly.Map, error) {
	ds, err := ddb.db.GetDataset(ctx, ref.NewStatsRef().String())
	if err != nil {
		return prolly.Map{}, err
	}

	if !ds.HasHead() {
		return prolly.Map{}, ErrNoStatistics
	}

	stats, err := datas.LoadStatistics(ctx, ddb.NodeStore(), ddb.ValueReadWriter(), ds)
	if err != nil {
		return prolly.Map{}, err
	}

	return stats.Map(), nil

}

// RemoveStashAtIdx takes and index of a stash to remove from the stash list map.
// It removes a Stash message from stash list Dataset, which cannot be performed
// by database Delete function. This function removes a single stash only and stash
// list dataset does not get removed if there are no entries left.
func (ddb *DoltDB) RemoveStashAtIdx(ctx context.Context, idx int, stashName string) error {
	stashesDS, err := ddb.db.GetDataset(ctx, ref.NewStashRef(stashName).String())
	if err != nil {
		return err
	}

	if !stashesDS.HasHead() {
		return errors.New("No stash entries found.")
	}

	vrw := ddb.ValueReadWriter()
	stashList, err := datas.LoadStashList(ctx, ddb.NodeStore(), vrw, stashesDS)
	if err != nil {
		return err
	}

	stashListAddr, err := stashList.RemoveStashAtIdx(ctx, vrw, idx)
	if err != nil {
		return err
	}

	stashListCount, err := stashList.Count()
	if err != nil {
		return err
	}
	// if the stash list is empty, remove the stash list Dataset from the database
	if stashListCount == 0 {
		return ddb.RemoveAllStashes(ctx, stashName)
	}

	stashesDS, err = ddb.db.UpdateStashList(ctx, stashesDS, stashListAddr)
	return err
}

// RemoveAllStashes removes the stash list Dataset from the database,
// which equivalent to removing Stash entries from the stash list.
func (ddb *DoltDB) RemoveAllStashes(ctx context.Context, stashName string) error {
	err := ddb.deleteRef(ctx, ref.NewStashRef(stashName), nil, "")
	if err == ErrBranchNotFound {
		return nil
	}
	return err
}

var stashRefFilter = map[ref.RefType]struct{}{ref.StashRefType: {}}

// GetStashes returns array of Stash objects containing all stash entries in the stash list Dataset.
func (ddb *DoltDB) GetStashes(ctx context.Context) ([]*Stash, error) {
	stashRefs, err := ddb.GetRefsOfType(ctx, stashRefFilter)
	if err != nil {
		return nil, err
	}
	var stashList []*Stash
	for _, stash := range stashRefs {
		reference := ref.NewStashRef(stash.String()).String()
		stashDS, err := ddb.db.GetDataset(ctx, reference)
		if err != nil {
			return nil, err
		}
		newStashes, err := getStashList(ctx, stashDS, ddb.vrw, ddb.NodeStore(), reference)
		if err != nil {
			return nil, err
		}
		stashList = append(stashList, newStashes...)
	}

	return stashList, nil
}

func (ddb *DoltDB) GetCommandLineStashes(ctx context.Context) ([]*Stash, error) {
	var stashList []*Stash
	reference := ref.NewStashRef(DoltCliRef).String()
	stashDS, err := ddb.db.GetDataset(ctx, reference)
	if err != nil {
		return nil, err
	}

	// If the refs/stashes/dolt-cli is empty, hasHead will return false.
	// In this case we want to end early and return no stashes.
	if !stashDS.HasHead() {
		return nil, nil
	}
	newStashes, err := getStashList(ctx, stashDS, ddb.vrw, ddb.NodeStore(), reference)
	if err != nil {
		return nil, err
	}
	stashList = append(stashList, newStashes...)

	return stashList, nil
}

// GetStashHashAtIdx returns hash address only of the stash at given index.
func (ddb *DoltDB) GetStashHashAtIdx(ctx context.Context, idx int, stashName string) (hash.Hash, error) {
	ds, err := ddb.db.GetDataset(ctx, ref.NewStashRef(stashName).String())
	if err != nil {
		return hash.Hash{}, err
	}

	if !ds.HasHead() {
		return hash.Hash{}, errors.New("No stash entries found.")
	}

	return getStashHashAtIdx(ctx, ds, ddb.NodeStore(), idx)
}

// GetStashRootAndHeadCommitAtIdx returns root value of stash working set and head commit of the branch that the stash was made on
// of the stash at given index.
func (ddb *DoltDB) GetStashRootAndHeadCommitAtIdx(ctx context.Context, idx int, stashName string) (RootValue, *Commit, *datas.StashMeta, error) {
	ds, err := ddb.db.GetDataset(ctx, ref.NewStashRef(stashName).String())
	if err != nil {
		return nil, nil, nil, err
	}

	if !ds.HasHead() {
		return nil, nil, nil, errors.New("No stash entries found.")
	}

	return getStashAtIdx(ctx, ds, ddb.vrw, ddb.NodeStore(), idx)
}

// PersistGhostCommits persists the set of ghost commits to the database. This is how the application layer passes
// information about ghost commits to the storage layer. This can be called multiple times over the course of performing
// a shallow clone, but should not be called after the clone is complete.
func (ddb *DoltDB) PersistGhostCommits(ctx context.Context, ghostCommits hash.HashSet) error {
	return ddb.db.Database.PersistGhostCommitIDs(ctx, ghostCommits)
}

// IsShallow reports whether this database is a shallow clone, meaning some of
// its history was never fetched and is represented by ghost commits. Storage
// formats that do not support shallow clones always report false.
func (ddb *DoltDB) IsShallow() bool {
	gcs, ok := datas.ChunkStoreFromDatabase(ddb.db).(chunks.GenerationalCS)
	if !ok {
		return false
	}
	return gcs.GhostGen().HasGhosts()
}

// Purge in-memory read caches associated with this DoltDB. This needs
// to be done at a specific point during a GC operation to ensure that
// everything the application layer sees still exists in the database
// after the GC operation is completed.
func (ddb *DoltDB) PurgeCaches() {
	ddb.vrw.PurgeCaches()
	ddb.ns.PurgeCaches()
}

const (
	DbRevisionDelimiter      = "/"
	DbRevisionDelimiterAlias = "@"
)

// DBRevisionDelimiters contains revision delimiters for database names.
var DBRevisionDelimiters = []string{DbRevisionDelimiter, DbRevisionDelimiterAlias}

// RevisionDbName returns the name of the revision db for the base name and revision string given
func RevisionDbName(baseName string, rev string) string {
	return baseName + DbRevisionDelimiter + rev
}

// SplitRevisionDbName returns the base database name and revision from a revision-qualified name. Resolves on the
// [DbRevisionDelimiter] and [DbRevisionDelimiterAlias]. Unqualified names are returned as the base name with an
// empty revision. If both delimiters are present in the DB name, the one with the lowest index is used.
func SplitRevisionDbName(dbName string) (base string, revision string) {
	lowest := len(dbName)
	base = dbName
	for _, delimiter := range DBRevisionDelimiters {
		if idx := strings.Index(dbName, delimiter); idx != -1 {
			if idx < lowest {
				lowest = idx
				if b, r, ok := strings.Cut(dbName, delimiter); ok {
					base = b
					revision = r
				}
			}
		}
	}

	return base, revision
}
