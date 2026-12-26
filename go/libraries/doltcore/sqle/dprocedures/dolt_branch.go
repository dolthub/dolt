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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqlserver"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/datas"
)

var (
	EmptyBranchNameErr = errors.New("error: cannot branch empty string")
	InvalidArgErr      = errors.New("error: invalid usage")
)

// doltBranch is the stored procedure version for the CLI command `dolt branch`.
func doltBranch(ctx *sql.Context, args ...string) (sql.RowIter, error) {
	res, err := doDoltBranch(ctx, args)
	if err != nil {
		return nil, err
	}
	return rowToIter(int64(res)), nil
}

func doDoltBranch(ctx *sql.Context, args []string) (int, error) {
	dbName := ctx.GetCurrentDatabase()

	if len(dbName) == 0 {
		return 1, fmt.Errorf("Empty database name.")
	}

	// CreateBranchArgParser has the common flags for the command line and the stored procedure.
	// The stored procedure doesn't support all actions, so we have a shorter description for -r.
	ap := cli.CreateBranchArgParser()
	ap.SupportsFlag(cli.RemoteParam, "r", "Delete a remote tracking branch.")
	apr, err := ap.Parse(args)
	if err != nil {
		return 1, err
	}

	dSess := dsess.DSessFromSess(ctx.Session)
	dbData, ok := dSess.GetDbData(ctx, dbName)
	if !ok {
		return 1, fmt.Errorf("Could not load database %s", dbName)
	}

	if apr.Contains(cli.OrphanFlag) {
		for _, opt := range ap.Supported {
			if opt.Name != cli.OrphanFlag && opt.Name != cli.ForceFlag && apr.Contains(opt.Name) {
				return 1, fmt.Errorf("--%s cannot be used with --%s", cli.OrphanFlag, opt.Name)
			}
		}
	}

	var rsc doltdb.ReplicationStatusController

	switch {
	case apr.Contains(cli.CopyFlag):
		err = copyBranch(ctx, dbName, dbData, apr, &rsc, true)
	case apr.Contains(cli.MoveFlag):
		err = renameBranch(ctx, dbData, apr, dSess, dbName, &rsc)
	case apr.Contains(cli.DeleteFlag), apr.Contains(cli.DeleteForceFlag):
		err = deleteBranches(ctx, dbData, apr, dSess, dbName, &rsc)
	case apr.Contains(cli.SetUpstreamToFlag):
		err = setBranchUpstream(ctx, dbName, dbData, apr, &rsc)
	default:
		err = createNewBranch(ctx, dbName, dbData, apr, &rsc)
	}

	if err != nil {
		return 1, err
	} else {
		return 0, commitTransaction(ctx, dSess, &rsc)
	}
}

func commitTransaction(ctx *sql.Context, dSess *dsess.DoltSession, rsc *doltdb.ReplicationStatusController) error {
	currentTx := ctx.GetTransaction()

	err := dSess.CommitTransaction(ctx, currentTx)
	if err != nil {
		return err
	}
	newTx, err := dSess.StartTransaction(ctx, sql.ReadWrite)
	if err != nil {
		return err
	}
	ctx.SetTransaction(newTx)

	if rsc != nil {
		dsess.WaitForReplicationController(ctx, *rsc)
	}

	return nil
}

// renameBranch takes DoltSession and database name to try accessing file system for dolt database.
// If the oldBranch being renamed is the current branch on CLI, then RepoState head will be updated with the newBranch ref.
func renameBranch(ctx *sql.Context, dbData env.DbData[*sql.Context], apr *argparser.ArgParseResults, sess *dsess.DoltSession, dbName string, rsc *doltdb.ReplicationStatusController) error {
	if apr.NArg() != 2 {
		return InvalidArgErr
	}
	oldBranchName, newBranchName := apr.Arg(0), apr.Arg(1)
	if oldBranchName == "" || newBranchName == "" {
		return EmptyBranchNameErr
	}
	if err := branch_control.CanDeleteBranch(ctx, oldBranchName); err != nil {
		return err
	}
	if err := dsess.CheckWritePrivilege(ctx); err != nil {
		return err
	}
	if err := branch_control.CanCreateBranch(ctx, newBranchName); err != nil {
		return err
	}
	if err := validateBranchNotActiveInCaller(ctx, sess, dbName, oldBranchName); err != nil {
		return err
	}
	force := apr.Contains(cli.ForceFlag)

	if !force {
		err := validateBranchNotActiveInAnySession(ctx, oldBranchName)
		if err != nil {
			return err
		}
		var headOnCLI string
		fs, err := sess.Provider().FileSystemForDatabase(dbName)
		if err == nil {
			if repoState, err := env.LoadRepoState(fs); err == nil {
				headOnCLI = repoState.Head.Ref.GetPath()
			}
		}
		if headOnCLI == oldBranchName && sqlserver.RunningInServerMode() && !shouldAllowDefaultBranchDeletion(ctx) {
			return fmt.Errorf("unable to rename branch '%s', because it is the default branch for "+
				"database '%s'; this can by changed on the command line, by stopping the sql-server, "+
				"running `dolt checkout <another_branch> and restarting the sql-server", oldBranchName, dbName)
		}

	} else if err := branch_control.CanDeleteBranch(ctx, newBranchName); err != nil {
		// If force is enabled, we can overwrite the destination branch, so we require a permission check here, even if the
		// destination branch doesn't exist. An unauthorized user could simply rerun the command without the force flag.
		return err
	}

	headRef, err := dbData.Rsr.CWBHeadRef(ctx)
	if err != nil {
		return err
	}
	activeSessionBranch := headRef.GetPath()

	err = sess.BranchOps().RenameBranch(ctx, dbName, dbData, oldBranchName, newBranchName, force, rsc)
	if err != nil {
		if existsErr := actions.BranchExistsError(err); existsErr != nil {
			return existsErr
		}
		return err
	}

	// The current branch on CLI can be deleted as user can be on different branch on SQL and delete it from SQL session.
	// To update current head info on RepoState, we need DoltEnv to load CLI environment.
	if fs, err := sess.Provider().FileSystemForDatabase(dbName); err == nil {
		if repoState, err := env.LoadRepoState(fs); err == nil {
			if repoState.Head.Ref.GetPath() == oldBranchName {
				repoState.Head.Ref = ref.NewBranchRef(newBranchName)
				repoState.Save(fs)
			}
		}
	}

	err = sess.RenameBranchState(ctx, dbName, oldBranchName, newBranchName)
	if err != nil {
		return err
	}

	// If the active branch of the SQL session was renamed, switch to the new branch.
	if oldBranchName == activeSessionBranch {
		wsRef, err := ref.WorkingSetRefForHead(ref.NewBranchRef(newBranchName))
		if err != nil {
			return err
		}

		err = sess.SwitchWorkingSet(ctx, dbName, wsRef)
		if err != nil {
			return err
		}
	}

	// Update init.defaultbranch config if the renamed branch was the default branch
	doltConfig := loadConfig(ctx)
	currentDefaultBranch := doltConfig.GetStringOrDefault(config.InitBranchName, "")
	if currentDefaultBranch == oldBranchName {
		// Get the local config for writing
		if localConfig, ok := doltConfig.GetConfig(env.LocalConfig); ok {
			err = localConfig.SetStrings(map[string]string{config.InitBranchName: newBranchName})
			if err != nil {
				return fmt.Errorf("failed to update init.defaultbranch config: %w", err)
			}
		}
	}

	return nil
}

// deleteBranches takes DoltSession and database name to try accessing file system for dolt database.
// If the database is not session state db and the branch being deleted is the current branch on CLI, it will update
// the RepoState to set head as empty branchRef.
func deleteBranches(ctx *sql.Context, dbData env.DbData[*sql.Context], apr *argparser.ArgParseResults, sess *dsess.DoltSession, dbName string, rsc *doltdb.ReplicationStatusController) error {
	if apr.NArg() == 0 {
		return InvalidArgErr
	}

	currBase, currBranch := doltdb.SplitRevisionDbName(ctx.GetCurrentDatabase())

	// The current branch on CLI can be deleted as user can be on different branch on SQL and delete it from SQL session.
	// To update current head info on RepoState, we need DoltEnv to load CLI environment.
	var headOnCLI string
	fs, err := sess.Provider().FileSystemForDatabase(dbName)
	if err == nil {
		if repoState, err := env.LoadRepoState(fs); err == nil {
			headOnCLI = repoState.Head.Ref.GetPath()
		}
	}

	// Verify that we can delete all branches before continuing
	for _, branchName := range apr.Args {
		if err = branch_control.CanDeleteBranch(ctx, branchName); err != nil {
			return err
		}
	}
	if err = dsess.CheckWritePrivilege(ctx); err != nil {
		return err
	}
	for _, branchName := range apr.Args {
		if err = validateBranchNotActiveInCaller(ctx, sess, dbName, branchName); err != nil {
			return err
		}
	}

	dSess := dsess.DSessFromSess(ctx.Session)
	for _, branchName := range apr.Args {
		if len(branchName) == 0 {
			return EmptyBranchNameErr
		}

		force := apr.Contains(cli.DeleteForceFlag) || apr.Contains(cli.ForceFlag)
		if !force {
			err = validateBranchNotActiveInAnySession(ctx, branchName)
			if err != nil {
				return err
			}
		}

		// If we deleted the branch this client is connected to, change the current branch to the default
		// TODO: this would be nice to do for every other session (or maybe invalidate sessions on this branch)
		if strings.EqualFold(currBranch, branchName) {
			ctx.SetCurrentDatabase(currBase)
		}

		if headOnCLI == branchName && sqlserver.RunningInServerMode() && !shouldAllowDefaultBranchDeletion(ctx) {
			return fmt.Errorf("unable to delete branch '%s', because it is the default branch for "+
				"database '%s'; this can by changed on the command line, by stopping the sql-server, "+
				"running `dolt checkout <another_branch> and restarting the sql-server", branchName, dbName)
		}

		err = dSess.BranchOps().DeleteBranch(ctx, dbName, dbData, branchName, actions.DeleteOptions{
			Force:  force,
			Remote: apr.Contains(cli.RemoteParam),
		}, rsc)
		if err != nil {
			return err
		}

		// Drop this session's state for the branch, so that it doesn't try to commit changes to it. If the session has
		// the branch checked out, it switches to the default head.
		err = dSess.RemoveBranchState(ctx, currBase, branchName)
		if err != nil {
			return err
		}
	}

	return nil
}

// shouldAllowDefaultBranchDeletion returns true if the default branch deletion check should be
// bypassed for testing. This should only ever be true for tests that need to invalidate a databases
// default branch to test recovery from a bad state. We determine if the check should be bypassed by
// looking for the presence of an undocumented dolt user var, dolt_allow_default_branch_deletion.
func shouldAllowDefaultBranchDeletion(ctx *sql.Context) bool {
	_, userVar, _ := ctx.Session.GetUserVariable(ctx, "dolt_allow_default_branch_deletion")
	return userVar != nil
}

// validateBranchNotActiveInCaller returns an error if a caller of the running stored routine is on the branch. Even
// --force doesn't allow deleting or renaming it, since the session goes back to it when the routine ends.
func validateBranchNotActiveInCaller(ctx *sql.Context, sess *dsess.DoltSession, dbName, branchName string) error {
	baseName, _ := doltdb.SplitRevisionDbName(dbName)
	callerHeads, err := sess.CallerHeads(ctx, baseName)
	if err != nil {
		return err
	}
	for _, head := range callerHeads {
		if strings.EqualFold(head, branchName) {
			return fmt.Errorf("cannot delete or rename branch '%s' in a stored routine whose caller is using it", branchName)
		}
	}
	return nil
}

// validateBranchNotActiveInAnySession returns an error if the specified branch is currently
// selected as the active branch for any active server sessions.
func validateBranchNotActiveInAnySession(ctx *sql.Context, branchName string) error {
	currentDbName := ctx.GetCurrentDatabase()
	currentDbName, _ = doltdb.SplitRevisionDbName(currentDbName)
	if currentDbName == "" {
		return nil
	}

	if sqlserver.RunningInServerMode() == false {
		return nil
	}

	runningServer := sqlserver.GetRunningServer()
	if runningServer == nil {
		return nil
	}
	sessionManager := runningServer.SessionManager()

	return sessionManager.Iter(func(session sql.Session) (bool, error) {
		if session.ID() == ctx.Session.ID() {
			return false, nil
		}

		sess, ok := session.(*dsess.DoltSession)
		if !ok {
			return false, fmt.Errorf("unexpected session type: %T", session)
		}

		activeHeads, err := sess.ActiveHeads(ctx, currentDbName)
		if err != nil {
			// A session whose head we can't resolve isn't using this branch
			return false, nil
		}

		for _, activeHead := range activeHeads {
			if strings.EqualFold(activeHead, branchName) {
				return false, fmt.Errorf("unsafe to delete or rename branches in use in other sessions; " +
					"use --force to force the change")
			}
		}

		return false, nil
	})
}

// TODO: the config should be available via the context, it's unnecessary to do an env.Load here and this should be removed
func loadConfig(ctx *sql.Context) *env.DoltCliConfig {
	// When executing branch actions from SQL, we don't have access to a DoltEnv like we do from
	// within the CLI. We can fake it here enough to get a DoltCliConfig, but we can't rely on the
	// DoltEnv because tests and production will run with different settings (e.g. in-mem versus file).
	dEnv := env.LoadWithoutDB(ctx, env.GetCurrentUserHomeDir, filesys.LocalFS, doltdb.LocalDirDoltDB, "")
	return dEnv.Config
}

func setBranchUpstream(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], apr *argparser.ArgParseResults, rsc *doltdb.ReplicationStatusController) error {
	var branchName, fullRemote string
	var err error

	if apr.NArg() == 0 {
		branchName, err = currentBranch(ctx)
		if err != nil {
			return err
		}
	} else {
		branchName = apr.Arg(0)
		ok, err := actions.IsBranch(ctx, dbData.Ddb, branchName)
		if err != nil {
			return err
		}
		if !ok {
			return createNewBranch(ctx, dbName, dbData, apr, rsc)
		}
	}

	if apr.NArg() > 2 {
		return InvalidArgErr
	}
	fullRemote, ok := apr.GetValue(cli.SetUpstreamToFlag)
	if !ok {
		return fmt.Errorf("could not parse upstream value for dolt branch")
	}

	remoteName, remoteBranch, err := validateTracking(ctx, dbData, fullRemote, branchName)
	if err != nil {
		return err
	}

	refSpec, err := ref.ParseRefSpecForRemote(remoteName, remoteBranch)
	if err != nil {
		return err
	}
	err = env.SetRemoteUpstreamForRefSpec(dbData.Rsw, refSpec, remoteName, ref.NewBranchRef(branchName))
	if err != nil {
		return err
	}
	return nil
}

func createNewBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], apr *argparser.ArgParseResults, rsc *doltdb.ReplicationStatusController) error {
	if apr.NArg() == 0 || apr.NArg() > 2 {
		return InvalidArgErr
	}

	var branchName = apr.Arg(0)
	var startPt = "HEAD"
	if len(branchName) == 0 {
		return EmptyBranchNameErr
	}

	var remoteName, remoteBranch string
	var refSpec ref.RefSpec
	var err error
	var trackVal string
	var setTrackUpstream bool
	if apr.Contains(cli.SetUpstreamToFlag) && apr.Contains(cli.TrackFlag) {
		return fmt.Errorf("error: --%s and --%s are mutually exclusive options.", cli.SetUpstreamToFlag, cli.TrackFlag)
	} else if apr.Contains(cli.SetUpstreamToFlag) {
		trackVal, setTrackUpstream = apr.GetValue(cli.SetUpstreamToFlag)
	} else if apr.Contains(cli.TrackFlag) {
		if apr.NArg() == 1 {
			trackVal, err = currentBranch(ctx)
			if err != nil {
				return err
			}
		} else if apr.NArg() == 2 {
			trackVal = apr.Arg(1)
		} else {
			return InvalidArgErr
		}
		setTrackUpstream = true
	}

	if apr.NArg() == 2 && !apr.Contains(cli.TrackFlag) {
		startPt = apr.Arg(1)
	}
	if len(startPt) == 0 {
		return InvalidArgErr
	}

	if setTrackUpstream {
		remoteName, remoteBranch, err = validateTracking(ctx, dbData, trackVal, branchName)
		if err != nil {
			return err
		}
		refSpec, err = ref.ParseRefSpecForRemote(remoteName, remoteBranch)
		if err != nil {
			return err
		}
	}

	err = checkCanCreateBranch(ctx, branchName, apr.Contains(cli.ForceFlag))
	if err != nil {
		return err
	}
	if apr.Contains(cli.OrphanFlag) {
		return createOrphanBranch(ctx, dbName, dbData, branchName, startPt, apr.Contains(cli.ForceFlag), rsc)
	}
	err = createBranch(ctx, dbName, dbData, branchName, startPt, apr.Contains(cli.ForceFlag), rsc)
	if err != nil {
		return err
	}

	if setTrackUpstream {
		// at this point new branch is created
		err = env.SetRemoteUpstreamForRefSpec(dbData.Rsw, refSpec, remoteName, ref.NewBranchRef(branchName))
		if err != nil {
			return err
		}
	}

	return nil
}

// checkCanCreateBranch returns an error if the current user may not create |branchName|, or, when |force| is set, may not
// overwrite it.
func checkCanCreateBranch(ctx *sql.Context, branchName string, force bool) error {
	if err := branch_control.CanCreateBranch(ctx, branchName); err != nil {
		return err
	}
	// Force can overwrite an existing branch, so it needs the permission to delete one. The check runs even if the
	// branch does not exist: an unauthorized user could simply rerun the command without the force flag.
	if force {
		if err := branch_control.CanDeleteBranch(ctx, branchName); err != nil {
			return err
		}
		return dsess.CheckWritePrivilege(ctx)
	}
	return nil
}

// createBranch creates |branchName| at |startPt|, overwriting an existing branch if |force| is set, and makes the current
// user an admin of it.
func createBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], branchName, startPt string, force bool, rsc *doltdb.ReplicationStatusController) error {
	startCommit, err := actions.ResolveNewBranchStartPt(ctx, dbData, branchName, startPt, force)
	if err != nil {
		return err
	}
	return createBranchAtCommit(ctx, dbName, dbData.Ddb, branchName, startCommit, force, rsc)
}

// createBranchAtCommit creates |branchName| at |commit|, overwriting an existing branch if |force| is set, and makes the
// current user an admin of it.
func createBranchAtCommit(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, branchName string, commit *doltdb.Commit, force bool, rsc *doltdb.ReplicationStatusController) error {
	opts := dsess.CreateBranchOptions{Force: force, GrantAdmin: true}
	err := dsess.DSessFromSess(ctx.Session).BranchOps().CreateBranch(ctx, dbName, ddb, branchName, commit, opts, rsc)
	if err != nil {
		return actions.NewBranchError(err, branchName)
	}
	return nil
}

// createOrphanBranch points |branchName| at a new parentless commit holding the root of |startPt|. The commit message
// names the start point so the commit cannot hash identically to the repository's initial commit.
func createOrphanBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], branchName, startPt string, force bool, rsc *doltdb.ReplicationStatusController) error {
	startCommit, err := actions.ResolveNewBranchStartPt(ctx, dbData, branchName, startPt, force)
	if err != nil {
		return err
	}
	startHash, err := startCommit.HashOf()
	if err != nil {
		return err
	}
	root, err := startCommit.GetRootValue(ctx)
	if err != nil {
		return err
	}
	props, _, err := dsess.NewCommitStagedProps(ctx, fmt.Sprintf("Initialize orphan branch %s from %s", branchName, startHash.String()))
	if err != nil {
		return err
	}
	meta, err := datas.NewCommitMetaWithAuthorCommitter(props.Author, props.Committer, props.Message)
	if err != nil {
		return err
	}
	orphan, err := dbData.Ddb.CommitDanglingRoot(ctx, root, meta)
	if err != nil {
		return err
	}
	return createBranchAtCommit(ctx, dbName, dbData.Ddb, branchName, orphan, force, rsc)
}

// copyBranch takes arguments from |apr| to create a branch from another branch. If |giveAdminPrivs| is true, then the
// new branch will receive branch control admin privileges.
func copyBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], apr *argparser.ArgParseResults, rsc *doltdb.ReplicationStatusController, giveAdminPrivs bool) error {
	if apr.NArg() != 2 {
		return InvalidArgErr
	}

	srcBr := apr.Args[0]
	if len(srcBr) == 0 {
		return EmptyBranchNameErr
	}

	destBr := apr.Args[1]
	if len(destBr) == 0 {
		return EmptyBranchNameErr
	}

	force := apr.Contains(cli.ForceFlag)
	return copyABranch(ctx, dbName, dbData, srcBr, destBr, force, giveAdminPrivs, rsc)
}

// copyABranch copies |srcBr| to |destBr|, forcing the copy if |force| is set, and giving branch control admin privileges
// if |giveAdminPrivs| is set.
func copyABranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], srcBr string, destBr string, force bool, giveAdminPrivs bool, rsc *doltdb.ReplicationStatusController) error {
	if err := checkCanCreateBranch(ctx, destBr, force); err != nil {
		return err
	}
	err := dsess.DSessFromSess(ctx.Session).BranchOps().CopyBranch(ctx, dbName, dbData.Ddb, srcBr, destBr, force, giveAdminPrivs, rsc)
	if err != nil {
		if err == doltdb.ErrBranchNotFound {
			return fmt.Errorf("fatal: A branch named '%s' not found", srcBr)
		} else if existsErr := actions.BranchExistsError(err); existsErr != nil {
			return existsErr
		} else if err == doltdb.ErrInvBranchName {
			return fmt.Errorf("fatal: '%s' is not a valid branch name.", destBr)
		} else {
			return fmt.Errorf("fatal: Unexpected error copying branch from '%s' to '%s'", srcBr, destBr)
		}
	}
	return nil
}

// validateTracking takes in a full remote path, like `origin/main`, or a branch like 'main' and verifies that it's a valid upstream.
// It errors out if it can't find the remote, or if it can't find the given branch. It returns the remote name and upstream branch.
func validateTracking(ctx *sql.Context, dbData env.DbData[*sql.Context], maybeUpstream string, selectedBranch string) (string, string, error) {

	//First we check if it's a remote
	headRef, err := dbData.Rsr.CWBHeadRef(ctx)
	if err != nil {
		return "", "", err
	}
	cs, err := doltdb.NewCommitSpec(maybeUpstream)
	if err != nil {
		return "", "", err
	}
	_, err = dbData.Ddb.Resolve(ctx, cs, headRef)

	if err == nil { // Valid remote
		remoteName, remoteBranch := actions.ParseRemoteBranchName(maybeUpstream)
		if remoteName != "" && remoteBranch != "" {
			return remoteName, remoteBranch, nil
		}
	}

	// It's not a remote, so now we check if it's a valid branch
	ok, err := actions.IsBranch(ctx, dbData.Ddb, maybeUpstream)
	if err != nil {
		return "", "", err
	}
	if !ok {
		return "", "", fmt.Errorf("branch not found: '%s'", maybeUpstream)
	}

	if maybeUpstream == selectedBranch {
		return "", "", fmt.Errorf("	not setting '%s' as its own upstream", selectedBranch)
	}

	// In this case we use the local branch for upstream, so the remote name is empty
	return "", maybeUpstream, nil
}
