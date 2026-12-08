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
	"sort"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
	"github.com/dolthub/dolt/go/libraries/utils/gpg"
	"github.com/dolthub/dolt/go/store/datas"
)

// doltCommit is the stored procedure version for the CLI command `dolt commit`.
func doltCommit(ctx *sql.Context, args ...string) (sql.RowIter, error) {
	multi, err := dsess.GetBooleanSystemVar(ctx, dsess.DoltMultiBranchCommit)
	if err != nil {
		return nil, err
	}

	if multi {
		apr, err := cli.CreateCommitArgParser(true).Parse(args)
		if err != nil {
			return nil, err
		}

		if apr.Contains(cli.BranchParam) {
			commitHash, skipped, err := doDoltCommitWithMulti(ctx, args, true)
			if err != nil {
				return nil, err
			}
			if skipped {
				return nil, nil
			}
			return rowToIter(commitHash), nil
		}

		rows, err := doDoltCommitAll(ctx, true, args...)
		if err != nil {
			return nil, err
		}
		// Keep dolt_commit's hash-only result schema, with one row per branch.
		for i, row := range rows {
			rows[i] = sql.Row{row[1]}
		}
		return sql.RowsToRowIter(rows...), nil
	}

	commitHash, skipped, err := doDoltCommit(ctx, args)
	if err != nil {
		return nil, err
	}
	if skipped {
		return nil, nil
	}
	return rowToIter(commitHash), nil
}

// doltCommitAll commits each dirty branch in the selected database and returns
// (branch, hash) rows in branch-name order. All heads and working sets are published together.
func doltCommitAll(ctx *sql.Context, args ...string) (sql.RowIter, error) {
	rows, err := doDoltCommitAll(ctx, false, args...)
	if err != nil {
		return nil, err
	}
	return sql.RowsToRowIter(rows...), nil
}

func doDoltCommitAll(ctx *sql.Context, allowWorkingSetOnly bool, args ...string) ([]sql.Row, error) {
	apr, err := cli.CreateCommitArgParser(true).Parse(args)
	if err != nil {
		return nil, err
	}
	if err := cli.VerifyCommitArgs(apr); err != nil {
		return nil, err
	}
	if apr.Contains(cli.BranchParam) {
		return nil, fmt.Errorf("--branch is not supported by dolt_commit_all")
	}

	dSess := dsess.DSessFromSess(ctx.Session)
	currentDB := ctx.GetCurrentDatabase()
	if currentDB == "" {
		return nil, fmt.Errorf("cannot dolt_commit_all with no database selected")
	}

	baseDB, currentBranch := doltdb.SplitRevisionDbName(currentDB)
	var dbNames []string
	for _, dirty := range dSess.DirtyBranches() {
		if !strings.EqualFold(dirty.DbName, baseDB) {
			return nil, dsess.ErrMultipleDatabases
		}
		dbNames = append(dbNames, doltdb.RevisionDbName(dirty.DbName, dirty.Branch))
	}

	if currentBranch == "" {
		var ok bool
		currentBranch, ok, err = dSess.CurrentHead(ctx, baseDB)
		if err != nil {
			return nil, err
		}
		if !ok && len(dbNames) == 0 {
			return nil, doltdb.ErrOperationNotSupportedInDetachedHead
		}
	}

	currentTarget := ""
	currentInDirty := false
	if currentBranch != "" {
		currentTarget = doltdb.RevisionDbName(baseDB, currentBranch)
		for _, name := range dbNames {
			if strings.EqualFold(name, currentTarget) {
				currentInDirty = true
				break
			}
		}
	}

	hadDirty := len(dbNames) > 0
	if !hadDirty {
		dbNames = append(dbNames, currentTarget)
	}

	var currentPending *doltdb.PendingCommit
	if allowWorkingSetOnly && hadDirty && !currentInDirty && currentTarget != "" {
		// In multi-branch dolt_commit mode, the currently selected branch may have pre-existing
		// staged/working changes (or --allow-empty / --amend) even when not dirtied in this SQL
		// transaction. Include it when it has a commit to make while keeping dirty working sets
		// in the same atomic commit.
		currentPending, err = prepareCommit(ctx, currentTarget, apr)
		if err != nil {
			return nil, err
		}
		if currentPending != nil {
			if err := branch_control.CheckAccessForBranch(ctx, baseDB, currentBranch, branch_control.Permissions_Merge); err != nil {
				return nil, err
			}
			dbNames = append(dbNames, currentTarget)
		}
	}

	sort.Strings(dbNames)
	pending := make([]*doltdb.PendingCommit, len(dbNames))
	hasCommit := false
	for i, dbName := range dbNames {
		if currentPending != nil && strings.EqualFold(dbName, currentTarget) {
			pending[i] = currentPending
			hasCommit = true
			continue
		}

		baseName, branch := doltdb.SplitRevisionDbName(dbName)
		if err := branch_control.CheckAccessForBranch(ctx, baseName, branch, branch_control.Permissions_Merge); err != nil {
			return nil, err
		}

		pending[i], err = prepareCommit(ctx, dbName, apr)
		if err != nil {
			return nil, err
		}

		if pending[i] != nil {
			hasCommit = true
		} else if !allowWorkingSetOnly && !apr.Contains(cli.SkipEmptyFlag) {
			return nil, fmt.Errorf("nothing to commit on %s", dbName)
		}
	}

	if allowWorkingSetOnly && !hasCommit && !apr.Contains(cli.SkipEmptyFlag) {
		return nil, fmt.Errorf("nothing to commit on %s", dbNames[0])
	}

	commits, err := dSess.DoltCommitMulti(ctx, dSess.GetTransaction(), dbNames, pending)
	if err != nil {
		return nil, err
	}

	var rows []sql.Row
	for i, commit := range commits {
		if commit == nil {
			continue
		}
		h, err := commit.HashOf()
		if err != nil {
			return nil, err
		}
		_, branch := doltdb.SplitRevisionDbName(dbNames[i])
		rows = append(rows, sql.Row{branch, h.String()})
	}

	return rows, nil
}

// doltCommitHashOut is the stored procedure version for the CLI function `commit`. The first parameter is the variable
// to set the hash of.
func doltCommitHashOut(ctx *sql.Context, outHash *string, args ...string) (sql.RowIter, error) {
	commitHash, skipped, err := doDoltCommit(ctx, args)
	if err != nil {
		return nil, err
	}
	if skipped {
		return nil, nil
	}

	*outHash = commitHash
	return rowToIter(commitHash), nil
}

// doDoltCommit creates a dolt commit using the specified command line |args| provided. The response is the commit hash
// of the new commit (or the empty string if the commit was skipped), a boolean that indicates if creating the commit
// was skipped (e.g. due to --skip-empty), and an error describing any error encountered.
func doDoltCommit(ctx *sql.Context, args []string) (string, bool, error) {
	return doDoltCommitWithMulti(ctx, args, false)
}

func doDoltCommitWithMulti(ctx *sql.Context, args []string, multi bool) (string, bool, error) {
	if err := branch_control.CheckAccess(ctx, branch_control.Permissions_Merge); err != nil {
		return "", false, err
	}

	// Get the information for the sql context.
	dbName := ctx.GetCurrentDatabase()

	apr, err := cli.CreateCommitArgParser(true).Parse(args)
	if err != nil {
		return "", false, err
	}

	targetBranch, branchSpecified := apr.GetValue(cli.BranchParam)
	if branchSpecified {
		// Use revision-qualified database name for the target branch. This will enable you to commit
		// to branches other than the current branch.
		baseDB, _ := doltdb.SplitRevisionDbName(dbName)
		if baseDB != "" {
			dbName = doltdb.RevisionDbName(baseDB, targetBranch)
		}
	}

	if err := cli.VerifyCommitArgs(apr); err != nil {
		return "", false, err
	}

	dSess := dsess.DSessFromSess(ctx.Session)
	otherDirty, err := checkCommitDirtyBranches(ctx, dSess, dbName, multi)
	if err != nil {
		return "", false, err
	}

	pendingCommit, err := prepareCommit(ctx, dbName, apr)
	if err != nil {
		return "", false, err
	}

	// we've checked for the presence of --allow-empty and --skip-empty previously, and verified they don't coexist.
	if pendingCommit == nil && !apr.Contains(cli.AllowEmptyFlag) {
		// Nothing to commit. Finalize the transaction if there is one. There could be ignored tables, and we want
		// to avoid leaving transactions open since dolt_commit is expected to COMMIT.
		err = dSess.CommitTransaction(ctx, dSess.GetTransaction())
		if err != nil {
			return "", false, err
		}

		if apr.Contains(cli.SkipEmptyFlag) {
			return "", true, nil
		}
		return "", false, errors.New("nothing to commit")
	}

	var newCommit *doltdb.Commit
	if len(otherDirty) > 0 {
		dbNames := make([]string, 0, 1+len(otherDirty))
		pending := make([]*doltdb.PendingCommit, 0, 1+len(otherDirty))
		dbNames = append(dbNames, dbName)
		pending = append(pending, pendingCommit)
		for _, dirty := range otherDirty {
			dbNames = append(dbNames, doltdb.RevisionDbName(dirty.DbName, dirty.Branch))
			pending = append(pending, nil)
		}

		commits, err := dSess.DoltCommitMulti(ctx, dSess.GetTransaction(), dbNames, pending)
		if err != nil {
			return "", false, err
		}
		newCommit = commits[0]
	} else {
		newCommit, err = dSess.DoltCommit(ctx, dbName, dSess.GetTransaction(), pendingCommit)
		if err != nil {
			return "", false, err
		}
	}

	h, err := newCommit.HashOf()
	if err != nil {
		return "", false, err
	}

	return h.String(), false, nil
}

// checkCommitDirtyBranches verifies that the session's dirty branches are allowed for a single-target
// dolt_commit on |dbName|. When |multi| is false, no branch other than the target may be dirty, or
// dsess.ErrDirtyWorkingSets is returned. When |multi| is true, other dirty branches in the same database
// are returned so their working sets can be persisted alongside the target's commit, while dirty branches
// in another database return dsess.ErrMultipleDatabases.
func checkCommitDirtyBranches(ctx *sql.Context, dSess *dsess.DoltSession, dbName string, multi bool) ([]dsess.DirtyBranch, error) {
	dirty := dSess.DirtyBranches()
	if len(dirty) == 0 {
		return nil, nil
	}

	targetBase, targetBranch := doltdb.SplitRevisionDbName(dbName)
	if targetBranch == "" {
		var ok bool
		var err error
		targetBranch, ok, err = dSess.CurrentHead(ctx, targetBase)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
	}

	var otherDirty []dsess.DirtyBranch
	for _, d := range dirty {
		if strings.EqualFold(d.DbName, targetBase) && strings.EqualFold(d.Branch, targetBranch) {
			continue
		}

		if !multi {
			return nil, dsess.ErrDirtyWorkingSets
		}

		if !strings.EqualFold(d.DbName, targetBase) {
			return nil, dsess.ErrMultipleDatabases
		}

		otherDirty = append(otherDirty, d)
	}

	return otherDirty, nil
}

// prepareCommit constructs and validates a commit without publishing any branch updates.
func prepareCommit(ctx *sql.Context, dbName string, apr *argparser.ArgParseResults) (*doltdb.PendingCommit, error) {
	var err error
	dSess := dsess.DSessFromSess(ctx.Session)
	roots, ok := dSess.GetRoots(ctx, dbName)
	if !ok {
		return nil, fmt.Errorf("Could not load database %s", dbName)
	}

	if apr.Contains(cli.UpperCaseAllFlag) {
		roots, err = actions.StageAllTables(ctx, roots, true)
		if err != nil {
			return nil, err
		}
		roots, err = actions.StageDatabase(ctx, roots)
		if err != nil {
			return nil, err
		}
	} else if apr.Contains(cli.AllFlag) {
		roots, err = actions.StageModifiedAndDeletedTables(ctx, roots)
		if err != nil {
			return nil, err
		}
		roots, err = actions.StageDatabase(ctx, roots)
		if err != nil {
			return nil, err
		}
	}

	msg, msgOk := apr.GetValue(cli.MessageArg)
	amend := apr.Contains(cli.AmendFlag)
	if amend {
		ws, err := dSess.WorkingSet(ctx, dbName)
		if err != nil {
			return nil, err
		}
		if ws.MergeActive() {
			return nil, fmt.Errorf("you are in the middle of a %s -- cannot amend", ws.MergeState().OperationName())
		}
	}
	if !msgOk {
		if amend {
			commit, err := dSess.GetHeadCommit(ctx, dbName)
			if err != nil {
				return nil, err
			}
			commitMeta, err := commit.GetCommitMeta(ctx)
			if err != nil {
				return nil, err
			}
			msg = commitMeta.Description
		} else {
			return nil, fmt.Errorf("Must provide commit message.")
		}
	}

	commitStagedProps, committerSet, err := dsess.NewCommitStagedProps(ctx, msg)
	if err != nil {
		return nil, err
	}
	commitStagedProps.Amend = amend

	commitStagedProps.AllowEmpty = apr.Contains(cli.AllowEmptyFlag)
	commitStagedProps.SkipEmpty = apr.Contains(cli.SkipEmptyFlag)
	commitStagedProps.SkipVerification = apr.Contains(cli.SkipVerificationFlag)

	if authorStr, ok := apr.GetValue(cli.AuthorParam); ok {
		commitStagedProps.Author.Name, commitStagedProps.Author.Email, err = cli.ParseAuthor(authorStr)
		if err != nil {
			return nil, err
		}
		// Older ver. of Dolt treated author as a synonym for committer. Unless specified, do the same.
		if !committerSet {
			commitStagedProps.Committer.Name = commitStagedProps.Author.Name
			commitStagedProps.Committer.Email = commitStagedProps.Author.Email
		}
	}

	if commitTimeStr, ok := apr.GetValue(cli.DateParam); ok {
		t, err := dconfig.ParseDate(commitTimeStr)
		if err != nil {
			return nil, err
		}
		commitStagedProps.Author.Date = datas.CommitDateAt(t)
		commitStagedProps.Committer.Date = commitStagedProps.Committer.Date.Or(t)
	}

	if apr.Contains(cli.ForceFlag) {
		commitStagedProps.Force = true
	}

	shouldSign, err := dsess.GetBooleanSystemVar(ctx, "gpgsign")
	if err != nil {
		return nil, fmt.Errorf("failed to get gpgsign: %w", err)
	}

	pendingCommit, err := dSess.NewPendingCommit(ctx, dbName, roots, commitStagedProps)
	if err != nil {
		return nil, err
	}

	if pendingCommit == nil {
		return nil, nil
	}

	if apr.Contains(cli.SignFlag) || shouldSign {
		keyId := apr.GetValueOrDefault(cli.SignFlag, "")

		if keyId == "" {
			v, err := ctx.GetSessionVariable(ctx, "signingkey")
			if err != nil && !sql.ErrUnknownSystemVariable.Is(err) {
				return nil, fmt.Errorf("failed to get signingkey: %w", err)
			} else if err == nil {
				keyId = v.(string)
			}
		}

		headHash, err := roots.Head.HashOf()
		if err != nil {
			return nil, err
		}
		stagedHash, err := roots.Staged.HashOf()
		if err != nil {
			return nil, err
		}

		pendingCommit.CommitOptions.Signer = &gpg.Signer{KeyId: keyId}
		pendingCommit.CommitOptions.DBName = dbName
		pendingCommit.CommitOptions.HeadHash = headHash
		pendingCommit.CommitOptions.StagedHash = stagedHash
	}
	return pendingCommit, nil
}

func getDoltArgs(ctx *sql.Context, row sql.Row, children []sql.Expression) ([]string, error) {
	args := make([]string, len(children))
	for i := range children {
		childVal, err := children[i].Eval(ctx, row)

		if err != nil {
			return nil, err
		}

		text, _, err := types.Text.Convert(ctx, childVal)

		if err != nil {
			return nil, err
		}

		args[i] = text.(string)
	}

	return args, nil
}
