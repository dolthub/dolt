// Copyright 2026 Dolthub, Inc.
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

package dsess

import (
	"slices"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/keymutex"
)

// BranchOps creates, copies, renames and deletes the branches of a provider's databases, and keeps the admin entries
// of dolt_branch_control in step with those branches. SQL code creates and deletes branches through BranchOps rather
// than through env/actions or doltdb.
//
// The creator of a branch becomes its admin through an entry scoped to exactly its database and name. Only creating a
// name that no branch has makes the creator an admin; overwriting a branch does not, and renaming a branch carries its
// admins over to the new name without adding the renamer. An admin entry must not outlive the branch, or it would make
// its user an admin of any later branch with the same name. So such entries are removed before a branch is created
// under a name that no branch has, and after the last branch with a name is deleted. Names are compared ignoring case,
// as branch control does.
//
// Operations on the same database and branch name are serialized, so that their entry updates happen in the same
// order as their branch updates.
type BranchOps struct {
	locks keymutex.Keymutex
}

func NewBranchOps() *BranchOps {
	return &BranchOps{locks: keymutex.NewMapped()}
}

// CreateBranchOptions are the options of BranchOps.CreateBranch.
type CreateBranchOptions struct {
	// Force overwrites a branch that has the same name. Without it, that is a *doltdb.ExistingRefError.
	Force bool
	// AllowCaseConflict allows creating the branch when another branch has the same name with different case, as
	// replication does.
	AllowCaseConflict bool
	// GrantAdmin makes the current user an admin of the branch if no branch had its name.
	GrantAdmin bool
}

// CreateBranch creates the branch |branch| of the database |dbName| at |commit|. Errors from doltdb are returned as
// they are.
func (b *BranchOps) CreateBranch(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, branch string, commit *doltdb.Commit, opts CreateBranchOptions, rsc *doltdb.ReplicationStatusController) error {
	dbName = baseDbName(dbName)
	unlock, err := b.lock(ctx, dbName, branch)
	if err != nil {
		return err
	}
	defer unlock()

	branchRef := ref.NewBranchRef(branch)
	if !opts.Force {
		// Callers check this too, but only the check under the lock is reliable.
		exists, err := ddb.HasRef(ctx, branchRef)
		if err != nil {
			return err
		}
		if exists {
			return &doltdb.ExistingRefError{Ref: branchRef}
		}
	}
	existed, err := removeAdminsOfUnusedName(ctx, dbName, ddb, branch)
	if err != nil {
		return err
	}
	if opts.AllowCaseConflict {
		err = ddb.NewBranchAtCommitAllowCaseConflict(ctx, branchRef, commit, rsc)
	} else {
		err = ddb.NewBranchAtCommit(ctx, branchRef, commit, rsc)
	}
	if err != nil {
		return err
	}
	if opts.GrantAdmin && !existed {
		return branch_control.AddBranchAdmin(ctx, dbName, branch)
	}
	return nil
}

// CopyBranch creates the branch |dest| of the database |dbName| at the head of the branch |src|, overwriting an
// existing |dest| if |force| is set. If |grantAdmin| is set and no branch had the name |dest|, the current user becomes
// an admin of it. See actions.CopyBranchOnDB for the errors it returns.
func (b *BranchOps) CopyBranch(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, src, dest string, force, grantAdmin bool, rsc *doltdb.ReplicationStatusController) error {
	dbName = baseDbName(dbName)
	unlock, err := b.lock(ctx, dbName, dest)
	if err != nil {
		return err
	}
	defer unlock()

	existed, err := removeAdminsOfUnusedName(ctx, dbName, ddb, dest)
	if err != nil {
		return err
	}
	if err := actions.CopyBranchOnDB(ctx, ddb, src, dest, force, rsc); err != nil {
		return err
	}
	if grantAdmin && !existed {
		return branch_control.AddBranchAdmin(ctx, dbName, dest)
	}
	return nil
}

// RenameBranch renames the branch |oldBranch| of the database |dbName| to |newBranch|. The admins of |oldBranch| become
// admins of |newBranch|, in addition to those of a branch it overwrites. See actions.RenameBranch.
func (b *BranchOps) RenameBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], oldBranch, newBranch string, force bool, rsc *doltdb.ReplicationStatusController) error {
	dbName = baseDbName(dbName)
	unlock, err := b.lock(ctx, dbName, oldBranch, newBranch)
	if err != nil {
		return err
	}
	defer unlock()

	if _, err := removeAdminsOfUnusedName(ctx, dbName, dbData.Ddb, newBranch); err != nil {
		return err
	}
	if err := actions.RenameBranch(ctx, dbData, oldBranch, newBranch, force, rsc); err != nil {
		return err
	}
	// Names that differ only in case already share their entries.
	if !strings.EqualFold(oldBranch, newBranch) {
		if err := branch_control.CopyBranchAdmins(ctx, dbName, oldBranch, newBranch); err != nil {
			return err
		}
	}
	removeAdminsOfDeletedBranch(ctx, dbName, dbData.Ddb, oldBranch)
	return nil
}

// DeleteBranch deletes the branch |branch| of the database |dbName|. See actions.DeleteBranch.
func (b *BranchOps) DeleteBranch(ctx *sql.Context, dbName string, dbData env.DbData[*sql.Context], branch string, opts actions.DeleteOptions, rsc *doltdb.ReplicationStatusController) error {
	if opts.Remote {
		// Remote tracking branches have no access entries.
		return actions.DeleteBranch(ctx, dbData, branch, opts, rsc)
	}
	dbName = baseDbName(dbName)
	unlock, err := b.lock(ctx, dbName, branch)
	if err != nil {
		return err
	}
	defer unlock()

	if err := actions.DeleteBranch(ctx, dbData, branch, opts, rsc); err != nil {
		return err
	}
	removeAdminsOfDeletedBranch(ctx, dbName, dbData.Ddb, branch)
	return nil
}

// DeleteReplicatedBranch deletes the branch |branch| of the read replica |dbName|, which its remote no longer has.
// Only the branch ref is deleted, without the checks of DeleteBranch.
func (b *BranchOps) DeleteReplicatedBranch(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, branch string) error {
	dbName = baseDbName(dbName)
	unlock, err := b.lock(ctx, dbName, branch)
	if err != nil {
		return err
	}
	defer unlock()

	if err := ddb.DeleteBranch(ctx, ref.NewBranchRef(branch), nil); err != nil {
		return err
	}
	removeAdminsOfDeletedBranch(ctx, dbName, ddb, branch)
	return nil
}

// lock locks the names |branches| of the database |dbName|, and returns the function that unlocks them.
func (b *BranchOps) lock(ctx *sql.Context, dbName string, branches ...string) (func(), error) {
	// Database names cannot contain '/', so the key is unambiguous.
	keys := make([]string, len(branches))
	for i, branch := range branches {
		keys[i] = strings.ToLower(dbName) + "/" + strings.ToLower(branch)
	}
	// Locking in sorted order keeps operations that lock several names from deadlocking.
	slices.Sort(keys)
	keys = slices.Compact(keys)
	unlock := func(locked []string) {
		for _, key := range slices.Backward(locked) {
			b.locks.Unlock(key)
		}
	}
	for i, key := range keys {
		if err := b.locks.Lock(ctx, key); err != nil {
			unlock(keys[:i])
			return nil, err
		}
	}
	return func() { unlock(keys) }, nil
}

// removeAdminsOfUnusedName removes the admin entries for |branch| in |dbName| if no branch has that name, before a
// branch with the name is created. Those entries were left by a deleted branch with the name. Returns whether a branch
// has the name.
func removeAdminsOfUnusedName(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, branch string) (bool, error) {
	_, exists, err := ddb.HasBranch(ctx, branch)
	if err != nil || exists {
		return exists, err
	}
	return false, branch_control.RemoveBranchAdmins(ctx, dbName, branch)
}

// removeAdminsOfDeletedBranch removes the admin entries for |branch| in |dbName| after the branch was deleted, unless
// a branch with the same name ignoring case remains. This is best effort, as the branch is already gone, and the next
// branch with the name removes the entries anyway.
func removeAdminsOfDeletedBranch(ctx *sql.Context, dbName string, ddb *doltdb.DoltDB, branch string) {
	if _, err := removeAdminsOfUnusedName(ctx, dbName, ddb, branch); err != nil {
		ctx.GetLogger().Warnf("failed to remove the branch control entries of deleted branch %s: %v", branch, err)
	}
}

func baseDbName(dbName string) string {
	base, _ := doltdb.SplitRevisionDbName(dbName)
	return base
}
