// Copyright 2023 Dolthub, Inc.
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
	"context"
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
)

// CheckAccessForDb checks whether the current user has the given permissions for the given database.
// This has to live here, rather than in the branch_control package, to prevent a dependency cycle with that package.
// We could also avoid this by defining branchController as an interface used by dsess.
func CheckAccessForDb(ctx context.Context, db SqlDatabase, flags branch_control.Permissions) error {
	branchAwareSession := branch_control.GetBranchAwareSession(ctx)
	// A nil session means we're not in the SQL context, so we allow all operations
	if branchAwareSession == nil {
		return nil
	}

	controller := branchAwareSession.GetController()
	// Any context that has a non-nil session should always have a non-nil controller, so this is an error
	if controller == nil {
		return branch_control.ErrMissingController.New()
	}

	if db.RevisionType() != RevisionTypeBranch {
		// not a branch db, no check necessary
		return nil
	}

	dbName, branch := db.AliasedName(), db.Revision()
	rebasedBranch, err := branch_control.RebasedBranch(branchAwareSession, dbName, branch)
	if err != nil {
		return err
	}

	controller.Access.RWMutex.RLock()
	defer controller.Access.RWMutex.RUnlock()

	user := branchAwareSession.GetUser()
	host := branchAwareSession.GetHost()

	for _, b := range []string{branch, rebasedBranch} {
		if b == "" {
			continue
		}
		// Get the permissions for the branch, user, and host combination
		_, perms := controller.Access.MatchNames(dbName, b, user, host)
		// If either the flags match or the user is an admin for this branch, then we allow access
		if (perms&flags != flags) && (perms&branch_control.Permissions_Admin != branch_control.Permissions_Admin) {
			return branch_control.ErrIncorrectPermissions.New(user, host, b)
		}
	}
	return nil
}

// WritePrivilegeChecker reports whether the current user holds a SQL privilege that permits writing to |database|.
// Integrators supply one per session; it should return true when their privilege system is disabled.
type WritePrivilegeChecker interface {
	HasWritePrivilege(ctx *sql.Context, database string) bool
}

// CheckWriteAccess returns nil when the caller may write to the current branch's working set: it needs
// Permissions_Write on the branch and, per CheckWritePrivilege, a SQL write privilege on the current database.
func CheckWriteAccess(ctx *sql.Context) error {
	if err := branch_control.CheckAccess(ctx, branch_control.Permissions_Write); err != nil {
		return err
	}
	return CheckWritePrivilege(ctx)
}

// CheckWritePrivilege returns nil when the session's WritePrivilegeChecker allows the current user to write to the
// current base database. See checkWritePrivilegeForDb.
func CheckWritePrivilege(ctx *sql.Context) error {
	dbName, _ := doltdb.SplitRevisionDbName(ctx.GetCurrentDatabase())
	return checkWritePrivilegeForDb(ctx, dbName)
}

// checkWritePrivilegeForDb returns nil when the session's WritePrivilegeChecker allows the current user to write to
// the base database |dbName|. It passes when the session is not a DoltSession, has no checker, or the
// dolt_procedures_require_write_privilege system variable is off.
func checkWritePrivilegeForDb(ctx *sql.Context, dbName string) error {
	sess, ok := ctx.Session.(*DoltSession)
	if !ok || sess.writePrivilegeChecker == nil {
		return nil
	}
	if _, val, ok := ctx.SystemVariables().GetGlobal(DoltProceduresRequireWritePrivilege); ok {
		if enabled, ok := val.(int8); ok && enabled == 0 {
			return nil
		}
	}
	if sess.writePrivilegeChecker.HasWritePrivilege(ctx, dbName) {
		return nil
	}
	client := ctx.Session.Client()
	return sql.ErrPrivilegeCheckFailed.New(fmt.Sprintf("'%s'@'%s'", client.User, client.Address))
}

// CheckMergeAccess is CheckMergeAccessForBranch for the current branch.
func CheckMergeAccess(ctx *sql.Context) error {
	if err := branch_control.CheckAccess(ctx, branch_control.Permissions_Merge); err != nil {
		return err
	}
	if branch_control.CheckAccess(ctx, branch_control.Permissions_Write) != nil {
		return nil
	}
	return CheckWritePrivilege(ctx)
}

// CheckMergeAccessForBranch returns nil when the caller may merge into or commit on |branch| of |database|. It needs
// Permissions_Merge on the branch. A caller whose permissions include Permissions_Write also needs a SQL write
// privilege, as for CheckWriteAccess; only a caller limited to Permissions_Merge is exempt, which is what lets
// merge-only accounts land changes without DML grants.
func CheckMergeAccessForBranch(ctx *sql.Context, database, branch string) error {
	if err := branch_control.CheckAccessForBranch(ctx, database, branch, branch_control.Permissions_Merge); err != nil {
		return err
	}
	if branch_control.CheckAccessForBranch(ctx, database, branch, branch_control.Permissions_Write) != nil {
		return nil
	}
	dbName, _ := doltdb.SplitRevisionDbName(database)
	return checkWritePrivilegeForDb(ctx, dbName)
}

// CheckAccessOrMergeActive returns nil when the caller has Permissions_Write on the current branch and passes
// CheckWritePrivilege, or when the caller is limited to Permissions_Merge (see CheckMergeAccessForBranch) AND the
// working set has an active merge AND the working root contains data conflicts.
//
// Used by procedures (e.g., DOLT_CONFLICTS_RESOLVE) that should be reachable by merge-only callers only when there is
// actually a merge with data conflicts to resolve.
func CheckAccessOrMergeActive(ctx *sql.Context) error {
	writeErr := branch_control.CheckAccess(ctx, branch_control.Permissions_Write)
	if writeErr == nil {
		return CheckWritePrivilege(ctx)
	}
	if err := branch_control.CheckAccess(ctx, branch_control.Permissions_Merge); err != nil {
		return writeErr
	}
	dbName := ctx.GetCurrentDatabase()
	ws, err := DSessFromSess(ctx.Session).WorkingSet(ctx, dbName)
	if err != nil {
		return err
	}
	if !ws.MergeActive() {
		return writeErr
	}
	hasConflicts, err := doltdb.HasConflicts(ctx, ws.WorkingRoot())
	if err != nil {
		return err
	}
	if !hasConflicts {
		return writeErr
	}
	return nil
}
