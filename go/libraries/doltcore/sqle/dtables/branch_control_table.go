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

package dtables

import (
	"fmt"
	"math"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
)

const (
	AccessTableName = "dolt_branch_control"
)

// PermissionsStrings is a slice of strings representing the available branch_control.branch_control.Permissions. The order of the
// strings should exactly match the order of the branch_control.Permissions according to their flag value.
var PermissionsStrings = []string{"admin", "write", "merge", "read"}

// accessSchema is the schema for the "dolt_branch_control" table.
var accessSchema = sql.Schema{
	&sql.Column{
		Name:       "database",
		Type:       types.MustCreateString(sqltypes.VarChar, 16383, sql.Collation_utf8mb4_0900_ai_ci),
		Source:     AccessTableName,
		PrimaryKey: true,
	},
	&sql.Column{
		Name:       "branch",
		Type:       types.MustCreateString(sqltypes.VarChar, 16383, sql.Collation_utf8mb4_0900_ai_ci),
		Source:     AccessTableName,
		PrimaryKey: true,
	},
	&sql.Column{
		Name:       "user",
		Type:       types.MustCreateString(sqltypes.VarChar, 16383, sql.Collation_utf8mb4_0900_bin),
		Source:     AccessTableName,
		PrimaryKey: true,
	},
	&sql.Column{
		Name:       "host",
		Type:       types.MustCreateString(sqltypes.VarChar, 16383, sql.Collation_utf8mb4_0900_ai_ci),
		Source:     AccessTableName,
		PrimaryKey: true,
	},
	&sql.Column{
		Name:       "permissions",
		Type:       types.MustCreateSetType(PermissionsStrings, sql.Collation_utf8mb4_0900_ai_ci),
		Source:     AccessTableName,
		PrimaryKey: false,
	},
}

// BranchControlTable provides a layer over the branch_control.Access structure, exposing it as a system table.
type BranchControlTable struct {
	*branch_control.Access
	edits *statementEdits
}

var _ sql.Table = BranchControlTable{}
var _ sql.InsertableTable = BranchControlTable{}
var _ sql.ReplaceableTable = BranchControlTable{}
var _ sql.UpdatableTable = BranchControlTable{}
var _ sql.DeletableTable = BranchControlTable{}
var _ sql.RowInserter = BranchControlTable{}
var _ sql.RowReplacer = BranchControlTable{}
var _ sql.RowUpdater = BranchControlTable{}
var _ sql.RowDeleter = BranchControlTable{}

// NewBranchControlTable returns a new BranchControlTable.
func NewBranchControlTable(access *branch_control.Access) BranchControlTable {
	return BranchControlTable{Access: access, edits: &statementEdits{}}
}

// Name implements the interface sql.Table.
func (tbl BranchControlTable) Name() string {
	return AccessTableName
}

// String implements the interface sql.Table.
func (tbl BranchControlTable) String() string {
	return AccessTableName
}

// Schema implements the interface sql.Table.
func (tbl BranchControlTable) Schema(ctx *sql.Context) sql.Schema {
	return accessSchema
}

// Collation implements the interface sql.Table.
func (tbl BranchControlTable) Collation() sql.CollationID {
	return sql.Collation_Default
}

// Partitions implements the interface sql.Table.
func (tbl BranchControlTable) Partitions(context *sql.Context) (sql.PartitionIter, error) {
	return index.SinglePartitionIterFromNomsMap(nil), nil
}

// PartitionRows implements the interface sql.Table.
func (tbl BranchControlTable) PartitionRows(context *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	tbl.RWMutex.RLock()
	defer tbl.RWMutex.RUnlock()

	var rows []sql.Row
	rowIter := tbl.Iter()
	for value, ok := rowIter.Next(); ok; value, ok = rowIter.Next() {
		rows = append(rows, sql.Row{
			value.Database,
			value.Branch,
			value.User,
			value.Host,
			uint64(value.Permissions),
		})
	}
	return sql.RowsToRowIter(rows...), nil
}

// Inserter implements the interface sql.InsertableTable.
func (tbl BranchControlTable) Inserter(context *sql.Context) sql.RowInserter {
	return tbl
}

// Replacer implements the interface sql.ReplaceableTable.
func (tbl BranchControlTable) Replacer(ctx *sql.Context) sql.RowReplacer {
	return tbl
}

// Updater implements the interface sql.UpdatableTable.
func (tbl BranchControlTable) Updater(ctx *sql.Context) sql.RowUpdater {
	return tbl
}

// Deleter implements the interface sql.DeletableTable.
func (tbl BranchControlTable) Deleter(context *sql.Context) sql.RowDeleter {
	return tbl
}

// StatementBegin implements the interface sql.TableEditor.
func (tbl BranchControlTable) StatementBegin(ctx *sql.Context) {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()
	tbl.edits.clear()
}

// DiscardChanges implements the interface sql.TableEditor.
func (tbl BranchControlTable) DiscardChanges(ctx *sql.Context, errorEncountered error) error {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()
	tbl.edits.undo()
	return nil
}

// StatementComplete implements the interface sql.TableEditor.
func (tbl BranchControlTable) StatementComplete(ctx *sql.Context) error {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()
	tbl.edits.clear()
	return nil
}

// Insert implements the interface sql.RowInserter.
func (tbl BranchControlTable) Insert(ctx *sql.Context, row sql.Row) error {
	database := strings.ToLower(branch_control.FoldExpression(row[0].(string)))
	branch := strings.ToLower(branch_control.FoldExpression(row[1].(string)))
	return withReferents(ctx, database, branch, func(errMissing error) error {
		return tbl.insertRow(ctx, row, errMissing)
	})
}

func (tbl BranchControlTable) insertRow(ctx *sql.Context, row sql.Row, errMissing error) error {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()

	// Database, Branch, and Host are case-insensitive, while user is case-sensitive
	database := strings.ToLower(branch_control.FoldExpression(row[0].(string)))
	branch := strings.ToLower(branch_control.FoldExpression(row[1].(string)))
	user := branch_control.FoldExpression(row[2].(string))
	host := strings.ToLower(branch_control.FoldExpression(row[3].(string)))
	perms := branch_control.Permissions(row[4].(uint64))

	// Verify that the lengths of each expression fit within an uint16
	if len(database) > math.MaxUint16 || len(branch) > math.MaxUint16 || len(user) > math.MaxUint16 || len(host) > math.MaxUint16 {
		return branch_control.ErrExpressionsTooLong.New(database, branch, user, host)
	}

	// A nil session means we're not in the SQL context, so we allow the insertion in such a case
	if branchAwareSession := branch_control.GetBranchAwareSession(ctx); branchAwareSession != nil &&
		// Having the correct database privileges also allows the insertion
		!branch_control.HasDatabasePrivileges(branchAwareSession, database) {
		insertUser := branchAwareSession.GetUser()
		insertHost := branchAwareSession.GetHost()
		// As we've folded the branch expression, we can use it directly as though it were a normal branch name to
		// determine if the user attempting the insertion has permission to perform the insertion.
		_, modPerms := tbl.MatchExpressionsForUser(database, branch, insertUser, insertHost)
		if modPerms&branch_control.Permissions_Admin != branch_control.Permissions_Admin {
			permStr, _ := accessSchema[4].Type.(sql.SetType).BitsToString(uint64(perms))
			return branch_control.ErrInsertingAccessRow.New(insertUser, insertHost, database, branch, user, host, permStr)
		}
	}

	if errMissing != nil {
		return errMissing
	}

	// We check if we're inserting a subset (or exact match) of an already-existing row. We only consider this a subset
	// if the permissions are the exact same as the existing ones (restrictions and supersets are allowed). If they are,
	// we deny the insertion as the existing row will already match against ALL possible values for this row without any
	// permission differences. If we have an exact match, then we ignore permission restrictions altogether, as we can
	// only associate one set of permissions to a given set of expressions.
	if ok, modPerms := tbl.Match(database, branch, user, host); (ok && perms.Consolidate() == modPerms.Consolidate()) || (tbl.ExactMatch(database, branch, user, host) != nil) {
		permBits := uint64(perms)
		permStr, _ := accessSchema[4].Type.(sql.SetType).BitsToString(permBits)
		return sql.NewUniqueKeyErr(
			fmt.Sprintf(`[%q, %q, %q, %q, %q]`, database, branch, user, host, permStr),
			true,
			sql.Row{database, branch, user, host, permBits})
	}

	tbl.insert(database, branch, user, host, perms)
	return nil
}

// Update implements the interface sql.RowUpdater.
func (tbl BranchControlTable) Update(ctx *sql.Context, old sql.Row, new sql.Row) error {
	oldDatabase := strings.ToLower(branch_control.FoldExpression(old[0].(string)))
	oldBranch := strings.ToLower(branch_control.FoldExpression(old[1].(string)))
	newDatabase := strings.ToLower(branch_control.FoldExpression(new[0].(string)))
	newBranch := strings.ToLower(branch_control.FoldExpression(new[1].(string)))
	if oldDatabase == newDatabase && oldBranch == newBranch {
		return tbl.updateRow(ctx, old, new, nil)
	}
	return withReferents(ctx, newDatabase, newBranch, func(errMissing error) error {
		return tbl.updateRow(ctx, old, new, errMissing)
	})
}

func (tbl BranchControlTable) updateRow(ctx *sql.Context, old sql.Row, new sql.Row, errMissing error) error {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()

	// Database, Branch, and Host are case-insensitive, while User is case-sensitive
	oldDatabase := strings.ToLower(branch_control.FoldExpression(old[0].(string)))
	oldBranch := strings.ToLower(branch_control.FoldExpression(old[1].(string)))
	oldUser := branch_control.FoldExpression(old[2].(string))
	oldHost := strings.ToLower(branch_control.FoldExpression(old[3].(string)))
	newDatabase := strings.ToLower(branch_control.FoldExpression(new[0].(string)))
	newBranch := strings.ToLower(branch_control.FoldExpression(new[1].(string)))
	newUser := branch_control.FoldExpression(new[2].(string))
	newHost := strings.ToLower(branch_control.FoldExpression(new[3].(string)))
	newPerms := branch_control.Permissions(new[4].(uint64))

	// Verify that the lengths of each expression fit within an uint16
	if len(newDatabase) > math.MaxUint16 || len(newBranch) > math.MaxUint16 || len(newUser) > math.MaxUint16 || len(newHost) > math.MaxUint16 {
		return branch_control.ErrExpressionsTooLong.New(newDatabase, newBranch, newUser, newHost)
	}

	// There are two modes when updating a row. The first handles the case when we're updating a field that isn't the
	// permission, which functions identically to a deletion followed by an insertion. That insertion must follow the
	// same rules as standard insertion. The second case occurs when only the permission is being updated. In that case,
	// we check if the updated permission causes a strict subset, and we must ignore the existing row from that check
	// (since the old value isn't relevant when determining a subset match).
	if oldDatabase != newDatabase || oldBranch != newBranch || oldUser != newUser || oldHost != newHost {
		if ok, modPerms := tbl.Match(newDatabase, newBranch, newUser, newHost); (ok && newPerms.Consolidate() == modPerms.Consolidate()) || (tbl.ExactMatch(newDatabase, newBranch, newUser, newHost) != nil) {
			permBits := uint64(modPerms)
			permStr, _ := accessSchema[4].Type.(sql.SetType).BitsToString(permBits)
			return sql.NewUniqueKeyErr(
				fmt.Sprintf(`[%q, %q, %q, %q, %q]`, newDatabase, newBranch, newUser, newHost, permStr),
				true,
				sql.Row{newDatabase, newBranch, newUser, newHost, permBits})
		}
	} else {
		ignoreRowIndex := int64(-1)
		if mn := tbl.ExactMatch(newDatabase, newBranch, newUser, newHost); mn != nil {
			ignoreRowIndex = int64(mn.Data.RowIndex)
		}
		if ok, modPerms := tbl.MatchIgnoringRow(newDatabase, newBranch, newUser, newHost, ignoreRowIndex); ok && newPerms.Consolidate() == modPerms.Consolidate() {
			permBits := uint64(modPerms)
			permStr, _ := accessSchema[4].Type.(sql.SetType).BitsToString(permBits)
			return sql.NewUniqueKeyErr(
				fmt.Sprintf(`[%q, %q, %q, %q, %q]`, newDatabase, newBranch, newUser, newHost, permStr),
				true,
				sql.Row{newDatabase, newBranch, newUser, newHost, permBits})
		}
	}

	// A nil session means we're not in the SQL context, so we'd allow the update in such a case
	if branchAwareSession := branch_control.GetBranchAwareSession(ctx); branchAwareSession != nil {
		insertUser := branchAwareSession.GetUser()
		insertHost := branchAwareSession.GetHost()
		if !branch_control.HasDatabasePrivileges(branchAwareSession, oldDatabase) {
			// As we've folded the branch expression, we can use it directly as though it were a normal branch name to
			// determine if the user attempting the update has permission to perform the update on the old branch name.
			_, modPerms := tbl.MatchExpressionsForUser(oldDatabase, oldBranch, insertUser, insertHost)
			if modPerms&branch_control.Permissions_Admin != branch_control.Permissions_Admin {
				return branch_control.ErrUpdatingRow.New(insertUser, insertHost, oldDatabase, oldBranch, oldUser, oldHost)
			}
		}
		if !branch_control.HasDatabasePrivileges(branchAwareSession, newDatabase) {
			// Similar to the block above, we check if the user has permission to use the new branch name
			_, modPerms := tbl.MatchExpressionsForUser(newDatabase, newBranch, insertUser, insertHost)
			if modPerms&branch_control.Permissions_Admin != branch_control.Permissions_Admin {
				return branch_control.ErrUpdatingToRow.
					New(insertUser, insertHost, oldDatabase, oldBranch, oldUser, oldHost, newDatabase, newBranch)
			}
		}
	}

	if errMissing != nil {
		return errMissing
	}
	tbl.delete(oldDatabase, oldBranch, oldUser, oldHost)
	tbl.insert(newDatabase, newBranch, newUser, newHost, newPerms)
	return nil
}

// Delete implements the interface sql.RowDeleter.
func (tbl BranchControlTable) Delete(ctx *sql.Context, row sql.Row) error {
	tbl.RWMutex.Lock()
	defer tbl.RWMutex.Unlock()

	// Database, Branch, and Host are case-insensitive, while User is case-sensitive
	database := strings.ToLower(branch_control.FoldExpression(row[0].(string)))
	branch := strings.ToLower(branch_control.FoldExpression(row[1].(string)))
	user := branch_control.FoldExpression(row[2].(string))
	host := strings.ToLower(branch_control.FoldExpression(row[3].(string)))

	// A nil session means we're not in the SQL context, so we allow the deletion in such a case
	if branchAwareSession := branch_control.GetBranchAwareSession(ctx); branchAwareSession != nil &&
		// Having the correct database privileges also allows the deletion
		!branch_control.HasDatabasePrivileges(branchAwareSession, database) {
		insertUser := branchAwareSession.GetUser()
		insertHost := branchAwareSession.GetHost()
		// As we've folded the branch expression, we can use it directly as though it were a normal branch name to
		// determine if the user attempting the deletion has permission to perform the deletion.
		_, modPerms := tbl.MatchExpressionsForUser(database, branch, insertUser, insertHost)
		if modPerms&branch_control.Permissions_Admin != branch_control.Permissions_Admin {
			return branch_control.ErrDeletingRow.New(insertUser, insertHost, database, branch, user, host)
		}
	}

	tbl.delete(database, branch, user, host)
	return nil
}

// Close implements the interface sql.Closer.
func (tbl BranchControlTable) Close(context *sql.Context) error {
	return branch_control.SaveData(context)
}

// withReferents runs |f|, which adds a row with the folded expressions |database| and |branch|. A row whose database
// expression matches exactly one database refers to that database, and if its branch expression also matches exactly
// one branch, to that branch. Such rows must not outlive what they refer to, or they would apply to a later database or
// branch with its name. So |f| runs while what the row refers to can be neither created nor deleted, and |errMissing|
// is the error to return if it does not exist. Otherwise |errMissing| is nil.
func withReferents(ctx *sql.Context, database, branch string, f func(errMissing error) error) error {
	if !branch_control.IsExactExpression(database) {
		return f(nil)
	}
	sess, ok := ctx.Session.(*dsess.DoltSession)
	if !ok {
		// Not a SQL session, such as when loading the table
		return f(nil)
	}
	dbName := branch_control.UnescapeExpression(database)
	exactBranch := branch_control.IsExactExpression(branch)
	branchName := branch_control.UnescapeExpression(branch)
	withDatabase := func() error {
		return sess.Provider().WithDatabaseLocked(ctx, dbName, func(db dsess.SqlDatabase) error {
			if db == nil {
				return f(branch_control.ErrNoSuchDatabase.New(dbName))
			}
			if !exactBranch {
				return f(nil)
			}
			_, exists, err := db.DbData().Ddb.HasBranch(ctx, branchName)
			if err != nil {
				return err
			}
			if !exists {
				return f(branch_control.ErrNoSuchBranch.New(dbName, branchName))
			}
			return f(nil)
		})
	}
	if !exactBranch {
		return withDatabase()
	}
	// Lock the branch first, as BranchOps may use the provider while holding its locks.
	return sess.BranchOps().WithBranchLocked(ctx, dbName, branchName, withDatabase)
}

// insert adds the row, which must not exist, and records how to undo it. Assumes that the expressions have already
// been folded.
func (tbl BranchControlTable) insert(database, branch, user, host string, perms branch_control.Permissions) {
	tbl.Access.Insert(database, branch, user, host, perms)
	tbl.edits.record(func() {
		tbl.Access.Delete(database, branch, user, host)
	})
}

// delete removes the row if it exists, and records how to undo it. Assumes that the expressions have already been
// folded.
func (tbl BranchControlTable) delete(database, branch, user, host string) {
	node := tbl.ExactMatch(database, branch, user, host)
	if node == nil {
		return
	}
	perms := node.Data.Permissions
	tbl.Access.Delete(database, branch, user, host)
	tbl.edits.record(func() {
		tbl.Access.Insert(database, branch, user, host, perms)
	})
}
