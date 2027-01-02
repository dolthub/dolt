// Copyright 2021 Dolthub, Inc.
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

package actions

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typecompatibility"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/resolve"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

// MoveTablesFromHeadToWorking replaces the tables named from the given head to the given working root, overwriting any
// working changes, and returns the new resulting roots
func MoveTablesFromHeadToWorking(ctx context.Context, roots doltdb.Roots, tbls []doltdb.TableName) (doltdb.Roots, error) {
	var unknownTbls []doltdb.TableName
	for _, tblName := range tbls {
		tbl, ok, err := roots.Staged.GetTable(ctx, tblName)
		if err != nil {
			return doltdb.Roots{}, err
		}
		fkc, err := roots.Staged.GetForeignKeyCollection(ctx)
		if err != nil {
			return doltdb.Roots{}, err
		}

		if !ok {
			tbl, ok, err = roots.Head.GetTable(ctx, tblName)
			if err != nil {
				return doltdb.Roots{}, err
			}

			fkc, err = roots.Head.GetForeignKeyCollection(ctx)
			if err != nil {
				return doltdb.Roots{}, err
			}

			if !ok {
				unknownTbls = append(unknownTbls, tblName)
				continue
			}
		}

		roots.Working, err = roots.Working.PutTable(ctx, tblName, tbl)
		if err != nil {
			return doltdb.Roots{}, err
		}

		roots.Working, err = roots.Working.PutForeignKeyCollection(ctx, fkc)
		if err != nil {
			return doltdb.Roots{}, err
		}
	}

	if len(unknownTbls) > 0 {
		// Return table not exist error before RemoveTables, which fails silently if the table is not on the root.
		err := validateTablesExist(ctx, roots.Working, unknownTbls)
		if err != nil {
			return doltdb.Roots{}, err
		}

		roots.Working, err = roots.Working.RemoveTables(ctx, false, false, unknownTbls...)

		if err != nil {
			return doltdb.Roots{}, err
		}
	}

	return roots, nil
}

// FindTableInRoots resolves a table by looking in all three roots (working,
// staged, head) in that order.
func FindTableInRoots(ctx *sql.Context, roots doltdb.Roots, name string) (doltdb.TableName, *doltdb.Table, bool, error) {
	tbl, root, tblExists, err := resolve.Table(ctx, roots.Working, name)
	if err != nil {
		return doltdb.TableName{}, nil, false, err
	}
	if tblExists {
		return tbl, root, true, nil
	}

	tbl, root, tblExists, err = resolve.Table(ctx, roots.Staged, name)
	if err != nil {
		return doltdb.TableName{}, nil, false, err
	}
	if tblExists {
		return tbl, root, true, nil
	}

	tbl, root, tblExists, err = resolve.Table(ctx, roots.Head, name)
	if err != nil {
		return doltdb.TableName{}, nil, false, err
	}
	if tblExists {
		return tbl, root, true, nil
	}

	return doltdb.TableName{}, nil, false, nil
}

// RootsForBranch returns the roots needed for a branch checkout. |roots.Head| should be the pre-checkout head. The
// returned roots struct has |Head| set to |branchRoot|.
func RootsForBranch(ctx context.Context, roots doltdb.Roots, branchRoot doltdb.RootValue, force bool) (doltdb.Roots, error) {
	conflicts := doltdb.NewTableNameSet(nil)
	if roots.Head == nil {
		roots.Working = branchRoot
		roots.Staged = branchRoot
		roots.Head = branchRoot
		return roots, nil
	}

	wrkTblHashes, err := moveModifiedTables(ctx, roots.Head, branchRoot, roots.Working, conflicts, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	stgTblHashes, err := moveModifiedTables(ctx, roots.Head, branchRoot, roots.Staged, conflicts, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	if conflicts.Size() > 0 {
		return doltdb.Roots{}, ErrCheckoutWouldOverwrite{conflicts.AsStringSlice()}
	}

	workingForeignKeys, err := moveForeignKeys(ctx, roots.Head, branchRoot, roots.Working, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	stagedForeignKeys, err := moveForeignKeys(ctx, roots.Head, branchRoot, roots.Staged, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	working, err := writeTableHashes(ctx, branchRoot, wrkTblHashes)
	if err != nil {
		return doltdb.Roots{}, err
	}

	staged, err := writeTableHashes(ctx, branchRoot, stgTblHashes)
	if err != nil {
		return doltdb.Roots{}, err
	}

	// Validate moved keys after transferring the tables, since the resulting roots may contain local parent changes.
	roots.Working, err = putMovedForeignKeys(ctx, roots.Working, working, workingForeignKeys, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	roots.Staged, err = putMovedForeignKeys(ctx, roots.Staged, staged, stagedForeignKeys, force)
	if err != nil {
		return doltdb.Roots{}, err
	}

	roots.Head = branchRoot
	return roots, nil
}

// CleanOldWorkingSet resets the source branch's working set to the branch head, leaving the source branch unchanged
func CleanOldWorkingSet(
	ctx *sql.Context,
	dbData env.DbData[*sql.Context],
	doltDb *doltdb.DoltDB,
	username, email string,
	initialRoots doltdb.Roots,
	initialHeadRef ref.DoltRef,
	initialWs *doltdb.WorkingSet,
) error {
	// reset the source branch's working set to the branch head, leaving the source branch unchanged
	err := ResetHard(ctx, dbData, doltDb, username, email, "", initialRoots, initialHeadRef, initialWs)
	if err != nil {
		return err
	}

	// Annoyingly, after the ResetHard above we need to get all the roots again, because the working set has changed
	cm, err := doltDb.ResolveCommitRef(ctx, initialHeadRef)
	if err != nil {
		return err
	}

	headRoot, err := cm.ResolveRootValue(ctx)
	if err != nil {
		return err
	}

	workingSet, err := doltDb.ResolveWorkingSet(ctx, initialWs.Ref())
	if err != nil {
		return err
	}

	resetRoots := doltdb.Roots{
		Head:    headRoot,
		Working: workingSet.WorkingRoot(),
		Staged:  workingSet.StagedRoot(),
	}

	// we also have to do a clean, because we the ResetHard won't touch any new tables (tables only in the working set)
	newRoots, err := CleanUntracked(ctx, resetRoots, []string{}, false, true, false)
	if err != nil {
		return err
	}

	h, err := workingSet.HashOf()
	if err != nil {
		return err
	}

	err = doltDb.UpdateWorkingSet(
		ctx,
		initialWs.Ref(),
		initialWs.WithWorkingRoot(newRoots.Working).WithStagedRoot(newRoots.Staged).ClearMerge().ClearRebase(),
		h,

		&datas.WorkingSetMeta{
			Name:        username,
			Email:       email,
			Timestamp:   uint64(time.Now().Unix()),
			Description: "reset hard",
		},
		nil,
	)
	if err != nil {
		return err
	}
	return nil
}

// BranchHeadRoot returns the root value at the branch head with the name given
func BranchHeadRoot(ctx context.Context, db *doltdb.DoltDB, brName string) (doltdb.RootValue, error) {
	cs, err := doltdb.NewCommitSpec(brName)
	if err != nil {
		return nil, doltdb.RootValueUnreadable{RootType: doltdb.HeadRoot, Cause: err}
	}

	optCmt, err := db.Resolve(ctx, cs, nil)
	if err != nil {
		return nil, doltdb.RootValueUnreadable{RootType: doltdb.HeadRoot, Cause: err}
	}

	cm, ok := optCmt.ToCommit()
	if !ok {
		return nil, doltdb.ErrGhostCommitEncountered
	}

	branchRoot, err := cm.GetRootValue(ctx)
	if err != nil {
		return nil, err
	}
	return branchRoot, nil
}

// moveModifiedTables handles working set changes during a branch change.
// When moving between branches, changes in the working set should travel with you.
// Working set changes cannot be moved if the table differs between the old and new head,
// in this case, we throw a conflict and error (as per Git).
func moveModifiedTables(ctx context.Context, oldRoot, newRoot, changedRoot doltdb.RootValue, conflicts *doltdb.TableNameSet, force bool) (map[doltdb.TableName]hash.Hash, error) {
	resultMap := make(map[doltdb.TableName]hash.Hash)
	tblNames, err := doltdb.UnionTableNames(ctx, newRoot)
	if err != nil {
		return nil, err
	}

	for _, tblName := range tblNames {
		oldHash, _, err := oldRoot.GetTableHash(ctx, tblName)
		if err != nil {
			return nil, err
		}

		newHash, _, err := newRoot.GetTableHash(ctx, tblName)
		if err != nil {
			return nil, err
		}

		changedHash, _, err := changedRoot.GetTableHash(ctx, tblName)
		if err != nil {
			return nil, err
		}

		if oldHash == changedHash {
			resultMap[tblName] = newHash
		} else if oldHash == newHash {
			resultMap[tblName] = changedHash
		} else if force {
			resultMap[tblName] = newHash
		} else {
			conflicts.Add(tblName)
		}
	}

	tblNames, err = doltdb.UnionTableNames(ctx, changedRoot)
	if err != nil {
		return nil, err
	}

	for _, tblName := range tblNames {
		if _, exists := resultMap[tblName]; !exists {
			oldHash, _, err := oldRoot.GetTableHash(ctx, tblName)
			if err != nil {
				return nil, err
			}

			changedHash, _, err := changedRoot.GetTableHash(ctx, tblName)
			if err != nil {
				return nil, err
			}

			if oldHash == emptyHash {
				resultMap[tblName] = changedHash
			} else if force {
				resultMap[tblName] = oldHash
			} else if oldHash != changedHash {
				conflicts.Add(tblName)
			}
		}
	}

	return resultMap, nil
}

// CheckOverwrittenIgnoredTables returns an error if |overwriteIgnore| is false and any ignored
// tables in |roots.Working| would be overwritten by checking out |branchRoot|.
func CheckOverwrittenIgnoredTables(ctx context.Context, roots doltdb.Roots, branchRoot doltdb.RootValue, overwriteIgnore bool) error {
	if overwriteIgnore {
		return nil
	}

	workingTables, err := doltdb.UnionTableNames(ctx, roots.Working)
	if err != nil {
		return err
	}

	ignoredTables, err := doltdb.IdentifyIgnoredTables(ctx, roots, workingTables)
	if err != nil {
		return err
	}

	if len(ignoredTables) == 0 {
		return nil
	}

	var overwritten []string
	for _, tbl := range ignoredTables {
		currentHash, _, err := roots.Working.GetTableHash(ctx, tbl)
		if err != nil {
			return err
		}

		newHash, _, err := branchRoot.GetTableHash(ctx, tbl)
		if err != nil {
			return err
		}

		// Only flag an overwrite when the target branch has the table
		// with different content. Per Git's docs, --no-overwrite-ignore
		// aborts "when the new branch contains ignored files," so if
		// the target branch does not have the table (empty hash) there
		// is nothing to overwrite the local copy.
		if currentHash != newHash && !newHash.IsEmpty() {
			overwritten = append(overwritten, tbl.String())
		}
	}

	if len(overwritten) > 0 {
		return ErrCheckoutWouldOverwriteIgnoredTables.New(strings.Join(overwritten, "\n\t"))
	}
	return nil
}

// MergeWorkingForeignKeys returns |target| (which is |merged| with |workingDiffs| applied) with the foreign key
// changes made between |head| and |working| applied to it. It returns a stomp error if |merged| also modified a table
// whose foreign keys changed locally, if |workingDiffs| modified a table whose foreign keys changed in |merged|, or if
// a foreign key can no longer reference its parent table in |target|.
func MergeWorkingForeignKeys(ctx context.Context, head, merged, target, working doltdb.RootValue, workingDiffs map[doltdb.TableName]hash.Hash) (doltdb.RootValue, error) {
	headFkHash, err := head.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}
	mergedFkHash, err := merged.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}
	workingFkHash, err := working.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}
	if headFkHash == workingFkHash && headFkHash == mergedFkHash {
		return target, nil
	}

	headFks, err := head.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}
	mergedFks, err := merged.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}
	workingFks, err := working.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}

	var workingFkChanged, mergedFkChanged map[doltdb.TableName]doltdb.TableName
	if headFkHash != workingFkHash {
		workingFkChanged = fkChangedTables(headFks, workingFks)
	}
	if headFkHash != mergedFkHash {
		mergedFkChanged = fkChangedTables(headFks, mergedFks)
	}

	stomped := doltdb.NewTableNameSet(nil)
	for folded, name := range workingFkChanged {
		if _, ok := mergedFkChanged[folded]; ok {
			stomped.Add(name)
			continue
		}
		headH, _, err := head.GetTableHash(ctx, name)
		if err != nil {
			return nil, err
		}
		mergedH, _, err := merged.GetTableHash(ctx, name)
		if err != nil {
			return nil, err
		}
		if headH != mergedH {
			stomped.Add(name)
		}
	}
	workingChanged := make(map[doltdb.TableName]struct{}, len(workingDiffs))
	for name := range workingDiffs {
		folded := name.FoldCase()
		workingChanged[folded] = struct{}{}
		if _, ok := mergedFkChanged[folded]; ok {
			stomped.Add(name)
		}
	}
	if stomped.Size() > 0 {
		return nil, errMergeWouldStomp(doltdb.FlattenTableNames(stomped.AsSortedSlice()))
	}

	moved := mergedFks.Builder()
	updated := false

	// Replace foreign keys for every table whose foreign keys changed locally, and reconcile them against |target|.
	// Remove all old keys before adding new ones so a constraint name moved between tables doesn't collide.
	for _, name := range workingFkChanged {
		declared, _ := mergedFks.KeysForTable(name)
		for _, fk := range declared {
			moved.RemoveKeyByName(fk.Name, fk.TableName)
			updated = true
		}
	}
	for _, name := range workingFkChanged {
		declared, _ := workingFks.KeysForTable(name)
		for _, fk := range declared {
			if err := moved.AddKeys(fk); err != nil {
				return nil, err
			}
			updated = true
			if !fk.IsResolved() {
				continue
			}
			ok, _, err := reconcileForeignKey(ctx, working, target, moved, fk)
			if err != nil {
				return nil, err
			}
			if !ok {
				stomped.Add(fk.TableName)
			}
		}
	}

	// Reconcile merged foreign keys whose parent table changed locally, and sync cached column names on unchanged
	// foreign keys whose child or parent table changed locally.
	for _, fk := range mergedFks.AllKeys() {
		if !fk.IsResolved() {
			continue
		}
		tableFolded := fk.TableName.FoldCase()
		if _, inWorking := workingFkChanged[tableFolded]; inWorking {
			continue
		}
		_, tableChanged := workingChanged[tableFolded]
		_, parentChanged := workingChanged[fk.ReferencedTableName.FoldCase()]
		if _, inMerged := mergedFkChanged[tableFolded]; inMerged {
			if parentChanged {
				ok, changed, err := reconcileForeignKey(ctx, merged, target, moved, fk)
				if err != nil {
					return nil, err
				}
				if !ok {
					stomped.Add(fk.ReferencedTableName)
				}
				updated = updated || changed
			}
			continue
		}
		if !tableChanged && !parentChanged {
			continue
		}
		if wfk, ok := workingFks.GetByNameCaseInsensitive(fk.Name, fk.TableName); ok && foreignKeyEqual(fk, wfk) {
			next := fk
			if tableChanged && len(fk.UnresolvedFKDetails.TableColumns) > 0 {
				next.UnresolvedFKDetails.TableColumns = wfk.UnresolvedFKDetails.TableColumns
			}
			if parentChanged && len(fk.UnresolvedFKDetails.ReferencedTableColumns) > 0 {
				next.UnresolvedFKDetails.ReferencedTableColumns = wfk.UnresolvedFKDetails.ReferencedTableColumns
			}
			if !slices.Equal(next.UnresolvedFKDetails.TableColumns, fk.UnresolvedFKDetails.TableColumns) ||
				!slices.Equal(next.UnresolvedFKDetails.ReferencedTableColumns, fk.UnresolvedFKDetails.ReferencedTableColumns) {
				moved.RemoveKeyByName(fk.Name, fk.TableName)
				if err := moved.AddKeys(next); err != nil {
					return nil, err
				}
				updated = true
			}
		}
	}
	if stomped.Size() > 0 {
		return nil, errMergeWouldStomp(doltdb.FlattenTableNames(stomped.AsSortedSlice()))
	}
	if !updated {
		return target, nil
	}
	return target.PutForeignKeyCollection(ctx, moved.Build())
}

func errMergeWouldStomp(tables []string) error {
	slices.Sort(tables)
	return fmt.Errorf("error: local changes would be stomped by merge:\n\t%s\n Please commit your changes before you merge.", strings.Join(tables, "\n\t"))
}

// fkChangedTables returns a map from case-folded table name to table name for every table whose declared foreign keys
// differ between |a| and |b|, ignoring cached column names on resolved foreign keys.
func fkChangedTables(a, b *doltdb.ForeignKeyCollection) map[doltdb.TableName]doltdb.TableName {
	tables := make(map[doltdb.TableName]doltdb.TableName)
	for _, fk := range a.AllKeys() {
		tables[fk.TableName.FoldCase()] = fk.TableName
	}
	for _, fk := range b.AllKeys() {
		if _, ok := tables[fk.TableName.FoldCase()]; !ok {
			tables[fk.TableName.FoldCase()] = fk.TableName
		}
	}
	changed := make(map[doltdb.TableName]doltdb.TableName)
	for folded, name := range tables {
		aKeys, _ := a.KeysForTable(name)
		bKeys, _ := b.KeysForTable(name)
		if !foreignKeySlicesEqual(aKeys, bKeys) {
			changed[folded] = name
		}
	}
	return changed
}

func foreignKeySlicesEqual(a, b []doltdb.ForeignKey) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !foreignKeyEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

func foreignKeyEqual(a, b doltdb.ForeignKey) bool {
	if !a.DeepEquals(b) || a.IsNotValid != b.IsNotValid || a.MatchType != b.MatchType {
		return false
	}
	if !a.IsResolved() {
		return slices.Equal(a.UnresolvedFKDetails.TableColumns, b.UnresolvedFKDetails.TableColumns) &&
			slices.Equal(a.UnresolvedFKDetails.ReferencedTableColumns, b.UnresolvedFKDetails.ReferencedTableColumns)
	}
	return true
}

func parentTableSchema(ctx context.Context, root doltdb.RootValue, name doltdb.TableName) (schema.Schema, string, error) {
	tbl, resolvedName, ok, err := doltdb.GetTableInsensitive(ctx, root, name)
	if err != nil || !ok {
		return nil, "", err
	}
	sch, err := tbl.GetSchema(ctx)
	return sch, resolvedName, err
}

// reconcileForeignKey validates |fk| (whose parent schema came from |oldRoot|) against |target|. If |oldRoot| does not
// have the parent (e.g. a nonlocal table), |fk| is kept as is. If |target| can no longer support |fk|, it is removed
// from |moved| and ok is false. Otherwise |moved| is updated only if the parent table's casing, supporting index, or
// cached referenced column names changed, with changed reporting whether |moved| was modified.
func reconcileForeignKey(ctx context.Context, oldRoot, target doltdb.RootValue, moved *doltdb.ForeignKeyCollectionBuilder, fk doltdb.ForeignKey) (ok bool, changed bool, err error) {
	oldParent, _, err := parentTableSchema(ctx, oldRoot, fk.ReferencedTableName)
	if err != nil {
		return false, false, err
	}
	newParent, newParentName, err := parentTableSchema(ctx, target, fk.ReferencedTableName)
	if err != nil {
		return false, false, err
	}
	if oldParent == nil {
		return true, false, nil // the root doesn't have the referenced table, e.g. because it is nonlocal
	}
	index, ok := supportingIndex(fk, oldParent, newParent)
	if !ok {
		moved.RemoveKeyByName(fk.Name, fk.TableName)
		return false, true, nil
	}
	refColsChanged := false
	if len(fk.UnresolvedFKDetails.ReferencedTableColumns) > 0 {
		refColsChanged = len(fk.UnresolvedFKDetails.ReferencedTableColumns) != len(fk.ReferencedTableColumns)
		for i, tag := range fk.ReferencedTableColumns {
			if refColsChanged {
				break
			}
			col, _ := newParent.GetAllCols().GetByTag(tag)
			if col.Name != fk.UnresolvedFKDetails.ReferencedTableColumns[i] {
				refColsChanged = true
			}
		}
	}
	if index == fk.ReferencedTableIndex && newParentName == fk.ReferencedTableName.Name && !refColsChanged {
		return true, false, nil
	}
	moved.RemoveKeyByName(fk.Name, fk.TableName)
	fk.ReferencedTableIndex = index
	fk.ReferencedTableName.Name = newParentName
	if refColsChanged {
		refCols := make([]string, len(fk.ReferencedTableColumns))
		for i, tag := range fk.ReferencedTableColumns {
			col, _ := newParent.GetAllCols().GetByTag(tag)
			refCols[i] = col.Name
		}
		fk.UnresolvedFKDetails.ReferencedTableColumns = refCols
	}
	return true, true, moved.AddKeys(fk)
}

// putMovedForeignKeys returns |target| with the foreign keys in |fkc|, some of which come from |source|. If a moved
// key can no longer reference its parent, it is omitted when |allowDropping| is true and reports a checkout conflict otherwise.
func putMovedForeignKeys(ctx context.Context, source, target doltdb.RootValue, fkc *doltdb.ForeignKeyCollection, allowDropping bool) (doltdb.RootValue, error) {
	targetFks, err := target.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}
	moved := fkc.Builder()
	for _, fk := range fkc.AllKeys() {
		if existing, ok := targetFks.GetByNameCaseInsensitive(fk.Name, fk.TableName); !fk.IsResolved() || (ok && existing.DeepEquals(fk)) {
			continue
		}
		ok, _, err := reconcileForeignKey(ctx, source, target, moved, fk)
		if err != nil {
			return nil, err
		}
		if !ok && !allowDropping {
			return nil, ErrCheckoutWouldOverwrite{[]string{fk.TableName.String()}}
		}
	}
	return target.PutForeignKeyCollection(ctx, moved.Build())
}

// supportingIndex returns the name of the index in |newParent| for |fk| to use, which is its current one if possible.
// Like the engine, it accepts any index that leads with the referenced columns in order. It returns false if there is
// none, or if the referenced columns have incompatible types in |newParent|.
func supportingIndex(fk doltdb.ForeignKey, oldParent, newParent schema.Schema) (string, bool) {
	if newParent == nil {
		return "", false
	}
	for _, tag := range fk.ReferencedTableColumns {
		oldCol, oldOk := oldParent.GetAllCols().GetByTag(tag)
		newCol, newOk := newParent.GetAllCols().GetByTag(tag)
		if !oldOk || !newOk || !foreignKeyParentTypeCompatible(oldCol.TypeInfo, newCol.TypeInfo) {
			return "", false
		}
	}
	supports := func(indexed []uint64) bool {
		n := len(fk.ReferencedTableColumns)
		return len(indexed) >= n && slices.Equal(indexed[:n], fk.ReferencedTableColumns)
	}
	// An empty index name means the primary key.
	name, ok := "", supports(newParent.GetPKCols().Tags)
	for _, idx := range newParent.Indexes().AllIndexes() {
		if idx.IsFullText() || idx.IsSpatial() || idx.IsVector() || idx.Predicate() != "" || len(idx.PrefixLengths()) > 0 || !supports(idx.IndexedColumnTags()) {
			continue
		}
		if !ok || strings.EqualFold(idx.Name(), fk.ReferencedTableIndex) {
			name, ok = idx.Name(), true
		}
	}
	return name, ok
}

func foreignKeyParentTypeCompatible(oldType, newType typeinfo.TypeInfo) bool {
	if oldType.Equals(newType) {
		return true
	}
	// Widening a VARCHAR preserves the foreign key if the encoding and index ordering are preserved.
	if oldType.NomsKind() != types.StringKind || newType.NomsKind() != types.StringKind ||
		oldType.ToSqlType().Type() != sqltypes.VarChar || newType.ToSqlType().Type() != sqltypes.VarChar ||
		oldType.Encoding() != newType.Encoding() {
		return false
	}
	compat := typecompatibility.NewTypeCompatabilityChecker().IsTypeChangeCompatible(oldType, newType)
	return compat.Compatible && !compat.RewriteRows && !compat.InvalidateSecondaryIndexes
}

// moveForeignKeys returns the foreign key collection that should be used for the new working set.
func moveForeignKeys(ctx context.Context, oldRoot, newRoot, changedRoot doltdb.RootValue, force bool) (*doltdb.ForeignKeyCollection, error) {
	oldFks, err := oldRoot.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}

	newFks, err := newRoot.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}

	changedFks, err := changedRoot.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, err
	}

	oldHash, err := oldFks.HashOf(ctx, oldRoot.VRW())
	if err != nil {
		return nil, err
	}

	newHash, err := newFks.HashOf(ctx, newRoot.VRW())
	if err != nil {
		return nil, err
	}

	changedHash, err := changedFks.HashOf(ctx, changedRoot.VRW())
	if err != nil {
		return nil, err
	}

	if oldHash == changedHash {
		return newFks, nil
	} else if oldHash == newHash {
		return changedFks, nil
	} else {
		// Both roots have modified the foreign keys. We need to do more work to merge them together into a new foreign
		// key collection.
		return mergeForeignKeyChanges(ctx, oldFks, newRoot, newFks, changedRoot, changedFks, force)
	}
}

// mergeForeignKeyChanges merges the foreign key changes from the old and changed roots into a new foreign key
// collection, or returns an error if the changes are incompatible. Changes are incompatible if the changed root
// and new root both altered foreign keys on the same table.
func mergeForeignKeyChanges(
	ctx context.Context,
	oldFks *doltdb.ForeignKeyCollection,
	newRoot doltdb.RootValue,
	newFks *doltdb.ForeignKeyCollection,
	changedRoot doltdb.RootValue,
	changedFks *doltdb.ForeignKeyCollection,
	force bool,
) (*doltdb.ForeignKeyCollection, error) {
	fksByTable := make(map[doltdb.TableName][]doltdb.ForeignKey)

	conflicts := doltdb.NewTableNameSet(nil)

	err := newRoot.IterTables(ctx, func(tblName doltdb.TableName, tbl *doltdb.Table, sch schema.Schema) (stop bool, err error) {
		oldFksForTable, _ := oldFks.KeysForTable(tblName)
		newFksForTable, _ := newFks.KeysForTable(tblName)
		changedFksForTable, _ := changedFks.KeysForTable(tblName)

		oldHash, err := doltdb.CombinedHash(oldFksForTable)
		if err != nil {
			return true, err
		}
		newHash, err := doltdb.CombinedHash(newFksForTable)
		if err != nil {
			return true, err
		}
		changedHash, err := doltdb.CombinedHash(changedFksForTable)
		if err != nil {
			return true, err
		}

		if oldHash == changedHash {
			fksByTable[tblName] = append(fksByTable[tblName], newFksForTable...)
		} else if oldHash == newHash {
			fksByTable[tblName] = append(fksByTable[tblName], changedFksForTable...)
		} else if force {
			fksByTable[tblName] = append(fksByTable[tblName], newFksForTable...)
		} else {
			conflicts.Add(tblName)
		}

		return false, nil
	})
	if err != nil {
		return nil, err
	}

	err = changedRoot.IterTables(ctx, func(tblName doltdb.TableName, table *doltdb.Table, sch schema.Schema) (stop bool, err error) {
		if _, exists := fksByTable[tblName]; !exists {
			oldKeys, _ := oldFks.KeysForTable(tblName)
			oldHash, err := doltdb.CombinedHash(oldKeys)
			if err != nil {
				return true, err
			}

			changedKeys, _ := changedFks.KeysForTable(tblName)
			changedHash, err := doltdb.CombinedHash(changedKeys)
			if err != nil {
				return true, err
			}

			if oldHash == emptyHash {
				fksByTable[tblName] = append(fksByTable[tblName], changedKeys...)
			} else if force {
				fksByTable[tblName] = append(fksByTable[tblName], oldKeys...)
			} else if oldHash != changedHash {
				conflicts.Add(tblName)
			}
		}

		return false, nil
	})
	if err != nil {
		return nil, err
	}

	if conflicts.Size() > 0 {
		return nil, ErrCheckoutWouldOverwrite{conflicts.AsStringSlice()}
	}

	fks := make([]doltdb.ForeignKey, 0)
	for _, v := range fksByTable {
		fks = append(fks, v...)
	}

	return doltdb.NewForeignKeyCollection(fks...)
}

// writeTableHashes writes new table hash values for the root given and returns it.
// This is an inexpensive and convenient way of replacing all the tables at once.
func writeTableHashes(ctx context.Context, head doltdb.RootValue, tblHashes map[doltdb.TableName]hash.Hash) (doltdb.RootValue, error) {
	names, err := doltdb.UnionTableNames(ctx, head)
	if err != nil {
		return nil, err
	}

	var toDrop []doltdb.TableName
	for _, name := range names {
		if _, ok := tblHashes[name]; !ok {
			toDrop = append(toDrop, name)
		}
	}

	head, err = head.RemoveTables(ctx, false, false, toDrop...)
	if err != nil {
		return nil, err
	}

	for k, v := range tblHashes {
		if v == emptyHash {
			continue
		}

		head, err = head.SetTableHash(ctx, k, v)
		if err != nil {
			return nil, err
		}
	}

	return head, nil
}

// CheckoutWouldStompWorkingSetChanges checks that the current working set is "compatible" with the dest working set.
// This means that if both working sets are present (ie there are changes on both source and dest branches),
// we check if the changes are identical before allowing a clobbering checkout.
// Working set errors are ignored by this function, because they are properly handled elsewhere.
func CheckoutWouldStompWorkingSetChanges(ctx context.Context, sourceRoots, destRoots doltdb.Roots) (bool, error) {

	wouldStomp := doRootsHaveIncompatibleChanges(sourceRoots, destRoots)

	if !wouldStomp {
		return false, nil
	}

	// In some cases, a working set differs from its head only by the feature version.
	// If this is the case, moving the working set is safe.
	modifiedSourceRoots, err := ClearFeatureVersion(ctx, sourceRoots)
	if err != nil {
		return true, err
	}

	modifiedDestRoots, err := ClearFeatureVersion(ctx, destRoots)
	if err != nil {
		return true, err
	}

	return doRootsHaveIncompatibleChanges(modifiedSourceRoots, modifiedDestRoots), nil
}

func doRootsHaveIncompatibleChanges(sourceRoots, destRoots doltdb.Roots) bool {
	sourceHasChanges, sourceWorkingHash, sourceStagedHash, err := RootHasUncommittedChanges(sourceRoots)
	if err != nil {
		return false
	}

	destHasChanges, destWorkingHash, destStagedHash, err := RootHasUncommittedChanges(destRoots)
	if err != nil {
		return false
	}

	// This is a stomping checkout operation if both the source and dest have uncommitted changes, and they're not the
	// same uncommitted changes
	return sourceHasChanges && destHasChanges && (sourceWorkingHash != destWorkingHash || sourceStagedHash != destStagedHash)
}

// ClearFeatureVersion creates a new version of the provided roots where all three roots have the same
// feature version. By hashing these new roots, we can easily determine whether the roots differ only by
// their feature version.
func ClearFeatureVersion(ctx context.Context, roots doltdb.Roots) (doltdb.Roots, error) {
	currentBranchFeatureVersion, _, err := roots.Head.GetFeatureVersion(ctx)
	if err != nil {
		return doltdb.Roots{}, err
	}

	modifiedWorking, err := roots.Working.SetFeatureVersion(currentBranchFeatureVersion)
	if err != nil {
		return doltdb.Roots{}, err
	}

	modifiedStaged, err := roots.Staged.SetFeatureVersion(currentBranchFeatureVersion)
	if err != nil {
		return doltdb.Roots{}, err
	}

	return doltdb.Roots{
		Head:    roots.Head,
		Working: modifiedWorking,
		Staged:  modifiedStaged,
	}, nil
}

// RootHasUncommittedChanges returns whether the roots given have uncommitted changes, and the hashes of
// the working and staged roots are identical. This function will ignore any difference in feature
// versions between the root values.
func RootHasUncommittedChanges(roots doltdb.Roots) (hasChanges bool, workingHash hash.Hash, stagedHash hash.Hash, err error) {
	roots, err = ClearFeatureVersion(context.Background(), roots)
	if err != nil {
		return false, hash.Hash{}, hash.Hash{}, err
	}

	headHash, err := roots.Head.HashOf()
	if err != nil {
		return false, hash.Hash{}, hash.Hash{}, err
	}

	workingHash, err = roots.Working.HashOf()
	if err != nil {
		return false, hash.Hash{}, hash.Hash{}, err
	}

	stagedHash, err = roots.Staged.HashOf()
	if err != nil {
		return false, hash.Hash{}, hash.Hash{}, err
	}

	hasChanges = workingHash != stagedHash || stagedHash != headHash
	return hasChanges, workingHash, stagedHash, nil
}
