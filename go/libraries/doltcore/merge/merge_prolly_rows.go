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

package merge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime/debug"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
	errorkinds "gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/expranalysis"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrUnableToMergeColumnDefaultValue is returned when a column's default value cannot be Eval'ed and we are unable to
// correctly fill in a new column's value for existing table rows. This can happen when a column default value uses
// references that need to be resolved by the analyzer (e.g. column references, function references).
var ErrUnableToMergeColumnDefaultValue = errorkinds.NewKind("unable to automatically apply column default value " +
	"in merge: %s for table '%s'; to continue merging, first manually apply the column alteration on this branch")

// mergeProllyTable merges the table specified by |tm| using the specified |mergedSch| and returns the new table
// instance, along with merge stats and any error. If |diffInfo.RewriteRows| is true, then any existing rows in the
// table's primary index will also be rewritten. This function merges the table's artifacts (e.g. recorded
// conflicts), migrates any existing table data to the specified |mergedSch|, and merges table data from both
// sides of the merge together.
func mergeProllyTable(
	ctx *sql.Context,
	tm *TableMerger,
	mergedSch schema.Schema,
	mergeInfo MergeInfo,
	diffInfo tree.ThreeWayDiffInfo,
) (*doltdb.Table, *MergeStats, error) {
	mergeTbl, err := mergeTableArtifacts(ctx, tm, tm.leftTbl)
	if err != nil {
		return nil, nil, err
	}
	tm.leftTbl = mergeTbl

	// Before we merge the table data we need to fix up the primary index on the left-side of the merge for
	// any ordinal mapping changes (i.e. moving/dropping/adding columns).
	// NOTE: This won't ALWAYS be the left side... eventually we will need to optimize which side we pick
	//       (i.e. the side that needs the least work to modify) and make this logic work for either side.
	lr, err := tm.leftTbl.GetRowData(ctx)
	if err != nil {
		return nil, nil, err
	}
	leftRows, err := durable.ProllyMapFromIndex(lr)
	if err != nil {
		return nil, nil, err
	}
	valueMerger := tm.GetNewValueMerger(ctx, mergedSch, leftRows)

	// A side must be rewritten into the merged schema (rather than having its rows/subtrees
	// spliced in as-is) when its columns don't line up with the merged schema -- either because
	// the column ordinals differ (handled by the value mapping) or because the side's value
	// encoding differs from the merged schema's. The latter happens when a long column
	// (TEXT/JSON/BLOB/...) is stored with adaptive encoding on one branch and non-adaptively on
	// the other: the merged schema picks one encoding, and the side that doesn't match it must
	// have its rows re-encoded. Splicing those rows/subtrees in unchanged would produce a tree
	// whose stored chunks don't match the schema's declared encoding. (Keyless tables use a
	// different value-tuple layout, so we only compare encodings for keyed tables.)
	mergedValDesc := mergedSch.GetValueDescriptor(tm.ns)
	keyless := schema.IsKeyless(mergedSch)

	if !valueMerger.leftMapping.IsIdentityMapping() ||
		(!keyless && !tm.leftSch.GetValueDescriptor(tm.ns).Equals(mergedValDesc)) {
		mergeInfo.LeftNeedsRewrite = true
	}

	if !valueMerger.rightMapping.IsIdentityMapping() ||
		(!keyless && !tm.rightSch.GetValueDescriptor(tm.ns).Equals(mergedValDesc)) {
		mergeInfo.RightNeedsRewrite = true
	}

	var stats *MergeStats
	mergeTbl, stats, err = mergeProllyTableData(ctx, tm, mergedSch, mergeTbl, valueMerger, mergeInfo, diffInfo)
	if err != nil {
		return nil, nil, err
	}

	n, err := mergeTbl.NumRowsInConflict(ctx)
	if err != nil {
		return nil, nil, err
	}
	stats.DataConflicts = int(n)

	mergeTbl, err = mergeAutoIncrementValues(ctx, tm.leftTbl, tm.rightTbl, mergeTbl)
	if err != nil {
		return nil, nil, err
	}
	return mergeTbl, stats, nil
}

func mergeAutoIncrementValues(ctx context.Context, tbl, otherTbl, resultTbl *doltdb.Table) (*doltdb.Table, error) {
	// only need to check one table, no PK changes yet
	sch, err := tbl.GetSchema(ctx)
	if err != nil {
		return nil, err
	}
	if !schema.HasAutoIncrement(sch) {
		return resultTbl, nil
	}

	autoVal, err := tbl.GetAutoIncrementValue(ctx)
	if err != nil {
		return nil, err
	}
	mergeAutoVal, err := otherTbl.GetAutoIncrementValue(ctx)
	if err != nil {
		return nil, err
	}
	if mergeAutoVal.GreaterThan(autoVal) {
		return resultTbl.SetAutoIncrementValue(ctx, mergeAutoVal)
	}
	return resultTbl.SetAutoIncrementValue(ctx, autoVal)
}

func computeProllyTreePatches(
	ctx *sql.Context,
	tm *TableMerger,
	finalSch schema.Schema,
	mergeTbl *doltdb.Table,
	valueMerger *valueMerger,
	mergeInfo MergeInfo,
	diffInfo tree.ThreeWayDiffInfo,
	patchBuffer tree.PatchBuffer,
	s *MergeStats) (*secondaryMerger, *conflictMerger, error) {
	ns := tm.ns

	rowPolicy := tm.treeRowMergePolicy(finalSch)

	iter, err := threeWayDiffer(ctx, tm, valueMerger, diffInfo, rowPolicy)
	if err != nil {
		return nil, nil, err
	}

	lr, err := tm.leftTbl.GetRowData(ctx)
	if err != nil {
		return nil, nil, err
	}
	leftRows, err := durable.ProllyMapFromIndex(lr)
	if err != nil {
		return nil, nil, err
	}

	rr, err := tm.rightTbl.GetRowData(ctx)
	if err != nil {
		return nil, nil, err
	}
	rightRows, err := durable.ProllyMapFromIndex(rr)
	if err != nil {
		return nil, nil, err
	}
	ar, err := tm.ancTbl.GetRowData(ctx)
	if err != nil {
		return nil, nil, err
	}
	ancRows, err := durable.ProllyMapFromIndex(ar)
	if err != nil {
		return nil, nil, err
	}

	ai, err := mergeTbl.GetArtifacts(ctx)
	if err != nil {
		return nil, nil, err
	}
	artifacts := durable.ProllyMapFromArtifactIndex(ai)
	if mergeInfo.InvalidateSecondaryIndexes {
		// Rebuilding all unique indexes records the violations present in the merged rows.
		// Discard inherited unique violations, including those resolved by this merge.
		artifacts, err = artifacts.ClearArtifactsOfType(ctx, prolly.ArtifactTypeUniqueKeyViol)
		if err != nil {
			return nil, nil, err
		}
	}
	artEditor := artifacts.Editor()

	keyless := schema.IsKeyless(tm.leftSch)

	defaults, err := resolveDefaults(ctx, tm.name.Name, finalSch, tm.leftSch)
	if err != nil {
		return nil, nil, err
	}

	pri, err := newPrimaryMerger(patchBuffer, tm, valueMerger, finalSch, mergeInfo, defaults)
	if err != nil {
		return nil, nil, err
	}
	sec, err := newSecondaryMerger(ctx, tm, valueMerger, tm.leftSch, finalSch, mergeInfo)
	if err != nil {
		return nil, nil, err
	}
	conflicts, err := newConflictMerger(ctx, tm, artEditor)
	if err != nil {
		return nil, nil, err
	}

	var mergeErr error

	checkValidator, err := newCheckValidator(ctx, tm, valueMerger, finalSch, artEditor)
	if err != nil {
		return nil, nil, err
	}

	var uniq uniqValidator
	if !mergeInfo.InvalidateSecondaryIndexes {
		// The incremental validator reads existing unique keys, which may use a different encoding when rebuilt.
		uniq, err = newUniqValidator(ctx, finalSch, tm, valueMerger, pri, artEditor)
		if err != nil {
			return nil, nil, err
		}
	}

	nullChk, err := newNullValidator(ctx, finalSch, tm, valueMerger, artEditor, patchBuffer, sec.leftIdxes)
	if err != nil {
		return nil, nil, err
	}

	// We can speed up merging by merging the prolly trees for the indexes.
	// This requires some extra care to handle constraints, secondary indexes, and artifact maps.
	// So currently, we only take this fast path if we don't have any of those.
	// uniqueness validation is required if one side has a uniqueness constraint and the other side adds or modifies rows.
	//   effectively, if one side has a uniqueness constraint
	// null validation is required if one side *adds* a nonnull constraint and the other side adds or modifies rows
	//   effectively, if one side adds a nonnull constraints
	// check validation is required if one side has a check
	// we also can't merge if one side added a stored column or other schema change that needs to be applied to rows
	// from the other side. This can potentially be applied in some situations but that case won't be as performant since
	// we need to visit every row on that side (unless we can only visit one side and apply just those mutations)

	needsUniquenessValidation := len(uniq.indexes) > 0
	needsCheckValidation := len(checkValidator.checkExpressions) > 0
	// for now, skip if there's any nonnull fields.
	needsNullValidation := false
	for _, col := range finalSch.GetNonPKCols().GetColumns() {
		if !col.IsNullable() {
			needsNullValidation = true
		}
	}
	needsSecondaryIndexMerge := len(sec.leftIdxes) > 0 && !mergeInfo.InvalidateSecondaryIndexes
	// either skip if there's secondary indexes, or merge secondary indexes.
	needsSchemaMigration := mergeInfo.RightNeedsRewrite || mergeInfo.LeftNeedsRewrite
	cellChecker := tm.NewVirtualBaseConflictChecker(valueMerger, ancRows)
	canFastMergeProllyTrees := !cellChecker.HasConflictedCells() &&
		!keyless &&
		!needsUniquenessValidation &&
		!needsCheckValidation &&
		!needsNullValidation &&
		!needsSecondaryIndexMerge &&
		!needsSchemaMigration &&
		!diffInfo.RightSchemaChange &&
		!diffInfo.LeftSchemaChange &&
		// The three-way differ defers to the default row merge when the policy would see different schemas.
		(rowPolicy == nil || !diffInfo.LeftAndRightSchemasDiffer)
	if canFastMergeProllyTrees {
		lDiff, err := tree.PatchGeneratorFromRoots(ctx, ns, ns, ancRows.Node(), leftRows.Node(), leftRows.Tuples().Order)
		if err != nil {
			return nil, nil, err
		}
		rDiff, err := tree.PatchGeneratorFromRoots(ctx, ns, ns, ancRows.Node(), rightRows.Node(), rightRows.Tuples().Order)
		if err != nil {
			return nil, nil, err
		}
		err = tree.SendPatches(ctx, lDiff, rDiff, patchBuffer, func(left, right tree.Diff) (tree.Diff, bool) {
			var mergedRow val.Tuple
			var resolved bool
			policyDecided := false
			if rowPolicy != nil {
				handled, merged, conflict, pErr := tree.RunRowMergePolicy(ctx, rowPolicy,
					val.Tuple(left.To), val.Tuple(right.To), val.Tuple(left.From))
				if pErr != nil {
					mergeErr = pErr
					return tree.Diff{}, false
				}
				if handled {
					// The policy settled the row: take its merged value, or
					// record a conflict (an unresolved row) when it declined.
					mergedRow = merged
					resolved = !conflict
					policyDecided = true
				}
			}
			if !policyDecided && left.To == nil && right.To == nil {
				// Convergent delete: nothing to merge, and TryMerge panics on
				// two nil sides.
				return tree.Diff{}, false
			}
			if !policyDecided {
				// On conflict, attempt to merge rows
				var err error
				mergedRow, resolved, err = valueMerger.TryMerge(ctx, val.Tuple(left.To), val.Tuple(right.To), val.Tuple(left.From))
				if err != nil {
					mergeErr = err
					return tree.Diff{}, false
				}
			}
			if !resolved {
				s.DataConflicts++
				conflictDiff := tree.ThreeWayDiff{
					Op:    tree.DiffOpDivergentModifyConflict,
					Key:   val.Tuple(left.Key),
					Base:  val.Tuple(left.From),
					Left:  val.Tuple(left.To),
					Right: val.Tuple(right.To),
				}
				err = conflicts.merge(ctx, conflictDiff, nil)
			}
			// A conflicted row keeps the left side's row, so there is no merged row to generate values for.
			if resolved && mergedRow != nil && hasStoredGeneratedColumns(finalSch) {
				defaults, err := resolveDefaults(ctx, tm.name.Name, finalSch, tm.rightSch)
				if err != nil {
					mergeErr = err
					return tree.Diff{}, false
				}

				tempTupleValue, err := remapTupleWithColumnDefaults(
					ctx,
					val.Tuple(left.Key),
					mergedRow,
					finalSch.GetValueDescriptor(valueMerger.ns),
					valueMerger.rightMapping,
					tm,
					tm.rightSch,
					finalSch,
					defaults,
					valueMerger.syncPool,
					false)
				if err != nil {
					mergeErr = err
					return tree.Diff{}, false
				}
				mergedRow = tempTupleValue
			}

			mergeDiff := left
			mergeDiff.To = tree.Item(mergedRow)
			return mergeDiff, resolved
		}, rowPolicy != nil)
		if err != nil {
			return nil, nil, err
		}
		if mergeErr != nil {
			return nil, nil, mergeErr
		}

		return sec, conflicts, patchBuffer.SendDone(ctx)
	} else {
		for {
			diff, err := iter.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				return nil, nil, err
			}
			if diff, err = cellChecker.Check(ctx, diff); err != nil {
				return nil, nil, err
			}
			// The validators and the primary and secondary indexes all take a merged row with its generated columns
			// computed.
			if diff.Op == tree.DiffOpDivergentModifyResolved {
				if diff.Merged, err = pri.withGeneratedColumns(ctx, diff.Key, diff.Merged); err != nil {
					return nil, nil, err
				}
			}

			if !mergeInfo.InvalidateSecondaryIndexes {
				cnt, err := uniq.validateDiff(ctx, diff)
				if err != nil {
					return nil, nil, err
				}
				s.ConstraintViolations += cnt
			}

			cnt, err := nullChk.validateDiff(ctx, diff)
			if err != nil {
				return nil, nil, err
			}
			s.ConstraintViolations += cnt
			if cnt > 0 {
				continue
			}

			cnt, err = checkValidator.validateDiff(ctx, diff)
			if err != nil {
				return nil, nil, err
			}
			s.ConstraintViolations += cnt

			switch diff.Op {
			case tree.DiffOpLeftAdd, tree.DiffOpLeftModify:
				// In the event that the right side introduced a schema change, account for it here.
				// We still have to migrate when the diff is `tree.DiffOpLeftModify` because of the corner case where
				// the right side contains a schema change but the changed column is null, so row bytes don't change.
				err = pri.merge(ctx, diff, tm.leftSch)
				if err != nil {
					return nil, nil, err
				}

			case tree.DiffOpDivergentModifyConflict, tree.DiffOpDivergentDeleteConflict:
				// In this case, a modification or delete was made to one side, and a conflicting delete or modification
				// was made to the other side, so these cannot be automatically resolved.
				s.DataConflicts++
				err = conflicts.merge(ctx, diff, nil)
				if err != nil {
					return nil, nil, err
				}
				err = pri.merge(ctx, diff, tm.leftSch)
				if err != nil {
					return nil, nil, err
				}
			case tree.DiffOpRightAdd:
				s.Adds++
				err = pri.merge(ctx, diff, tm.rightSch)
				if err != nil {
					return nil, nil, err
				}
				err = sec.merge(ctx, diff, tm.leftSch, tm.rightSch, tm, finalSch)
				if err != nil {
					return nil, nil, err
				}
			case tree.DiffOpRightModify:
				s.Modifications++
				err = pri.merge(ctx, diff, tm.rightSch)
				if err != nil {
					return nil, nil, err
				}
				err = sec.merge(ctx, diff, tm.leftSch, tm.rightSch, tm, finalSch)
				if err != nil {
					return nil, nil, err
				}
			case tree.DiffOpRightDelete, tree.DiffOpDivergentDeleteResolved:
				s.Deletes++
				err = pri.merge(ctx, diff, tm.rightSch)
				if err != nil {
					return nil, nil, err
				}
				err = sec.merge(ctx, diff, tm.leftSch, tm.rightSch, tm, finalSch)
				if err != nil {
					return nil, nil, err
				}
			case tree.DiffOpDivergentModifyResolved:
				// In this case, both sides of the merge have made different changes to a row, but we were able to
				// resolve them automatically.
				s.Modifications++
				err = pri.merge(ctx, diff, nil)
				if err != nil {
					return nil, nil, err
				}
				err = sec.merge(ctx, diff, tm.leftSch, tm.rightSch, tm, finalSch)
				if err != nil {
					return nil, nil, err
				}
			case tree.DiffOpConvergentAdd, tree.DiffOpConvergentModify, tree.DiffOpConvergentDelete:
				// In this case, both sides of the merge have made the same change, so no additional changes are needed.
				if keyless {
					s.DataConflicts++
					err = conflicts.merge(ctx, diff, nil)
					if err != nil {
						return nil, nil, err
					}
				}
			default:
				// Currently, all changes are applied to the left-side of the merge, so for any left-side diff ops,
				// we can simply ignore them since that data is already in the destination (the left-side).
			}
		}
		return sec, conflicts, patchBuffer.SendDone(ctx)
	}
}

// mergeProllyTableData three-way merges the data for a given table. We currently take the left
// side of the merge and use that data as the starting point to merge in changes from the right
// side. Eventually, we will need to optimize this to pick the side that needs the least work.
// We iterate over the calculated diffs using a ThreeWayDiffer instance, and for every change
// to the right-side, we apply it to the left-side by merging it into the left-side's primary index
// as well as any secondary indexes, and also checking for unique constraints incrementally. When
// conflicts are detected, this function attempts to resolve them automatically if possible, and
// if not, they are recorded as conflicts in the table's artifacts.
func mergeProllyTableData(ctx *sql.Context, tm *TableMerger, finalSch schema.Schema, mergeTbl *doltdb.Table, valueMerger *valueMerger, mergeInfo MergeInfo, diffInfo tree.ThreeWayDiffInfo) (*doltdb.Table, *MergeStats, error) {
	ns := tm.ns
	eg, errCtx := ctx.NewErrgroup()
	patchBuffer := tree.NewPatchBuffer(tree.PatchBufferSize)

	mergedKeyDesc := finalSch.GetKeyDescriptor(ns)
	mergedValDesc := finalSch.GetValueDescriptor(ns)

	s := &MergeStats{
		Operation: TableModified,
	}
	var sec *secondaryMerger
	var conflicts *conflictMerger
	eg.Go(func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic computing prolly tree patches during merge: %v\n%s", r, string(debug.Stack()))
			}
		}()
		sec, conflicts, err = computeProllyTreePatches(errCtx, tm, finalSch, mergeTbl, valueMerger, mergeInfo, diffInfo, patchBuffer, s)
		return err
	})

	var mergedRoot *tree.Node
	// consume |patches| and apply them to |left|
	eg.Go(func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic applying patches during merge: %v\n%s", r, string(debug.Stack()))
			}
		}()
		leftRowData, err := tm.leftTbl.GetRowData(errCtx)
		if err != nil {
			return err
		}

		lIdx, err := durable.ProllyMapFromIndex(leftRowData)
		if err != nil {
			return err
		}

		serializer := message.NewProllyMapSerializer(mergedKeyDesc, mergedValDesc, ns.Pool())
		mergedRoot, err = tree.ApplyPatches(errCtx, ns, lIdx.Node(), mergedKeyDesc, serializer, patchBuffer)
		return err
	})

	err := eg.Wait()
	if err != nil {
		return nil, nil, err
	}

	finalMap := prolly.NewMap(mergedRoot, ns, mergedKeyDesc, mergedValDesc)
	finalRows := durable.IndexFromProllyMap(finalMap)

	// After we've resolved all the diffs, it's safe for us to update the schema on the table
	mergeTbl, err = tm.leftTbl.UpdateSchema(ctx, finalSch)
	if err != nil {
		return nil, nil, err
	}

	leftIdxs, rightIdxs, err := sec.finalize(ctx)
	if err != nil {
		return nil, nil, err
	}

	finalIdxs, err := mergeProllySecondaryIndexes(ctx, tm, leftIdxs, rightIdxs, finalSch, finalRows, conflicts.ae, mergeInfo.InvalidateSecondaryIndexes)
	if err != nil {
		return nil, nil, err
	}

	finalArtifacts, err := conflicts.finalize(ctx)

	// collect merged data in |finalTbl|
	finalTbl, err := mergeTbl.UpdateRows(ctx, finalRows)
	if err != nil {
		return nil, nil, err
	}

	finalTbl, err = finalTbl.SetIndexSet(ctx, finalIdxs)
	if err != nil {
		return nil, nil, err
	}

	finalTbl, err = finalTbl.SetArtifacts(ctx, finalArtifacts)
	if err != nil {
		return nil, nil, err
	}

	return finalTbl, s, nil
}

// virtualBaseConflicts returns the rows of this table that have conflicted cells in a virtual merge base.
func (tm *TableMerger) virtualBaseConflicts() map[string]conflictedRow {
	switch base := tm.ancestorSrc.(type) {
	case virtualMergeBase:
		return base.conflicted[tm.name]
	case rekeyedMergeBase:
		return base.conflicted[tm.name]
	}
	return nil
}

// VirtualBaseConflictChecker finds the conflicts a merge has in cells that conflicted between the merge bases of its
// virtual merge base.
type VirtualBaseConflictChecker struct {
	rows    map[string]conflictedRow
	ancRows prolly.Map
	vm      *valueMerger
}

// NewVirtualBaseConflictChecker returns a checker for this table, whose ancestor rows are |ancRows|.
func (tm *TableMerger) NewVirtualBaseConflictChecker(vm *valueMerger, ancRows prolly.Map) VirtualBaseConflictChecker {
	return VirtualBaseConflictChecker{rows: tm.virtualBaseConflicts(), ancRows: ancRows, vm: vm}
}

// HasConflictedCells reports whether the table has any conflicted cells to check.
func (c VirtualBaseConflictChecker) HasConflictedCells() bool {
	return len(c.rows) > 0
}

// Check returns |diff|, or a conflict in its place when its two sides differ in a conflicted cell.
func (c VirtualBaseConflictChecker) Check(ctx context.Context, diff tree.ThreeWayDiff) (tree.ThreeWayDiff, error) {
	row, ok := c.rows[string(diff.Key)]
	if !ok {
		return diff, nil
	}
	return conflictOnConflictedCells(ctx, diff, row, c.ancRows, c.vm)
}

// conflictOnConflictedCells turns |diff| into a conflict when its two sides differ in a cell of |row| that conflicted
// in the virtual merge base. Like git, which leaves conflict markers there, it treats those cells as changed on both
// sides, so a change on one side does not win over the other.
func conflictOnConflictedCells(ctx context.Context, diff tree.ThreeWayDiff, row conflictedRow, ancRows prolly.Map, vm *valueMerger) (tree.ThreeWayDiff, error) {
	base, err := getRow(ctx, ancRows, diff.Key)
	if err != nil {
		return diff, err
	}
	var left, right val.Tuple
	switch diff.Op {
	case tree.DiffOpLeftAdd, tree.DiffOpLeftModify, tree.DiffOpLeftDelete:
		left, right = diff.Left, base
	case tree.DiffOpRightAdd, tree.DiffOpRightModify, tree.DiffOpRightDelete:
		left, right = base, diff.Right
	case tree.DiffOpDivergentModifyResolved, tree.DiffOpDivergentDeleteResolved:
		left, right = diff.Left, diff.Right
	default:
		return diff, nil
	}
	differ, err := conflictedCellsDiffer(ctx, row, left, right, vm)
	if err != nil || !differ {
		return diff, err
	}
	op := tree.DiffOpDivergentModifyConflict
	if left == nil || right == nil {
		op = tree.DiffOpDivergentDeleteConflict
	}
	return tree.ThreeWayDiff{Op: op, Key: diff.Key, Base: base, Left: left, Right: right}, nil
}

// conflictedCellsDiffer reports whether |left| and |right| hold different values in a cell of |row|. A tuple that
// holds the base row in place of an unchanged side has that side's bytes, so each is read with its side's schema.
func conflictedCellsDiffer(ctx context.Context, row conflictedRow, left, right val.Tuple, vm *valueMerger) (bool, error) {
	if left == nil || right == nil {
		return left != nil || right != nil, nil
	}
	// A keyless row is its values, so its sides differ only in how many copies they hold.
	if vm.keyless {
		return !bytes.Equal(left, right), nil
	}
	differs := func(i int) (bool, error) {
		equal, err := vm.cellsEqual(ctx, i, sideLeft, left, sideRight, right)
		return !equal, err
	}
	if row.wholeRow {
		for i := 0; i < vm.numCols; i++ {
			if vm.resultSchema.GetNonPKCols().GetByStoredIndex(i).Generated != "" {
				continue
			}
			if d, err := differs(i); err != nil || d {
				return d, err
			}
		}
		return false, nil
	}
	for _, tag := range row.tags {
		i, ok := vm.resultSchema.GetNonPKCols().StoredIndexByTag(tag)
		if !ok {
			// The merge drops the column. It differs if only one side dropped it.
			_, leftHas := vm.leftSchema.GetNonPKCols().StoredIndexByTag(tag)
			_, rightHas := vm.rightSchema.GetNonPKCols().StoredIndexByTag(tag)
			if leftHas != rightHas {
				return true, nil
			}
			continue
		}
		if d, err := differs(i); err != nil || d {
			return d, err
		}
	}
	return false, nil
}

// mergeSide is the left, right or base side of a valueMerger's merge.
type mergeSide int

const (
	sideLeft mergeSide = iota
	sideRight
	sideBase
)

// mergedCell returns column |i| of the merged schema from |row|, a row of |side|, converted to its type in the merged
// schema. A column missing from |side|'s schema is NULL.
func (m *valueMerger) mergedCell(ctx context.Context, side mergeSide, row val.Tuple, i int) (interface{}, error) {
	vd, mapping := m.leftVD, m.leftMapping
	switch side {
	case sideRight:
		vd, mapping = m.rightVD, m.rightMapping
	case sideBase:
		vd, mapping = m.baseVD, m.baseMapping
	}
	if mapping[i] == -1 {
		return nil, nil
	}
	return convert(ctx, vd, m.mergedColumnType(i), mapping[i], row, m.ns)
}

// cellsEqual reports whether row |a| of |aSide| and row |b| of |bSide| hold the same value in column |i| of the merged
// schema.
func (m *valueMerger) cellsEqual(ctx context.Context, i int, aSide mergeSide, a val.Tuple, bSide mergeSide, b val.Tuple) (bool, error) {
	av, err := m.mergedCell(ctx, aSide, a, i)
	if err != nil {
		return false, err
	}
	bv, err := m.mergedCell(ctx, bSide, b, i)
	if err != nil {
		return false, err
	}
	cmp, err := m.mergedColumnType(i).Compare(ctx, av, bv)
	return cmp == 0, err
}

func (m *valueMerger) mergedColumnType(i int) sql.Type {
	return m.resultSchema.GetNonPKCols().GetByStoredIndex(i).TypeInfo.ToSqlType()
}

// treeRowMergePolicy adapts the caller's policy to the storage layer's
// callback, supplying the table, the merged value descriptor and the node
// store. Returns nil when no policy is installed.
func (tm *TableMerger) treeRowMergePolicy(mergedSch schema.Schema) tree.RowMergePolicy {
	if tm.rowMergePolicy == nil {
		return nil
	}
	policy, tblName, ns := tm.rowMergePolicy, tm.name, tm.ns
	valDesc := mergedSch.GetValueDescriptor(ns)
	return func(ctx *sql.Context, left, right, base val.Tuple) (val.Tuple, tree.RowMergeStatus, error) {
		return policy(ctx, RowMergeInput{
			Table:     tblName,
			Base:      base,
			Left:      left,
			Right:     right,
			ValueDesc: valDesc,
			NodeStore: ns,
		})
	}
}

func threeWayDiffer(
	ctx context.Context,
	tm *TableMerger,
	valueMerger *valueMerger,
	diffInfo tree.ThreeWayDiffInfo,
	rowPolicy tree.RowMergePolicy,
) (*tree.ThreeWayDiffer[val.Tuple, *val.TupleDesc], error) {
	lr, err := tm.leftTbl.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	leftRows, err := durable.ProllyMapFromIndex(lr)
	if err != nil {
		return nil, err
	}

	rr, err := tm.rightTbl.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	rightRows, err := durable.ProllyMapFromIndex(rr)
	if err != nil {
		return nil, err
	}
	ar, err := tm.ancTbl.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	ancRows, err := durable.ProllyMapFromIndex(ar)
	if err != nil {
		return nil, err
	}

	return tree.NewThreeWayDiffer(
		ctx,
		leftRows.NodeStore(),
		leftRows.Tuples(),
		rightRows.Tuples(),
		ancRows.Tuples(),
		valueMerger.TryMerge,
		rowPolicy,
		valueMerger.keyless,
		diffInfo,
		leftRows.Tuples().Order,
	)
}

// checkValidator is responsible for inspecting three-way diff events, running any check constraint expressions
// that need to be reevaluated, and reporting any check constraint violations.
type checkValidator struct {
	checkExpressions map[string]sql.Expression
	valueMerger      *valueMerger
	tableMerger      *TableMerger
	sch              schema.Schema
	edits            *prolly.ArtifactsEditor
	srcHash          hash.Hash
	// leftDefaults and rightDefaults hold the resolved default/generated column expressions for
	// remapping a left-side or right-side value tuple into the final schema, in the order of the
	// final schema's stored columns.
	leftDefaults  []sql.Expression
	rightDefaults []sql.Expression
	// leftMatchesFinal and rightMatchesFinal are true when a left- or right-side value tuple is
	// already a valid final-schema value tuple (identity column mapping and an identical value
	// descriptor, including storage encodings). In that common case we can validate the tuple
	// directly and skip the decode/re-encode remap entirely.
	leftMatchesFinal  bool
	rightMatchesFinal bool
	// virtualColumns are the final schema's virtual generated columns, in schema order. Rows are stored without
	// them, so they must be computed before a check constraint that references them can be evaluated.
	virtualColumns []virtualColumn
}

type virtualColumn struct {
	col  schema.Column
	expr sql.Expression
}

// newCheckValidator creates a new checkValidator, ready to validate diff events. |tm| provides the overall information
// about the table being merged, |vm| provides the details on how the value tuples are being merged between the ancestor,
// right and left sides of the merge, |sch| provides the final schema of the merge, and |edits| is used to write
// constraint validation artifacts.
func newCheckValidator(ctx *sql.Context, tm *TableMerger, vm *valueMerger, sch schema.Schema, edits *prolly.ArtifactsEditor) (checkValidator, error) {
	checkExpressions := make(map[string]sql.Expression)

	checks := sch.Checks()
	for _, check := range checks.AllChecks() {
		if !check.Enforced() {
			continue
		}

		expr, err := expranalysis.ResolveCheckExpression(ctx, tm.name.Name, sch, check.Expression())
		if err != nil {
			return checkValidator{}, err
		}
		checkExpressions[check.Name()] = expr
	}

	srcHash, err := tm.rightSrc.HashOf()
	if err != nil {
		return checkValidator{}, err
	}

	var virtualColumns []virtualColumn
	if len(checkExpressions) > 0 {
		virtualColumns, err = resolveVirtualColumns(ctx, tm.name.Name, sch)
		if err != nil {
			return checkValidator{}, err
		}
	}

	// Precompute the default/generated column expressions used to remap a left- or right-side
	// value tuple into the final schema when validating a diff.
	leftDefaults, err := resolveDefaults(ctx, tm.name.Name, sch, tm.leftSch)
	if err != nil {
		return checkValidator{}, err
	}
	rightDefaults, err := resolveDefaults(ctx, tm.name.Name, sch, tm.rightSch)
	if err != nil {
		return checkValidator{}, err
	}

	// A side's value tuple can be validated directly (no remap) when its column mapping is the
	// identity and its value descriptor -- including per-column storage encodings -- is identical
	// to the final schema's. This is the common case (no schema change on that side) and lets us
	// avoid an expensive per-row decode/re-encode.
	finalValueDesc := sch.GetValueDescriptor(tm.ns)
	leftMatchesFinal := vm.leftMapping.IsIdentityMapping() && tm.leftSch.GetValueDescriptor(tm.ns).Equals(finalValueDesc)
	rightMatchesFinal := vm.rightMapping.IsIdentityMapping() && tm.rightSch.GetValueDescriptor(tm.ns).Equals(finalValueDesc)

	return checkValidator{
		checkExpressions:  checkExpressions,
		valueMerger:       vm,
		tableMerger:       tm,
		sch:               sch,
		edits:             edits,
		srcHash:           srcHash,
		leftDefaults:      leftDefaults,
		rightDefaults:     rightDefaults,
		leftMatchesFinal:  leftMatchesFinal,
		rightMatchesFinal: rightMatchesFinal,
		virtualColumns:    virtualColumns,
	}, nil
}

// resolveVirtualColumns returns the virtual generated columns of |sch| with their expressions, resolved against a row
// of all of |sch|'s columns.
func resolveVirtualColumns(ctx *sql.Context, tableName string, sch schema.Schema) ([]virtualColumn, error) {
	var virtualColumns []schema.Column
	for _, col := range sch.GetAllCols().GetColumns() {
		if col.Virtual && col.Generated != "" {
			virtualColumns = append(virtualColumns, col)
		}
	}
	if len(virtualColumns) == 0 {
		return nil, nil
	}

	resolvedSchema, err := expranalysis.ResolveSchema(ctx, tableName, sch)
	if err != nil {
		return nil, err
	}
	resolvedColumns := make([]virtualColumn, 0, len(virtualColumns))
	for _, col := range virtualColumns {
		resolvedIdx := resolvedSchema.IndexOfColName(col.Name)
		if resolvedIdx < 0 || resolvedSchema[resolvedIdx].Generated == nil {
			return nil, fmt.Errorf("unable to resolve generated expression of virtual column %s", col.Name)
		}
		resolvedColumns = append(resolvedColumns, virtualColumn{col: col, expr: resolvedSchema[resolvedIdx].Generated})
	}
	return resolvedColumns, nil
}

// validateDiff inspects the three-way diff event |diff| and evaluates any check constraint expressions that need to
// be rechecked after the merge. If any check constraint violations are detected, the violation count is returned as
// the first return parameter and the violations are also written to the artifact editor passed in on creation.
func (cv checkValidator) validateDiff(ctx *sql.Context, diff tree.ThreeWayDiff) (int, error) {
	conflictCount := 0

	if len(cv.checkExpressions) == 0 {
		return 0, nil
	}

	var valueTuple val.Tuple
	var valueDesc *val.TupleDesc
	switch diff.Op {
	case tree.DiffOpLeftDelete, tree.DiffOpRightDelete, tree.DiffOpConvergentDelete, tree.DiffOpDivergentDeleteResolved:
		// no need to validate check constraints for deletes
		return 0, nil
	case tree.DiffOpDivergentDeleteConflict, tree.DiffOpDivergentModifyConflict:
		// Don't bother validating divergent conflicts, just let them get reported as conflicts
		return 0, nil
	case tree.DiffOpLeftAdd, tree.DiffOpLeftModify:
		valueTuple = diff.Left
		valueDesc = cv.tableMerger.leftSch.GetValueDescriptor(cv.tableMerger.ns)
	case tree.DiffOpRightAdd, tree.DiffOpRightModify:
		valueTuple = diff.Right
		valueDesc = cv.tableMerger.rightSch.GetValueDescriptor(cv.tableMerger.ns)
	case tree.DiffOpConvergentAdd, tree.DiffOpConvergentModify:
		// both sides made the same change, just take the left
		valueTuple = diff.Left
		valueDesc = cv.tableMerger.leftSch.GetValueDescriptor(cv.tableMerger.ns)
	case tree.DiffOpDivergentModifyResolved:
		// the merged value is already encoded in the final schema
		valueTuple = diff.Merged
		valueDesc = cv.tableMerger.leftSch.GetValueDescriptor(cv.tableMerger.ns)
	}

	// Remap the value into the final schema before checking. We skip keyless tables, since
	// their value tuples require different mapping logic and we don't currently support merges
	// to keyless tables that contain schema changes anyway.
	//
	// When the diff's source side is already a valid final-schema tuple (identity mapping and an
	// identical value descriptor), we validate it directly -- the common case. Otherwise we must
	// remap, reading the value with the encoding of the side it came from:
	// remapTupleWithColumnDefaults decodes |valueTuple| with |valueDesc| (the source side's
	// descriptor) and re-encodes into the final schema's descriptor. This matters when a column's
	// storage encoding differs between the diff's source side and the final schema -- e.g. a
	// TEXT/JSON column stored adaptively on one branch and non-adaptively on the other -- since
	// decoding the raw source bytes with the final schema's descriptor would misread them.
	newTuple := valueTuple
	if !cv.valueMerger.keyless {
		var err error
		switch diff.Op {
		case tree.DiffOpRightAdd, tree.DiffOpRightModify:
			if !cv.rightMatchesFinal {
				newTuple, err = remapTupleWithColumnDefaults(ctx, diff.Key, valueTuple, valueDesc,
					cv.valueMerger.rightMapping, cv.tableMerger, cv.tableMerger.rightSch, cv.sch,
					cv.rightDefaults, cv.valueMerger.syncPool, true)
			}
		case tree.DiffOpLeftAdd, tree.DiffOpLeftModify:
			if !cv.leftMatchesFinal {
				newTuple, err = remapTupleWithColumnDefaults(ctx, diff.Key, valueTuple, valueDesc,
					cv.valueMerger.leftMapping, cv.tableMerger, cv.tableMerger.leftSch, cv.sch,
					cv.leftDefaults, cv.valueMerger.syncPool, false)
			}
		}
		if err != nil {
			return 0, err
		}
	}

	row, err := index.BuildRow(ctx, diff.Key, newTuple, cv.sch, cv.valueMerger.ns)
	if err != nil {
		return 0, err
	}
	for _, vc := range cv.virtualColumns {
		if _, err = evalColumnExpression(ctx, vc.expr, vc.col, row, cv.sch, cv.tableMerger.name.Name); err != nil {
			return 0, err
		}
	}

	for checkName, checkExpression := range cv.checkExpressions {
		result, err := checkExpression.Eval(ctx, row)
		if err != nil {
			return 0, err
		}

		// MySQL treats NULL as TRUE for a check constraint
		if result == nil {
			result = true
		}

		// Coerce into a boolean; technically, this shouldn't be
		// necessary, since check constraint expressions should always
		// be of a boolean type, but Dolt has allowed this previously.
		// https://github.com/dolthub/dolt/issues/6411
		booleanResult, err := sql.ConvertToBool(ctx, result)
		if err != nil {
			return 0, fmt.Errorf("unable to convert check constraint expression (%s) into boolean value: %v", checkName, err.Error())
		}

		if booleanResult {
			// If a check constraint returns TRUE (or NULL), then the check constraint is fulfilled
			// https://dev.mysql.com/doc/refman/8.0/en/create-table-check-constraints.html
			continue
		} else {
			if cv.tableMerger.recordViolations {
				conflictCount++
				meta, err := newCheckCVMeta(cv.sch, checkName)
				if err != nil {
					return 0, err
				}
				if err = cv.insertArtifact(ctx, diff.Key, newTuple, meta); err != nil {
					return conflictCount, err
				}
			}
		}
	}

	return conflictCount, nil
}

// insertArtifact records a check constraint violation, as described by |meta|, for the row with the specified
// |key| and |value|.
func (cv checkValidator) insertArtifact(ctx context.Context, key, value val.Tuple, meta CheckCVMeta) error {
	vinfo, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	cvm := prolly.ConstraintViolationMeta{VInfo: vinfo, Value: value}
	return cv.edits.ReplaceConstraintViolation(ctx, key, cv.srcHash, prolly.ArtifactTypeChkConsViol, cvm)
}

// uniqValidator checks whether new additions from the merge-right
// duplicate secondary index entries.
type uniqValidator struct {
	src         doltdb.Rootish
	srcHash     hash.Hash
	edits       *prolly.ArtifactsEditor
	indexes     []uniqIndex
	valueMerger *valueMerger
	tm          *TableMerger
	// pri maps rows to the merged schema as they are written to the merged primary index, so that the unique indexes
	// are checked against the rows the merge produces.
	pri *primaryMerger
	// leftRows are the rows of the left side of the merge, whose entries the unique indexes start with.
	leftRows prolly.Map
}

func newUniqValidator(ctx *sql.Context, sch schema.Schema, tm *TableMerger, vm *valueMerger, pri *primaryMerger, edits *prolly.ArtifactsEditor) (uniqValidator, error) {
	srcHash, err := tm.rightSrc.HashOf()
	if err != nil {
		return uniqValidator{}, err
	}

	uv := uniqValidator{
		src:         tm.rightSrc,
		srcHash:     srcHash,
		edits:       edits,
		valueMerger: vm,
		tm:          tm,
		pri:         pri,
	}

	rows, err := tm.leftTbl.GetRowData(ctx)
	if err != nil {
		return uniqValidator{}, err
	}
	clustered, err := durable.ProllyMapFromIndex(rows)
	if err != nil {
		return uniqValidator{}, err
	}
	uv.leftRows = clustered

	indexes, err := tm.leftTbl.GetIndexSet(ctx)
	if err != nil {
		return uniqValidator{}, err
	}

	for _, def := range sch.Indexes().AllIndexes() {
		if !def.IsUnique() {
			continue
		}

		leftDef := tm.leftSch.Indexes().GetByName(def.Name())
		if leftDef == nil || !leftDef.Equals(def) {
			// mergeProllySecondaryIndexes rebuilds it from the final merged table and
			// records any violations there.
			continue
		}

		idx, err := indexes.GetIndex(ctx, sch, nil, def.Name())
		if err != nil {
			return uniqValidator{}, err
		}
		secondary, err := durable.ProllyMapFromIndex(idx)
		if err != nil {
			return uniqValidator{}, err
		}

		u, err := newUniqIndex(ctx, sch, tm.name.Name, def, clustered, secondary)
		if err != nil {
			return uniqValidator{}, err
		}
		uv.indexes = append(uv.indexes, u)
	}
	return uv, nil
}

// validateDiff processes |diff| and checks for any unique constraint violations that need to be updated. The number
// of violations recorded along with any error encountered is returned. Processing |diff| may resolve existing unique
// constraint violations, in which case the violations returned may be a negative number.
func (uv uniqValidator) validateDiff(ctx *sql.Context, diff tree.ThreeWayDiff) (violations int, err error) {
	// |value| is the row as the merge writes it, and |prevValue| is the row it replaces in the unique indexes, if any.
	var value, prevValue val.Tuple
	switch diff.Op {
	case tree.DiffOpRightAdd, tree.DiffOpRightModify:
		// The right side's row is mapped to the merged schema as the primary index merge maps it, so that columns the
		// right side lacks take their defaults, which may decide whether the row is in a partial index.
		value, err = uv.rightValue(ctx, diff.Key, diff.Right)
		if err != nil {
			return 0, err
		}
		if diff.Op == tree.DiffOpRightModify {
			prevValue, err = uv.leftRow(ctx, diff.Key)
			if err != nil {
				return 0, err
			}
		}
	case tree.DiffOpLeftAdd, tree.DiffOpLeftModify:
		value, err = uv.leftValue(ctx, diff.Key, diff.Left)
		if err != nil {
			return 0, err
		}
	case tree.DiffOpRightDelete:
		// If we see a row deletion event from the right side, we grab the original/base value so that we can update our
		// local copy of the secondary index.
		value = diff.Base
	case tree.DiffOpDivergentModifyResolved:
		value = diff.Merged
		prevValue, err = uv.leftRow(ctx, diff.Key)
		if err != nil {
			return 0, err
		}
	default:
		return
	}

	// A modified row leaves its previous entries in the unique indexes, which no later row may collide with, e.g. when
	// the row moves out of a partial index and another row then takes its place.
	if prevValue != nil {
		for _, idx := range uv.indexes {
			err = idx.removeRow(ctx, diff.Key, prevValue)
			if err != nil {
				return 0, err
			}
		}
	}

	// For a row deletion... we need to remove any unique constraint violations that were previously recorded for
	// this row.
	if diff.Op == tree.DiffOpRightDelete {
		// First update the unique indexes to remove this row.
		for _, idx := range uv.indexes {
			err := idx.removeRow(ctx, diff.Key, value)
			if err != nil {
				return violations, err
			}
		}

		// Then clear any unique constraint violation artifacts for this row. If there is only one unique constraint
		// violation artifact left, it will also be cleared by this function (since unique constraint violations
		// must always occur with at least two rows reported).
		return uv.clearArtifact(ctx, diff.Key, diff.Base)
	}

	if uv.tm.recordViolations {
		for _, idx := range uv.indexes {
			err = idx.findCollisions(ctx, diff.Key, value, func(k, v val.Tuple) error {
				violations++
				return uv.insertArtifact(ctx, k, v, idx.meta)
			})
			if err != nil {
				break
			}
		}
	}

	// After detecting any unique constraint violations, we need to update our indexes with the updated row
	if diff.Op != tree.DiffOpRightDelete {
		for _, idx := range uv.indexes {
			err := idx.insertRow(ctx, diff.Key, value)
			if err != nil {
				return violations, err
			}

			err = idx.clustered.Put(ctx, diff.Key, value)
			if err != nil {
				return violations, err
			}
		}
	}

	return violations, err
}

// rightValue returns the right side's row |key|, |value| mapped to the merged schema. Rows that violate NOT NULL
// constraints are mapped too, since the null validator reports them after the unique indexes are checked.
func (uv uniqValidator) rightValue(ctx *sql.Context, key, value val.Tuple) (val.Tuple, error) {
	if uv.valueMerger.keyless {
		return value, nil
	}
	return uv.pri.rightValue(ctx, key, value, uv.tm.rightSch, true)
}

// leftValue returns the left side's row |key|, |value| mapped to the merged schema, as rightValue does.
func (uv uniqValidator) leftValue(ctx *sql.Context, key, value val.Tuple) (val.Tuple, error) {
	if uv.valueMerger.keyless {
		return value, nil
	}
	return uv.pri.leftValue(ctx, key, value, uv.tm.leftSch, true)
}

// leftRow returns the left side's row for |key|, mapped to the merged schema, or nil if the left side has no such
// row.
func (uv uniqValidator) leftRow(ctx *sql.Context, key val.Tuple) (val.Tuple, error) {
	var value val.Tuple
	err := uv.leftRows.Get(ctx, key, func(_, v val.Tuple) error {
		value = v
		return nil
	})
	if err != nil || value == nil {
		return nil, err
	}
	return uv.leftValue(ctx, key, value)
}

// deleteArtifact deletes all unique constraint violation artifacts for the row identified by |key| and returns whether
// at least one was deleted.
func (uv uniqValidator) deleteArtifact(ctx context.Context, key val.Tuple) (bool, error) {
	n, err := uv.edits.DeleteConstraintViolationsForRow(ctx, key, prolly.ArtifactTypeUniqueKeyViol)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// clearArtifactsForValue deletes the unique constraint violation artifact for the row identified by |key| and |value|
// and then checks to see if only one unique constraint violation artifact remains, and if so, deletes it as well,
// since only a single row remaining for a unique constraint violation means that the violation has been fully
// resolved and no other rows conflict with that unique value.
func (uv uniqValidator) clearArtifact(ctx *sql.Context, key val.Tuple, prevValue val.Tuple) (int, error) {
	deleted, err := uv.deleteArtifact(ctx, key)
	if err != nil || !deleted {
		return 0, err
	}

	// Start the violation count at -1 to represent the artifact above that we just removed
	violationCount := -1

	for _, idx := range uv.indexes {
		// TODO: Test with multiple unique indexes and constraint violations on different values
		//       Multiple unique indexes won't work yet: https://github.com/dolthub/dolt/issues/6329
		err := idx.findCollisions(ctx, key, prevValue, func(k, v val.Tuple) error {
			deleted, err := uv.deleteArtifact(ctx, k)
			if err != nil || !deleted {
				return err
			}
			violationCount = violationCount - 1
			return nil
		})
		if err != nil {
			break
		}
	}

	return violationCount, nil
}

func (uv uniqValidator) insertArtifact(ctx context.Context, key, value val.Tuple, meta UniqCVMeta) error {
	vinfo, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	cvm := prolly.ConstraintViolationMeta{VInfo: vinfo, Value: value}
	return uv.edits.ReplaceConstraintViolation(ctx, key, uv.srcHash, prolly.ArtifactTypeUniqueKeyViol, cvm)
}

type uniqIndex struct {
	def              schema.Index
	sch              schema.Schema
	secondary        *prolly.MutableMap
	clustered        *prolly.MutableMap
	prefixDesc       *val.TupleDesc
	clusteredKeyDesc *val.TupleDesc
	meta             UniqCVMeta
	secondaryBld     index.SecondaryKeyBuilder
	clusteredBld     index.ClusteredKeyBuilder
	// predicate is the predicate of a partial index, resolved against |sch|. Rows that don't satisfy it are not in
	// the index and can't collide with other rows.
	predicate sql.Expression
}

func newUniqIndex(ctx *sql.Context, sch schema.Schema, tableName string, def schema.Index, clustered, secondary prolly.Map) (uniqIndex, error) {
	meta, err := makeUniqViolMeta(sch, def)
	if err != nil {
		return uniqIndex{}, err
	}

	p := clustered.Pool()

	prefixDesc := secondary.KeyDesc().PrefixDesc(def.Count())
	secondaryBld, err := index.NewSecondaryKeyBuilder(ctx, tableName, sch, def, secondary.KeyDesc(), p, secondary.NodeStore())
	if err != nil {
		return uniqIndex{}, err
	}

	clusteredBld := index.NewClusteredKeyBuilder(def, sch, clustered.KeyDesc(), p, clustered.NodeStore())

	predicate, err := expranalysis.ResolveIndexPredicate(ctx, tableName, sch, def)
	if err != nil {
		return uniqIndex{}, err
	}

	return uniqIndex{
		def:              def,
		sch:              sch,
		secondary:        secondary.Mutate(),
		clustered:        clustered.Mutate(),
		clusteredKeyDesc: clustered.KeyDesc(),
		meta:             meta,
		prefixDesc:       prefixDesc,
		secondaryBld:     secondaryBld,
		clusteredBld:     clusteredBld,
		predicate:        predicate,
	}, nil
}

type collisionFn func(key, value val.Tuple) error

// matchesPredicate returns whether the row |key|, |value| belongs in this index.
func (idx uniqIndex) matchesPredicate(ctx *sql.Context, key, value val.Tuple) (bool, error) {
	return index.TupleMatchesPredicate(ctx, idx.predicate, key, value, idx.sch, idx.secondary.NodeStore())
}

func (idx uniqIndex) insertRow(ctx *sql.Context, key, value val.Tuple) error {
	matches, err := idx.matchesPredicate(ctx, key, value)
	if err != nil || !matches {
		return err
	}

	secondaryIndexKey, err := idx.secondaryBld.SecondaryKeyFromRow(ctx, key, value)
	if err != nil {
		return err
	}

	// secondary indexes only use their key tuple
	return idx.secondary.Put(ctx, secondaryIndexKey, val.EmptyTuple)
}

func (idx uniqIndex) removeRow(ctx *sql.Context, key, value val.Tuple) error {
	secondaryIndexKey, err := idx.secondaryBld.SecondaryKeyFromRow(ctx, key, value)
	if err != nil {
		return err
	}

	err = idx.secondary.Delete(ctx, secondaryIndexKey)
	if err != nil {
		return err
	}

	clusteredIndexKey, err := idx.clusteredBld.ClusteredKeyFromIndexKey(ctx, secondaryIndexKey)
	if err != nil {
		return err
	}
	return idx.clustered.Delete(ctx, clusteredIndexKey)
}

// findCollisions searches this unique index to find any rows that have the same values as |value| for the columns
// included in the unique constraint. For any matching row, the specified callback, |cb|, is invoked with the key
// and value for the primary index, representing the conflicting row identified from the unique index.
func (idx uniqIndex) findCollisions(ctx *sql.Context, key, value val.Tuple, cb collisionFn) error {
	matches, err := idx.matchesPredicate(ctx, key, value)
	if err != nil || !matches {
		return err
	}

	indexKey, err := idx.secondaryBld.SecondaryKeyFromRow(ctx, key, value)
	if err != nil {
		return err
	}

	if !idx.def.NullsNotDistinct() && idx.prefixDesc.HasNulls(indexKey) {
		return nil // NULLs cannot cause unique violations, unless the index treats them as equal
	}

	// This code uses the secondary index to iterate over all rows (key/value pairs) that have the same prefix.
	// The prefix here is all the value columns this index is set up to track
	collisions := make([]val.Tuple, 0)
	err = idx.secondary.GetPrefix(ctx, indexKey, idx.prefixDesc, func(k, _ val.Tuple) (err error) {
		if k != nil {
			collisions = append(collisions, k)
		}
		return
	})
	if err != nil || len(collisions) == 0 {
		return err
	}

	collisionDetected := false
	for _, collision := range collisions {
		// Next find the key in the primary (aka clustered) index
		clusteredKey, err := idx.clusteredBld.ClusteredKeyFromIndexKey(ctx, collision)
		if err != nil {
			return err
		}
		if bytes.Equal(key, clusteredKey) {
			continue // collided with ourselves
		}

		// |prefix| was non-unique, find the clustered index row that
		// collided with row(|key|, |value|) and pass both to |cb|
		err = idx.clustered.Get(ctx, clusteredKey, func(k val.Tuple, v val.Tuple) error {
			if k == nil {
				s := idx.clusteredKeyDesc.Format(ctx, clusteredKey)
				return errors.New("failed to find key: " + s)
			}
			collisionDetected = true
			return cb(k, v)
		})
		if err != nil {
			return err
		}
	}
	if collisionDetected {
		return cb(key, value)
	} else {
		return nil
	}
}

// nullValidator enforces NOT NULL constraints on merge
type nullValidator struct {
	table string
	// final is the merge result schema
	final schema.Schema
	// leftMap and rightMap map value tuples to |final|
	leftMap, rightMap val.OrdinalMapping
	// edits is the artifacts maps editor
	artEditor *prolly.ArtifactsEditor
	// patchBuffer is used to record rows which must be deleted because they contain violations
	patchBuffer tree.PatchBuffer
	// secEditors are the secondary index editors
	secEditors []MutableSecondaryIdx
	// theirRootish is the hash.Hash of the right-side revision
	theirRootish hash.Hash
	// ourRootish is the hash.Hash of the left-side revision
	ourRootish hash.Hash
}

func newNullValidator(
	ctx context.Context,
	final schema.Schema,
	tm *TableMerger,
	vm *valueMerger,
	artEditor *prolly.ArtifactsEditor,
	patchBuffer tree.PatchBuffer,
	secEditors []MutableSecondaryIdx,
) (nullValidator, error) {
	theirRootish, err := tm.rightSrc.HashOf()
	if err != nil {
		return nullValidator{}, err
	}
	ourRootish, err := tm.rightSrc.HashOf()
	if err != nil {
		return nullValidator{}, err
	}
	return nullValidator{
		table:        tm.name.Name,
		final:        final,
		leftMap:      vm.leftMapping,
		rightMap:     vm.rightMapping,
		artEditor:    artEditor,
		patchBuffer:  patchBuffer,
		secEditors:   secEditors,
		theirRootish: theirRootish,
		ourRootish:   ourRootish,
	}, nil
}

func (nv nullValidator) validateDiff(ctx *sql.Context, diff tree.ThreeWayDiff) (count int, err error) {
	switch diff.Op {
	case tree.DiffOpRightAdd, tree.DiffOpRightModify:
		var violations []string
		for to, from := range nv.rightMap {
			col := nv.final.GetNonPKCols().GetByStoredIndex(to)
			if col.IsNullable() {
				continue
			}
			if from < 0 {
				// non-nullable column in |nv.final| does not exist
				// on the right side of the merge, check if it will
				// be populated with a default value
				if col.Default == "" {
					violations = append(violations, col.Name)
				}
			} else {
				if diff.Right.FieldIsNull(from) {
					violations = append(violations, col.Name)
				}
			}
		}
		// for right-side NULL violations, we insert a constraint violation and
		// set |count| > 0 to signal to the caller that |diff| should not be applied
		if len(violations) > 0 {
			var meta prolly.ConstraintViolationMeta
			if meta, err = newNotNullViolationMeta(violations, diff.Right); err != nil {
				return 0, err
			}
			err = nv.artEditor.ReplaceConstraintViolation(ctx, diff.Key, nv.theirRootish, prolly.ArtifactTypeNullViol, meta)
			if err != nil {
				return 0, err
			}
		}
		count = len(violations)
		return

	case tree.DiffOpLeftAdd, tree.DiffOpLeftModify:
		var violations []string
		for to, from := range nv.leftMap {
			col := nv.final.GetNonPKCols().GetByStoredIndex(to)
			if col.IsNullable() {
				continue
			}
			if from < 0 {
				// non-nullable column in |nv.final| does not exist
				// on the left side of the merge, check if it will
				// be populated with a default value
				if col.Default == "" {
					violations = append(violations, col.Name)
				}
			} else {
				if diff.Left.FieldIsNull(from) {
					violations = append(violations, col.Name)
				}
			}
		}
		// for left-side NULL violations, we insert a constraint violation and
		// then must explicitly remove this row from all left-side indexes
		if len(violations) > 0 {
			var meta prolly.ConstraintViolationMeta
			if meta, err = newNotNullViolationMeta(violations, diff.Left); err != nil {
				return 0, err
			}
			err = nv.artEditor.ReplaceConstraintViolation(ctx, diff.Key, nv.ourRootish, prolly.ArtifactTypeNullViol, meta)
			if err != nil {
				return 0, err
			}
			err = nv.patchBuffer.SendKV(ctx, tree.Item(diff.Key), nil)
			if err != nil {
				return 0, err
			}
			for _, editor := range nv.secEditors {
				if err = editor.DeleteEntry(ctx, diff.Key, diff.Left); err != nil {
					return 0, err
				}
			}
		}
		count = len(violations)
		return
	case tree.DiffOpDivergentModifyResolved:
		var violations []string
		for to, _ := range nv.leftMap {
			col := nv.final.GetNonPKCols().GetByStoredIndex(to)
			if !col.IsNullable() && diff.Merged.FieldIsNull(to) {
				violations = append(violations, col.Name)
			}
		}
		// for merged NULL violations, we insert a constraint violation and
		// then must explicitly remove this row from all left-side indexes
		if len(violations) > 0 {
			var meta prolly.ConstraintViolationMeta
			if meta, err = newNotNullViolationMeta(violations, diff.Merged); err != nil {
				return 0, err
			}
			err = nv.artEditor.ReplaceConstraintViolation(ctx, diff.Key, nv.ourRootish, prolly.ArtifactTypeNullViol, meta)
			if err != nil {
				return 0, err
			}
			err = nv.patchBuffer.SendKV(ctx, tree.Item(diff.Key), nil)
			if err != nil {
				return 0, err
			}
			for _, editor := range nv.secEditors {
				if err = editor.DeleteEntry(ctx, diff.Key, diff.Left); err != nil {
					return 0, err
				}
			}
		}
		count = len(violations)
		return
	}
	return
}

// conflictMerger processing primary key diffs
// with conflict types into artifact table writes.
type conflictMerger struct {
	ae           *prolly.ArtifactsEditor
	rightRootish hash.Hash
	// baseAddr is the address of a base that only the conflicts keep reachable, or empty.
	baseAddr hash.Hash
	meta     []byte
}

func newConflictMerger(ctx context.Context, tm *TableMerger, ae *prolly.ArtifactsEditor) (*conflictMerger, error) {
	has, err := tm.leftTbl.HasConflicts(ctx)
	if err != nil {
		return nil, err
	}
	if has {
		a, l, r, err := tm.leftTbl.GetConflictSchemas(ctx, tm.name)
		if err != nil {
			return nil, err
		}

		equal := schema.ColCollsAreEqual(a.GetAllCols(), tm.ancSch.GetAllCols()) &&
			schema.ColCollsAreEqual(l.GetAllCols(), tm.leftSch.GetAllCols()) &&
			schema.ColCollsAreEqual(r.GetAllCols(), tm.rightSch.GetAllCols())
		if !equal {
			return nil, ErrConflictsIncompatible
		}
	}

	rightHash, err := tm.rightSrc.HashOf()
	if err != nil {
		return nil, err
	}

	baseHash, err := tm.ancestorSrc.HashOf()
	if err != nil {
		return nil, err
	}

	m := prolly.ConflictMetadata{
		BaseRootIsh: baseHash,
	}
	// A rekeyed merge base is a dangling commit, so the conflicts keep it reachable by its address.
	var baseAddr hash.Hash
	switch base := tm.ancestorSrc.(type) {
	case virtualMergeBase:
		m.MergeBases = base.mergeBases
	case rekeyedMergeBase:
		baseAddr = baseHash
		m.RekeyedFrom = base.from
		m.MergeBases = base.mergeBases
	}
	meta, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}

	return &conflictMerger{
		meta:         meta,
		rightRootish: rightHash,
		baseAddr:     baseAddr,
		ae:           ae,
	}, nil
}

func (m *conflictMerger) merge(ctx context.Context, diff tree.ThreeWayDiff, _ schema.Schema) error {
	switch diff.Op {
	case tree.DiffOpDivergentModifyConflict, tree.DiffOpDivergentDeleteConflict,
		tree.DiffOpConvergentAdd, tree.DiffOpConvergentModify, tree.DiffOpConvergentDelete:
	default:
		return fmt.Errorf("invalid conflict type: %s", diff.Op)
	}
	return m.ae.AddConflict(ctx, diff.Key, m.rightRootish, m.meta, m.baseAddr)
}

func (m *conflictMerger) finalize(ctx context.Context) (durable.ArtifactIndex, error) {
	am, err := m.ae.Flush(ctx)
	if err != nil {
		return nil, err
	}
	return durable.ArtifactIndexFromProllyMap(am), nil
}

// primaryMerger translates three-way diffs
// on the primary index into merge-left updates.
type primaryMerger struct {
	patchBuffer tree.PatchBuffer
	valueMerger *valueMerger
	tableMerger *TableMerger
	finalSch    schema.Schema
	mergeInfo   MergeInfo
	defaults    []sql.Expression
	// rightDefaults are the default expressions for rows from the right side of the merge, resolved on first use.
	rightDefaults *[]sql.Expression
}

func newPrimaryMerger(patchBuffer tree.PatchBuffer, tableMerger *TableMerger, valueMerger *valueMerger, finalSch schema.Schema, mergeInfo MergeInfo, defaults []sql.Expression) (*primaryMerger, error) {
	return &primaryMerger{
		patchBuffer: patchBuffer,
		valueMerger: valueMerger,
		tableMerger: tableMerger,
		finalSch:    finalSch,
		mergeInfo:   mergeInfo,
		defaults:    defaults,
	}, nil
}

// merge applies the specified |diff| to the primary index of this primaryMerger. The given |sourceSch|
// specifies the schema of the source of the diff, which is used to map the diff to the post-merge
// schema. |sourceSch| may be nil when no mapping from the source schema is needed (i.e. DiffOpRightDelete,
// and DiffOpDivergentModifyResolved).
func (m *primaryMerger) merge(ctx *sql.Context, diff tree.ThreeWayDiff, sourceSch schema.Schema) error {
	switch diff.Op {
	case tree.DiffOpRightAdd, tree.DiffOpRightModify:
		if sourceSch == nil {
			return fmt.Errorf("no source schema specified to map right-side changes to merged schema")
		}

		newTupleValue, err := m.rightValue(ctx, diff.Key, diff.Right, sourceSch, false)
		if err != nil {
			return err
		}
		return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), tree.Item(newTupleValue))
	case tree.DiffOpRightDelete:
		return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), nil)
	case tree.DiffOpDivergentDeleteResolved:
		// WARNING: In theory, we should only have to call MutableMap::Delete if the key is actually being deleted
		// from the left branch. However, because of https://github.com/dolthub/dolt/issues/7192,
		// if the left side of the merge is an empty table and we don't attempt to modify the map,
		// the table will have an unexpected root hash.
		return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), nil)
	case tree.DiffOpDivergentModifyResolved:
		return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), tree.Item(diff.Merged))
	case tree.DiffOpLeftAdd, tree.DiffOpLeftModify, tree.DiffOpDivergentModifyConflict, tree.DiffOpDivergentDeleteConflict:
		// Remapping when there's no schema change is harmless, but slow.
		if !m.mergeInfo.LeftNeedsRewrite {
			return nil
		}
		// If the right side has a schema change, then newly added rows from the left must be migrated to the new schema.
		// Rows with unresolvable conflicts must also be migrated to the new schema so that they can resolved manually.
		if diff.Left == nil {
			return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), nil)
		}
		newTupleValue, err := m.leftValue(ctx, diff.Key, diff.Left, sourceSch, false)
		if err != nil {
			return err
		}
		return m.patchBuffer.SendKV(ctx, tree.Item(diff.Key), tree.Item(newTupleValue))
	default:
		return fmt.Errorf("unexpected diffOp for editing primary index: %s", diff.Op)
	}
}

// rightValue returns the row |value| from the right side of the merge, whose schema is |sourceSch|, as it is written
// to the merged primary index: mapped to the merged schema, with defaults for the columns the right side lacks. If
// |permissive| is true, the row may lack values for columns that aren't nullable, which the null validator reports.
func (m *primaryMerger) rightValue(ctx *sql.Context, key, value val.Tuple, sourceSch schema.Schema, permissive bool) (val.Tuple, error) {
	if schema.IsKeyless(sourceSch) {
		if !m.valueMerger.rightMapping.IsIdentityMapping() {
			return nil, fmt.Errorf("cannot merge keyless tables with reordered columns")
		}
		return value, nil
	}

	// Remapping when there's no schema change is harmless, but slow.
	if !m.mergeInfo.RightNeedsRewrite {
		return value, nil
	}

	if m.rightDefaults == nil {
		defaults, err := resolveDefaults(ctx, m.tableMerger.name.Name, m.finalSch, m.tableMerger.rightSch)
		if err != nil {
			return nil, err
		}
		m.rightDefaults = &defaults
	}

	remap := remapTupleWithColumnDefaults
	if permissive {
		remap = remapTupleWithColumnDefaultsPermissive
	}
	return remap(
		ctx,
		key,
		value,
		sourceSch.GetValueDescriptor(m.valueMerger.ns),
		m.valueMerger.rightMapping,
		m.tableMerger,
		m.tableMerger.rightSch,
		m.finalSch,
		*m.rightDefaults,
		m.valueMerger.syncPool,
		true,
	)
}

// leftValue returns the row |value| from the left side of the merge, whose schema is |sourceSch|, as it is written to
// the merged primary index: mapped to the merged schema, with defaults for the columns the left side lacks. If
// |permissive| is true, the row may lack values for columns that aren't nullable, which the null validator reports.
func (m *primaryMerger) leftValue(ctx *sql.Context, key, value val.Tuple, sourceSch schema.Schema, permissive bool) (val.Tuple, error) {
	if schema.IsKeyless(sourceSch) {
		if !m.valueMerger.leftMapping.IsIdentityMapping() {
			return nil, fmt.Errorf("cannot merge keyless tables with reordered columns")
		}
		return value, nil
	}

	// Remapping when there's no schema change is harmless, but slow.
	if !m.mergeInfo.LeftNeedsRewrite {
		return value, nil
	}

	remap := remapTupleWithColumnDefaults
	if permissive {
		remap = remapTupleWithColumnDefaultsPermissive
	}
	return remap(ctx, key, value, sourceSch.GetValueDescriptor(m.valueMerger.ns),
		m.valueMerger.leftMapping, m.tableMerger, m.tableMerger.leftSch, m.finalSch, m.defaults, m.valueMerger.syncPool, false)
}

// withGeneratedColumns returns |merged| with its stored generated columns computed again, because a merge may have
// changed their sources.
func (m *primaryMerger) withGeneratedColumns(ctx *sql.Context, key, merged val.Tuple) (val.Tuple, error) {
	if !hasStoredGeneratedColumns(m.finalSch) {
		return merged, nil
	}
	defaults, err := resolveDefaults(ctx, m.tableMerger.name.Name, m.finalSch, m.tableMerger.rightSch)
	if err != nil {
		return nil, err
	}
	return remapTupleWithColumnDefaults(
		ctx,
		key,
		merged,
		m.finalSch.GetValueDescriptor(m.valueMerger.ns),
		m.valueMerger.rightMapping,
		m.tableMerger,
		m.tableMerger.rightSch,
		m.finalSch,
		defaults,
		m.valueMerger.syncPool,
		true)
}

func resolveDefaults(ctx *sql.Context, tableName string, mergedSchema schema.Schema, sourceSchema schema.Schema) ([]sql.Expression, error) {
	var exprs []sql.Expression
	i := 0

	// We want a slice of expressions in the order of the merged schema, but with column indexes from the source schema,
	// against which they will be evaluated
	err := mergedSchema.GetNonPKCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		if col.Virtual {
			return false, nil
		}

		if col.Default != "" || col.Generated != "" || col.OnUpdate != "" {
			expr, err := expranalysis.ResolveDefaultExpression(ctx, tableName, mergedSchema, col)
			if err != nil {
				return true, err
			}
			if len(exprs) == 0 {
				exprs = make([]sql.Expression, mergedSchema.GetNonPKCols().StoredSize())
			}
			exprs[i] = expr
		}

		i++
		return false, nil
	})
	if err != nil {
		return nil, err
	}

	// The default expressions always come in the order of the merged schema, but the fields we need to apply them to
	// might have different column indexes in the case of a schema change
	if len(exprs) > 0 {
		for i := range exprs {
			if exprs[i] == nil {
				continue
			}
			exprs[i], _, _ = transform.Expr(ctx, exprs[i], func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
				if gf, ok := e.(*expression.GetField); ok {
					newIdx := indexOf(gf.Name(), sourceSchema.GetAllCols().GetColumnNames())
					if newIdx >= 0 {
						return gf.WithIndex(newIdx), transform.NewTree, nil
					}
				}
				return e, transform.SameTree, nil
			})
		}
	}

	return exprs, nil
}

func indexOf(col string, cols []string) int {
	for i, column := range cols {
		if column == col {
			return i
		}
	}
	return -1
}

func hasStoredGeneratedColumns(sch schema.Schema) bool {
	hasGenerated := false
	sch.GetAllCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		if col.Generated != "" && !col.Virtual {
			hasGenerated = true
			return true, nil
		}
		return false, nil
	})
	return hasGenerated
}

// secondaryMerger translates diffs on the primary index
// into secondary index updates.
type secondaryMerger struct {
	leftSet      durable.IndexSet
	rightSet     durable.IndexSet
	leftIdxes    []MutableSecondaryIdx
	valueMerger  *valueMerger
	mergedSchema schema.Schema
	tableMerger  *TableMerger
	mergeInfo    MergeInfo
}

const secondaryMergerPendingSize = 650_000

func newSecondaryMerger(ctx *sql.Context, tm *TableMerger, valueMerger *valueMerger, leftSchema, mergedSchema schema.Schema, mergeInfo MergeInfo) (*secondaryMerger, error) {
	ls, err := tm.leftTbl.GetIndexSet(ctx)
	if err != nil {
		return nil, err
	}
	// Use the mergedSchema to work with the secondary indexes, to pull out row data using the right
	// pri_index -> sec_index mapping.
	lm, err := GetMutableSecondaryIdxsWithPending(ctx, tm.ns, leftSchema, mergedSchema, tm.name.Name, ls, secondaryMergerPendingSize)
	if err != nil {
		return nil, err
	}

	rs, err := tm.rightTbl.GetIndexSet(ctx)
	if err != nil {
		return nil, err
	}

	return &secondaryMerger{
		leftSet:      ls,
		rightSet:     rs,
		leftIdxes:    lm,
		valueMerger:  valueMerger,
		mergedSchema: mergedSchema,
		tableMerger:  tm,
		mergeInfo:    mergeInfo,
	}, nil
}

func (m *secondaryMerger) merge(ctx *sql.Context, diff tree.ThreeWayDiff, leftSchema, rightSchema schema.Schema, tm *TableMerger, finalSchema schema.Schema) error {
	var err error
	if m.mergeInfo.InvalidateSecondaryIndexes {
		return nil
	}
	for _, idx := range m.leftIdxes {
		switch diff.Op {
		case tree.DiffOpDivergentModifyResolved:
			// TODO: we need to re-resolve values from generated columns here as well
			err = applyEdit(ctx, idx, diff.Key, diff.Left, diff.Merged)
		case tree.DiffOpRightAdd, tree.DiffOpRightModify:
			// Just as with the primary index, we need to map right-side changes to the final, merged schema.
			if rightSchema == nil {
				return fmt.Errorf("no source schema specified to map right-side changes to merged schema")
			}

			newTupleValue := diff.Right
			baseTupleValue := diff.Base
			if m.mergeInfo.RightNeedsRewrite {
				if schema.IsKeyless(rightSchema) {
					if m.valueMerger.rightMapping.IsIdentityMapping() == false {
						return fmt.Errorf("cannot merge keyless tables with reordered columns")
					}
				} else {
					defaults, err := resolveDefaults(ctx, m.tableMerger.name.Name, m.mergedSchema, m.tableMerger.rightSch)
					if err != nil {
						return err
					}

					// Convert right value to result schema
					tempTupleValue, err := remapTupleWithColumnDefaults(
						ctx,
						diff.Key,
						diff.Right,
						m.valueMerger.rightSchema.GetValueDescriptor(m.valueMerger.ns),
						m.valueMerger.rightMapping,
						m.tableMerger,
						m.tableMerger.rightSch,
						m.mergedSchema,
						defaults,
						m.valueMerger.syncPool,
						true,
					)
					if err != nil {
						return err
					}
					newTupleValue = tempTupleValue
					if diff.Base != nil {
						defaults, err := resolveDefaults(ctx, m.tableMerger.name.Name, m.mergedSchema, m.tableMerger.ancSch)
						if err != nil {
							return err
						}

						// Convert base value to result schema
						baseTupleValue, err = remapTupleWithColumnDefaults(
							ctx,
							diff.Key,
							diff.Base,
							// Only the right side was modified, so the base schema must be the same as the left schema
							leftSchema.GetValueDescriptor(m.valueMerger.ns),
							m.valueMerger.baseMapping,
							tm,
							m.tableMerger.ancSch,
							finalSchema,
							defaults,
							m.valueMerger.syncPool,
							false)
						if err != nil {
							return err
						}
					}
				}
			}

			err = applyEdit(ctx, idx, diff.Key, baseTupleValue, newTupleValue)
		case tree.DiffOpRightDelete:
			err = applyEdit(ctx, idx, diff.Key, diff.Base, diff.Right)
		case tree.DiffOpDivergentDeleteResolved:
			// If the left-side has the delete, the index is already correct and no work needs to be done.
			// If the right-side has the delete, remove the key from the index.
			if diff.Right == nil {
				err = applyEdit(ctx, idx, diff.Key, diff.Left, nil)
			}
		default:
			// Any changes to the left-side of the merge are not needed, since we currently
			// always default to using the left side of the merge as the final result, so all
			// left-side changes are already there. This won't always be the case though! We'll
			// eventually want to optimize the merge side we choose for applying changes and
			// will need to update this code.
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// finalize reifies edits into output index sets
func (m *secondaryMerger) finalize(ctx context.Context) (durable.IndexSet, durable.IndexSet, error) {
	for _, idx := range m.leftIdxes {
		idxMap, err := idx.Map(ctx)
		if err != nil {
			return nil, nil, err
		}
		m.leftSet, err = m.leftSet.PutIndex(ctx, idx.Name, durable.IndexFromProllyMap(idxMap))
		if err != nil {
			return nil, nil, err
		}
	}
	return m.leftSet, m.rightSet, nil
}

// remapTuple takes the given |tuple| and the |desc| that describes its data, and uses |mapping| to map the tuple's
// data into a new [][]byte, as indicated by the specified ordinal mapping.
func remapTuple(tuple val.Tuple, desc *val.TupleDesc, mapping val.OrdinalMapping) [][]byte {
	result := make([][]byte, len(mapping))
	for to, from := range mapping {
		if from == -1 {
			continue
		}
		result[to] = desc.GetField(from, tuple)
	}

	return result
}

// remapTupleWithColumnDefaults takes the given |tuple| (and the |tupleDesc| that describes how to access its fields)
// and uses |mapping| to map the tuple's data and return a new tuple.
// |tm| provides high access to the name of the table currently being merged and associated node store.
// |mergedSch| is the new schema of the table and is used to look up column default values to apply to any existing
// rows when a new column is added as part of a merge.
// |pool| is used to allocate memory for the new tuple.
// |defaultExprs| is a slice of expressions that represent the default or generated values for all columns, with
// indexes in the same order as the tuple provided.
// |rightSide| indicates if the tuple came from the right side of the merge; this is needed to determine if the tuple
// data needs to be converted from the old schema type to a changed schema type.
func remapTupleWithColumnDefaults(
	ctx *sql.Context,
	keyTuple, valueTuple val.Tuple,
	valDesc *val.TupleDesc,
	mapping val.OrdinalMapping,
	tm *TableMerger,
	rowSch schema.Schema,
	mergedSch schema.Schema,
	defaultExprs []sql.Expression,
	pool pool.BuffPool,
	rightSide bool,
) (val.Tuple, error) {
	tb, err := remapTupleWithColumnDefaultsToBuilder(ctx, keyTuple, valueTuple, valDesc, mapping, tm, rowSch, mergedSch, defaultExprs, rightSide)
	if err != nil {
		return nil, err
	}
	return tb.Build(ctx, pool)
}

// remapTupleWithColumnDefaultsPermissive is remapTupleWithColumnDefaults, but it doesn't require the columns of
// |mergedSch| that aren't nullable to have values, so that it can map rows that violate NOT NULL constraints.
func remapTupleWithColumnDefaultsPermissive(
	ctx *sql.Context,
	keyTuple, valueTuple val.Tuple,
	valDesc *val.TupleDesc,
	mapping val.OrdinalMapping,
	tm *TableMerger,
	rowSch schema.Schema,
	mergedSch schema.Schema,
	defaultExprs []sql.Expression,
	pool pool.BuffPool,
	rightSide bool,
) (val.Tuple, error) {
	tb, err := remapTupleWithColumnDefaultsToBuilder(ctx, keyTuple, valueTuple, valDesc, mapping, tm, rowSch, mergedSch, defaultExprs, rightSide)
	if err != nil {
		return nil, err
	}
	return tb.BuildPermissive(ctx, pool)
}

// remapTupleWithColumnDefaultsToBuilder returns a TupleBuilder with the fields of the tuple remapTupleWithColumnDefaults
// returns.
func remapTupleWithColumnDefaultsToBuilder(
	ctx *sql.Context,
	keyTuple, valueTuple val.Tuple,
	valDesc *val.TupleDesc,
	mapping val.OrdinalMapping,
	tm *TableMerger,
	rowSch schema.Schema,
	mergedSch schema.Schema,
	defaultExprs []sql.Expression,
	rightSide bool,
) (*val.TupleBuilder, error) {
	tb := val.NewTupleBuilder(mergedSch.GetValueDescriptor(tm.ns), tm.ns)

	var secondPass []int
	for to, from := range mapping {
		col := mergedSch.GetNonPKCols().GetByStoredIndex(to)
		if from == -1 {
			// If the column is a new column, then look up any default or generated value in a second pass, after the
			// non-default and non-generated fields have been established. Virtual columns have been excluded, so any
			// generated column is stored.
			if col.Default != "" || col.Generated != "" || col.OnUpdate != "" {
				secondPass = append(secondPass, to)
			}
		} else {
			var value any
			var err error
			// Generated column values need to be regenerated after the merge
			if col.Generated != "" {
				secondPass = append(secondPass, to)
			}

			value, err = tree.GetField(ctx, valDesc, from, valueTuple, tm.ns)
			if err != nil {
				return nil, err
			}

			// If the type has changed, then call convert to convert the value to the new type
			value, err = convertValueToNewType(ctx, value, col.TypeInfo, tm, from, rightSide)
			if err != nil {
				return nil, err
			}

			err = tree.PutField(ctx, tm.ns, tb, to, value)
			if err != nil {
				return nil, err
			}
		}
	}

	if len(secondPass) > 0 {
		row, err := index.BuildRow(ctx, keyTuple, valueTuple, rowSch, tm.ns)
		if err != nil {
			return nil, err
		}
		for _, to := range secondPass {
			col := mergedSch.GetNonPKCols().GetByStoredIndex(to)
			value, err := evalColumnExpression(ctx, defaultExprs[to], col, row, rowSch, tm.name.Name)
			if err != nil {
				return nil, err
			}
			if err = tree.PutField(ctx, tm.ns, tb, to, value); err != nil {
				return nil, err
			}
		}
	}

	return tb, nil
}

// ComputeStoredGeneratedColumns sets the stored generated columns of |row|, a row of table |tableName| with schema
// |sch|, from its other columns, in order.
func ComputeStoredGeneratedColumns(ctx *sql.Context, tableName string, sch schema.Schema, row sql.Row) error {
	if !hasStoredGeneratedColumns(sch) {
		return nil
	}
	exprs, err := resolveDefaults(ctx, tableName, sch, sch)
	if err != nil {
		return err
	}
	i := 0
	for _, col := range sch.GetNonPKCols().GetColumns() {
		if col.Virtual {
			continue
		}
		if col.Generated != "" {
			if _, err = evalColumnExpression(ctx, exprs[i], col, row, sch, tableName); err != nil {
				return err
			}
		}
		i++
	}
	return nil
}

// evalColumnExpression evaluates |expr|, the default or generated value of column |col|, against |row|, of schema
// |sch|, and converts it to |col|'s type. It sets |col| in |row| to the value, so that a later generated column that
// depends on |col| sees it.
func evalColumnExpression(ctx *sql.Context, expr sql.Expression, col schema.Column, row sql.Row, sch schema.Schema, tableName string) (interface{}, error) {
	if !expr.Resolved() {
		return nil, ErrUnableToMergeColumnDefaultValue.New(expr.String(), tableName)
	}
	value, err := expr.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if value, _, err = col.TypeInfo.ToSqlType().Convert(ctx, value); err != nil {
		return nil, err
	}
	if i := sch.GetAllCols().IndexOf(col.Name); i >= 0 && i < len(row) {
		row[i] = value
	}
	return value, nil
}

// convertValueToNewType handles converting a value from a previous type into a new type. |value| is the value from
// the previous schema, |newTypeInfo| is the type info for the value in the new schema, |tm| is the TableMerger
// instance that describes how the table is being merged, |from| is the field position in the value tuple from the
// previous schema, and |rightSide| indicates whether the previous type info can be found on the right side of the merge
// or the left side. If the previous type info is the same as the current type info for the merged schema, then this
// function is a no-op and simply returns |value|. The converted value along with any unexpected error encountered is
// returned.
func convertValueToNewType(ctx *sql.Context, value interface{}, newTypeInfo typeinfo.TypeInfo, tm *TableMerger, from int, rightSide bool) (interface{}, error) {
	var previousTypeInfo typeinfo.TypeInfo
	if rightSide {
		previousTypeInfo = tm.rightSch.GetNonPKCols().GetByStoredIndex(from).TypeInfo
	} else {
		previousTypeInfo = tm.leftSch.GetNonPKCols().GetByStoredIndex(from).TypeInfo
	}

	if newTypeInfo.Equals(previousTypeInfo) {
		return value, nil
	}

	// If the type has changed, then call convert to convert the value to the new type
	newValue, inRange, err := newTypeInfo.ToSqlType().Convert(ctx, value)
	if err != nil {
		return nil, err
	}
	if inRange != sql.InRange {
		return nil, fmt.Errorf("out of range conversion for value %v to type %s", value, newTypeInfo.String())
	}
	return newValue, nil
}

func mergeTableArtifacts(ctx context.Context, tm *TableMerger, mergeTbl *doltdb.Table) (*doltdb.Table, error) {
	la, err := tm.leftTbl.GetArtifacts(ctx)
	if err != nil {
		return nil, err
	}
	left := durable.ProllyMapFromArtifactIndex(la)

	ra, err := tm.rightTbl.GetArtifacts(ctx)
	if err != nil {
		return nil, err
	}
	right := durable.ProllyMapFromArtifactIndex(ra)

	aa, err := tm.ancTbl.GetArtifacts(ctx)
	if err != nil {
		return nil, err
	}
	anc := durable.ProllyMapFromArtifactIndex(aa)

	var keyCollision bool
	collide := func(l, r tree.Diff) (tree.Diff, bool) {
		if l.Type == r.Type && bytes.Equal(l.To, r.To) {
			return l, true // convergent edit
		}
		keyCollision = true
		return tree.Diff{}, false
	}

	ma, err := prolly.MergeArtifactMaps(ctx, left, right, anc, collide)
	if err != nil {
		return nil, err
	}
	idx := durable.ArtifactIndexFromProllyMap(ma)

	if keyCollision {
		return nil, fmt.Errorf("encountered a key collision when merging the artifacts for table %s", tm.name)
	}

	return mergeTbl.SetArtifacts(ctx, idx)
}

// DontMergeJSONVariable is the session variable that turns off merging concurrent edits to a JSON document.
const DontMergeJSONVariable = "dolt_dont_merge_json"

// valueMerger attempts to resolve three-ways diffs on the same
// key but with conflicting values. A successful resolve produces
// a three-way cell edit (tree.DiffOpDivergentModifyResolved).
type valueMerger struct {
	numCols                                int
	baseVD, leftVD, rightVD, resultVD      *val.TupleDesc
	leftSchema, rightSchema, resultSchema  schema.Schema
	leftMapping, rightMapping, baseMapping val.OrdinalMapping
	baseToLeftMapping                      val.OrdinalMapping
	baseToRightMapping                     val.OrdinalMapping
	baseToResultMapping                    val.OrdinalMapping
	syncPool                               pool.BuffPool
	keyless                                bool
	alwaysMergeJSON                        bool
	ns                                     tree.NodeStore
	valueBuilder                           *val.TupleBuilder
	// tableName is used to resolve the default expressions of columns added on both sides of the merge.
	tableName string
	// addedColumnBases caches the result of addedColumnBase for each stored column of the result schema.
	addedColumnBases map[int]addedColumnBaseValue
}

// addedColumnBaseValue is the value that a column added on both sides of a merge has in every row that existed
// before it was added. |ok| is false when there is no such value that the merge can rely on.
type addedColumnBaseValue struct {
	value interface{}
	ok    bool
}

func NewValueMerger(ctx context.Context, merged, leftSch, rightSch, baseSch schema.Schema, syncPool pool.BuffPool, ns tree.NodeStore, tableName string) *valueMerger {
	leftMapping, rightMapping, baseMapping := generateSchemaMappings(merged, leftSch, rightSch, baseSch)

	baseToLeftMapping, baseToRightMapping, baseToResultMapping := generateSchemaMappings(baseSch, leftSch, rightSch, merged)

	resultVD := merged.GetValueDescriptor(ns)
	return &valueMerger{
		numCols:             merged.GetNonPKCols().StoredSize(),
		baseVD:              baseSch.GetValueDescriptor(ns),
		rightVD:             rightSch.GetValueDescriptor(ns),
		resultVD:            resultVD,
		leftVD:              leftSch.GetValueDescriptor(ns),
		resultSchema:        merged,
		leftMapping:         leftMapping,
		rightMapping:        rightMapping,
		baseMapping:         baseMapping,
		baseToLeftMapping:   baseToLeftMapping,
		baseToRightMapping:  baseToRightMapping,
		baseToResultMapping: baseToResultMapping,
		leftSchema:          leftSch,
		rightSchema:         rightSch,
		syncPool:            syncPool,
		keyless:             schema.IsKeyless(merged),
		ns:                  ns,
		valueBuilder:        val.NewTupleBuilder(resultVD, ns),
		tableName:           tableName,
	}
}

// addedColumnBase returns the value of result schema stored column |i| in rows that existed before the column was
// added, when both sides added the column with the same definition. Both sides backfill such rows with the column's
// default, which therefore serves as the base value of the column in a three-way merge. Returns false when the column
// was not added identically on both sides, or when its default can't be relied on: a default that reads other columns
// or isn't deterministic may have produced different values for each row and side, so it can't stand in for the base.
func (m *valueMerger) addedColumnBase(ctx *sql.Context, i int) (interface{}, bool) {
	if base, ok := m.addedColumnBases[i]; ok {
		return base.value, base.ok
	}

	value, ok := m.resolveAddedColumnBase(ctx, i)
	if m.addedColumnBases == nil {
		m.addedColumnBases = make(map[int]addedColumnBaseValue)
	}
	m.addedColumnBases[i] = addedColumnBaseValue{
		value: value,
		ok:    ok,
	}
	return value, ok
}

// resolveAddedColumnBase computes the result of addedColumnBase.
func (m *valueMerger) resolveAddedColumnBase(ctx *sql.Context, i int) (interface{}, bool) {
	if m.tableName == "" || m.baseMapping[i] != -1 || m.leftMapping[i] == -1 || m.rightMapping[i] == -1 {
		return nil, false
	}

	leftCol := m.leftSchema.GetNonPKCols().GetByStoredIndex(m.leftMapping[i])
	rightCol := m.rightSchema.GetNonPKCols().GetByStoredIndex(m.rightMapping[i])
	if !leftCol.Equals(rightCol) {
		return nil, false
	}

	col := m.resultSchema.GetNonPKCols().GetByStoredIndex(i)
	if col.Default == "" {
		// Without a default, existing rows are backfilled with NULL
		return nil, col.IsNullable()
	}

	expr, err := expranalysis.ResolveDefaultExpression(ctx, m.tableName, m.resultSchema, col)
	if err != nil || !expr.Resolved() {
		return nil, false
	}

	reliable := !transform.InspectExpr(ctx, expr, func(_ *sql.Context, e sql.Expression) bool {
		if _, ok := e.(*expression.GetField); ok {
			return true
		}
		nd, ok := e.(sql.NonDeterministicExpression)
		return ok && nd.IsNonDeterministic()
	})
	if !reliable {
		return nil, false
	}

	value, err := expr.Eval(ctx, nil)
	if err != nil {
		return nil, false
	}
	value, _, err = col.TypeInfo.ToSqlType().Convert(ctx, value)
	if err != nil {
		return nil, false
	}
	return value, true
}

// generateSchemaMappings returns three schema mappings: 1) mapping the |leftSch| to |mergedSch|,
// 2) mapping |rightSch| to |mergedSch|, and 3) mapping |baseSch| to |mergedSch|. Columns are
// mapped from the source schema to destination schema by finding an identical tag, or if no
// identical tag is found, then falling back to a match on column name and type.
func generateSchemaMappings(mergedSch, leftSch, rightSch, baseSch schema.Schema) (leftMapping, rightMapping, baseMapping val.OrdinalMapping) {
	n := mergedSch.GetNonPKCols().StoredSize()
	leftMapping = make(val.OrdinalMapping, n)
	rightMapping = make(val.OrdinalMapping, n)
	baseMapping = make(val.OrdinalMapping, n)

	i := 0
	for _, col := range mergedSch.GetNonPKCols().GetColumns() {
		if col.Virtual {
			continue
		}
		leftMapping[i] = findNonPKColumnMappingByTagOrName(leftSch, col)
		rightMapping[i] = findNonPKColumnMappingByTagOrName(rightSch, col)
		baseMapping[i] = findNonPKColumnMappingByTagOrName(baseSch, col)
		i++
	}

	return leftMapping, rightMapping, baseMapping
}

// findNonPKColumnMappingByTagOrName finds a stored non-primary-key column by tag,
// falling back to a case-insensitive name match. It returns -1 if neither matches.
func findNonPKColumnMappingByTagOrName(sch schema.Schema, col schema.Column) int {
	cols := sch.GetNonPKCols()
	if idx, ok := cols.StoredIndexByTag(col.Tag); ok {
		return idx
	}
	if sameName, ok := cols.GetByNameCaseInsensitive(col.Name); ok {
		if idx, ok := cols.StoredIndexByTag(sameName.Tag); ok {
			return idx
		}
	}
	return -1
}

// TryMerge performs a cell-wise merge given left, right, and base cell value
// tuples. It returns the merged cell value tuple and a bool indicating if a
// conflict occurred. TryMerge should only be called if left and right produce
// non-identical diffs against base.
func (m *valueMerger) TryMerge(ctx *sql.Context, left, right, base val.Tuple) (val.Tuple, bool, error) {
	// If we're merging a keyless table and the keys match, but the values are different,
	// that means that the row data is the same, but the cardinality has changed, and if the
	// cardinality has changed in different ways on each merge side, we can't auto resolve.
	if m.keyless {
		return nil, false, nil
	}

	for i := 0; i < len(m.baseToRightMapping); i++ {
		isConflict, err := m.processBaseColumn(ctx, i, left, right, base)
		if err != nil {
			return nil, false, err
		}
		if isConflict {
			return nil, false, nil
		}
	}

	if base != nil && (left == nil) != (right == nil) {
		// One row deleted, the other modified
		// We just validated that this is not a conflict.
		return nil, true, nil
	}

	m.valueBuilder.Recycle()
	for i := 0; i < m.numCols; i++ {
		v, isConflict, err := m.processColumn(ctx, i, left, right, base)
		if err != nil {
			return nil, false, err
		}
		if isConflict {
			return nil, false, nil
		}
		err = tree.PutField(ctx, m.ns, m.valueBuilder, i, v)
		if err != nil {
			return nil, false, err
		}
	}

	// We call BuildPermissive so that we don't panic if the merged tuple violates a nullness constraint.
	// This lets us log it as a violation instead.
	mergedTuple, err := m.valueBuilder.BuildPermissive(ctx, m.syncPool)
	if err != nil {
		return nil, true, err
	}
	return mergedTuple, true, nil
}

// processBaseColumn returns whether column |i| of the base schema,
// if removed on one side, causes a conflict when merged with the other side.
func (m *valueMerger) processBaseColumn(ctx context.Context, i int, left, right, base val.Tuple) (conflict bool, err error) {
	if base == nil {
		// We're resolving an insertion. This can be done entirely in `processColumn`.
		return false, nil
	}

	if left == nil {
		// Left side deleted the row. Thus, right side must have modified the row in order for there to be a conflict to resolve.
		_, rightColIdx, rightColExists := getColumn(&right, &m.baseToRightMapping, i)

		if !rightColExists {
			// Right side deleted the column while left side deleted the row. This is not a conflict.
			return false, nil
		}
		// This is a conflict if the value on the right changed.
		// But if the right side only changed its representation (from ALTER COLUMN) and still has the same value,
		// then this can be resolved.
		rightType := m.rightSchema.GetNonPKCols().GetByStoredIndex(rightColIdx).TypeInfo.ToSqlType()
		baseVal, err := convert(ctx, m.baseVD, rightType, i, base, m.ns)
		if err != nil {
			return false, err
		}
		rightVal, err := tree.GetField(ctx, m.rightVD, rightColIdx, right, m.ns)
		if err != nil {
			return false, err
		}
		cmp, err := rightType.Compare(ctx, baseVal, rightVal)
		// If values are unequal, this is a delete-modify conflict
		return cmp != 0, nil
	}

	if right == nil {
		// Right side deleted the row. Thus, left side must have modified the row in order for there to be a conflict to resolve.
		_, leftColIdx, leftColExists := getColumn(&left, &m.baseToLeftMapping, i)

		if !leftColExists {
			// Left side deleted the column while right side deleted the row. This is not a conflict.
			return false, nil
		}
		// This is a conflict if the value on the left changed.
		// But if the left side only changed its representation (from ALTER COLUMN) and still has the same value,
		// then this can be resolved.
		leftType := m.leftSchema.GetNonPKCols().GetByStoredIndex(leftColIdx).TypeInfo.ToSqlType()
		baseVal, err := convert(ctx, m.baseVD, leftType, i, base, m.ns)
		if err != nil {
			return false, err
		}
		leftVal, err := tree.GetField(ctx, m.leftVD, leftColIdx, left, m.ns)
		if err != nil {
			return false, err
		}
		cmp, err := leftType.Compare(ctx, baseVal, leftVal)
		// If values are unequal, this is a delete-modify conflict
		return cmp != 0, nil
	}

	_, rightColIdx, rightColExists := getColumn(&right, &m.baseToRightMapping, i)

	_, leftColIdx, leftColExists := getColumn(&left, &m.baseToLeftMapping, i)

	if leftColExists && rightColExists {
		// This column also exists in the merged schema, and will be processed there.
		return false, nil
	}

	if !leftColExists && !rightColExists {
		// This column is a convergent deletion. There is no conflict.
		return false, nil
	}

	var modifiedTuple val.Tuple
	var modifiedColIdx int
	var modifiedSchema schema.Schema
	var modifiedVD *val.TupleDesc
	if !leftColExists {
		modifiedTuple = right
		modifiedColIdx = rightColIdx
		modifiedSchema = m.rightSchema
		modifiedVD = m.rightVD
	} else {
		modifiedTuple = left
		modifiedColIdx = leftColIdx
		modifiedSchema = m.leftSchema
		modifiedVD = m.leftVD
	}
	modifiedVal, err := tree.GetField(ctx, modifiedVD, modifiedColIdx, modifiedTuple, m.ns)
	if err != nil {
		return false, err
	}
	sqlType := modifiedSchema.GetNonPKCols().GetByStoredIndex(modifiedColIdx).TypeInfo.ToSqlType()

	baseVal, err := convert(ctx, m.baseVD, sqlType, i, base, m.ns)
	if err != nil {
		return false, err
	}
	cmp, err := sqlType.Compare(ctx, modifiedVal, baseVal)
	// If values are unequal, this is a delete-modify conflict
	return cmp != 0, err
}

// processColumn returns the merged value of column |i| of the merged schema,
// based on the |left|, |right|, and |base| schema.
func (m *valueMerger) processColumn(ctx *sql.Context, i int, left, right, base val.Tuple) (result interface{}, conflict bool, err error) {
	// missing columns are coerced into NULL column values

	var baseCol []byte
	var baseColIdx = -1
	var baseColExists = false
	if base != nil {
		baseCol, baseColIdx, baseColExists = getColumn(&base, &m.baseMapping, i)
	}
	leftCol, leftColIdx, leftColExists := getColumn(&left, &m.leftMapping, i)
	rightCol, rightColIdx, rightColExists := getColumn(&right, &m.rightMapping, i)
	resultType := m.resultVD.Types[i]
	resultColumn := m.resultSchema.GetNonPKCols().GetByStoredIndex(i)
	generatedColumn := resultColumn.Generated != ""

	sqlType := resultColumn.TypeInfo.ToSqlType()

	// We previously asserted that left and right are not nil.
	// But base can be nil in the event of convergent inserts.
	if base == nil || !baseColExists {
		// There are two possible cases:
		// - The base row doesn't exist, or
		// - The column doesn't exist in the base row
		// Regardless, both left and right are inserts, or one is an insert and the other doesn't exist.

		if !rightColExists {
			leftVal, err := convert(ctx, m.leftVD, sqlType, leftColIdx, left, m.ns)
			return leftVal, false, err
		}

		rightVal, err := convert(ctx, m.rightVD, sqlType, rightColIdx, right, m.ns)
		if err != nil {
			return nil, false, err
		}

		if !leftColExists {
			return rightVal, false, nil
		}

		leftVal, err := convert(ctx, m.leftVD, sqlType, leftColIdx, left, m.ns)
		if err != nil {
			return nil, false, err
		}

		cmp, err := sqlType.Compare(ctx, leftVal, rightVal)
		if err != nil {
			return nil, false, err
		}

		if cmp == 0 {
			// Columns are equal, returning either would be correct.
			// However, for certain types the two columns may have different bytes.
			// We need to ensure that merges are deterministic regardless of the merge direction.
			// To achieve this, we sort the two values and return the higher one.
			if bytes.Compare(leftCol, rightCol) > 0 {
				return leftVal, false, err
			}
			return rightVal, false, err
		}

		// generated columns will be updated as part of the merge later on, so choose either value for now
		if generatedColumn {
			return leftVal, false, err
		}

		// If the row existed in the base, but both sides added this column with the same definition, then both sides
		// backfilled the row with the column's default, which is effectively the column's base value. If only one side
		// changed it since, then that side's value wins.
		if base != nil {
			if baseVal, ok := m.addedColumnBase(ctx, i); ok {
				leftCmp, err := sqlType.Compare(ctx, leftVal, baseVal)
				if err != nil {
					return nil, false, err
				}
				rightCmp, err := sqlType.Compare(ctx, rightVal, baseVal)
				if err != nil {
					return nil, false, err
				}
				if leftCmp == 0 {
					return rightVal, false, nil
				}
				if rightCmp == 0 {
					return leftVal, false, nil
				}
			}
		}

		// conflicting inserts
		return nil, true, nil
	}

	// If left and right both contain byte-level changes to an existing column,
	// we need to know if those byte-level changes represent a modification to the underlying value,
	// and whether those changes represent the *same* modification, otherwise there's a conflict.

	// We can't just look at the bytes to determine this, because if a cell's byte representation changed,
	// but only because of a schema change, we shouldn't consider that a conflict.
	// Conversely, if there was a schema change on only one side, we shouldn't consider the cells equal
	// even if they have the same bytes.

	// Thus, we must convert all cells to the type in the result schema before comparing them.

	var baseVal interface{}
	if baseCol != nil {
		baseVal, err = convert(ctx, m.baseVD, sqlType, baseColIdx, base, m.ns)
		if err != nil {
			return nil, false, err
		}
	}

	var leftModified, rightModified bool

	if leftColIdx == -1 && rightColIdx == -1 {
		// Both branches are implicitly NULL
		return nil, false, err
	}

	var rightVal interface{}
	if rightColIdx == -1 {
		// The right branch is implicitly NULL
		rightModified = baseCol != nil
	} else {
		// Attempt to convert the right column to match the result schema, then compare it to the base.
		rightVal, err = convert(ctx, m.rightVD, sqlType, rightColIdx, right, m.ns)
		if err != nil {
			return nil, true, err
		}
		rightCmp, err := sqlType.Compare(ctx, rightVal, baseVal)
		if err != nil {
			return nil, true, err
		}
		rightModified = rightCmp != 0
	}

	var leftVal interface{}
	leftVal, err = convert(ctx, m.leftVD, sqlType, leftColIdx, left, m.ns)
	if err != nil {
		return nil, true, err
	}

	cmp, err := sqlType.Compare(ctx, leftVal, rightVal)
	if err != nil {
		return nil, true, err
	}
	if cmp == 0 {
		// Columns are equal, returning either would be correct.
		// However, for certain types the two columns may have different bytes.
		// We need to ensure that merges are deterministic regardless of the merge direction.
		// To achieve this, we sort the two values and return the higher one.
		if bytes.Compare(leftCol, rightCol) > 0 {
			return leftVal, false, nil
		}
		return rightVal, false, nil
	}

	leftCmp, err := sqlType.Compare(ctx, leftVal, baseVal)
	if err != nil {
		return nil, true, err
	}
	leftModified = leftCmp != 0

	switch {
	case leftModified && rightModified:
		// generated columns will be updated as part of the merge later on, so choose either value for now
		if generatedColumn {
			return leftVal, false, nil
		}
		// concurrent modification
		// if the result type is JSON, we can attempt to merge the JSON changes.
		disallowJsonMerge := false
		if !m.alwaysMergeJSON {
			dontMergeJsonVar, err := ctx.Session.GetSessionVariable(ctx, DontMergeJSONVariable)
			if err != nil {
				return nil, true, err
			}
			disallowJsonMerge, err = sql.ConvertToBool(ctx, dontMergeJsonVar)
			if err != nil {
				return nil, true, err
			}
		}
		if !disallowJsonMerge {
			// if any of the values are NULL, this is an unresolvable conflict
			if baseCol == nil || leftCol == nil || rightCol == nil {
				return nil, true, nil
			}
			if resultType.Enc == val.JsonAdaptiveEnc {
				return m.mergeJSONAdaptive(ctx, baseCol, leftCol, rightCol)
			}
			if resultType.Enc == val.JSONAddrEnc {
				return m.mergeJSONAddr(ctx, baseCol, leftCol, rightCol)
			}
		}
		// otherwise, this is a conflict.
		return nil, true, nil
	case leftModified:
		return leftVal, false, nil
	default:
		return rightVal, false, nil
	}
}

func (m *valueMerger) mergeJSONAddr(ctx context.Context, baseAddr []byte, leftAddr []byte, rightAddr []byte) (result interface{}, conflict bool, err error) {
	baseDoc, err := tree.NewJSONDoc(hash.New(baseAddr), m.ns).ToIndexedJSONDocument(ctx)
	if err != nil {
		return nil, true, err
	}
	leftDoc, err := tree.NewJSONDoc(hash.New(leftAddr), m.ns).ToIndexedJSONDocument(ctx)
	if err != nil {
		return nil, true, err
	}
	rightDoc, err := tree.NewJSONDoc(hash.New(rightAddr), m.ns).ToIndexedJSONDocument(ctx)
	if err != nil {
		return nil, true, err
	}

	return MergeJSON(ctx, m.ns, baseDoc, leftDoc, rightDoc)
}

func (m *valueMerger) mergeJSONAdaptive(ctx context.Context, baseField []byte, leftField []byte, rightField []byte) (result interface{}, conflict bool, err error) {
	baseDoc, _, err := val.GetJsonAdaptiveValue(ctx, m.ns, baseField)
	if err != nil {
		return nil, true, err
	}
	leftDoc, _, err := val.GetJsonAdaptiveValue(ctx, m.ns, leftField)
	if err != nil {
		return nil, true, err
	}
	rightDoc, _, err := val.GetJsonAdaptiveValue(ctx, m.ns, rightField)
	if err != nil {
		return nil, true, err
	}

	var baseJson, leftJson, rightJson sql.JSONWrapper
	baseJson, err = toJsonWrapper(baseDoc)
	if err != nil {
		return nil, false, err
	}

	leftJson, err = toJsonWrapper(leftDoc)
	if err != nil {
		return nil, false, err
	}

	rightJson, err = toJsonWrapper(rightDoc)
	if err != nil {
		return nil, false, err
	}

	return MergeJSON(ctx, m.ns, baseJson, leftJson, rightJson)
}

// MergeJSON performs a three-way merge of JSON documents. Non-overlapping
// field changes are merged automatically; overlapping changes produce a
// conflict (conflict=true). All three inputs must be JSON objects for
// field-level merging; if any input is not an object, the function falls
// back to equality comparison.
func MergeJSON(ctx context.Context, ns tree.NodeStore, baseJson, leftJson, rightJson sql.JSONWrapper) (resultDoc sql.JSONWrapper, conflict bool, err error) {
	// First, deserialize each value into JSON.
	// We can only merge if the value at all three commits is a JSON object.
	baseIsObject, err := tree.IsJsonObject(ctx, baseJson)
	if err != nil {
		return nil, true, err
	}
	leftIsObject, err := tree.IsJsonObject(ctx, leftJson)
	if err != nil {
		return nil, true, err
	}
	rightIsObject, err := tree.IsJsonObject(ctx, rightJson)
	if err != nil {
		return nil, true, err
	}

	if !baseIsObject || !leftIsObject || !rightIsObject {
		// At least one of the commits does not have a JSON object.
		// If both left and right have the same value, use that value.
		// But if they differ, this is an unresolvable merge conflict.
		cmp, err := types.CompareJSON(ctx, leftJson, rightJson)
		if err != nil {
			return types.JSONDocument{}, true, err
		}
		if cmp == 0 {
			// convergent operation.
			return leftJson, false, nil
		} else {
			return types.JSONDocument{}, true, nil
		}
	}

	leftDiffer, err := tree.NewJsonDiffer(ctx, baseJson, leftJson)
	if err != nil {
		return nil, true, err
	}

	rightDiffer, err := tree.NewJsonDiffer(ctx, baseJson, rightJson)
	if err != nil {
		return nil, true, err
	}

	threeWayDiffer := ThreeWayJsonDiffer{
		leftDiffer:  leftDiffer,
		rightDiffer: rightDiffer,
		ns:          ns,
	}

	// Compute the merged object by applying diffs to the left object as needed.
	// If the left object isn't an IndexedJsonDocument, we make one.
	var ok bool
	var merged tree.IndexedJsonDocument
	if merged, ok = leftJson.(tree.IndexedJsonDocument); !ok {
		root, err := tree.SerializeJsonToAddr(ctx, ns, leftJson)
		if err != nil {
			return types.JSONDocument{}, true, err
		}
		merged = tree.NewIndexedJsonDocument(root, ns)
	}

	for {
		threeWayDiff, err := threeWayDiffer.Next(ctx)
		if err == io.EOF {
			return merged, false, nil
		}
		if err != nil {
			return types.JSONDocument{}, true, err
		}

		switch threeWayDiff.Op {
		case tree.DiffOpRightAdd, tree.DiffOpConvergentAdd, tree.DiffOpRightModify, tree.DiffOpConvergentModify, tree.DiffOpDivergentModifyResolved:
			merged, _, err = merged.SetWithKey(ctx, threeWayDiff.Key, threeWayDiff.Right)
			if err != nil {
				return types.JSONDocument{}, true, err
			}
		case tree.DiffOpRightDelete, tree.DiffOpConvergentDelete:
			merged, _, err = merged.RemoveWithKey(ctx, threeWayDiff.Key)
			if err != nil {
				return types.JSONDocument{}, true, err
			}
		case tree.DiffOpLeftAdd, tree.DiffOpLeftModify, tree.DiffOpLeftDelete:
			// these changes already exist on the left, so do nothing.
		case tree.DiffOpDivergentModifyConflict, tree.DiffOpDivergentDeleteConflict:
			return types.JSONDocument{}, true, nil
		default:
			panic("unreachable")
		}
	}
}

func toJsonWrapper(baseJson any) (sql.JSONWrapper, error) {
	switch x := baseJson.(type) {
	case []byte:
		var v any
		err := json.Unmarshal(x, &v)
		if err != nil {
			return nil, err
		}
		return types.JSONDocument{Val: v}, nil
	case string:
		var v any
		err := json.Unmarshal([]byte(x), &v)
		if err != nil {
			return nil, err
		}
		return types.JSONDocument{Val: v}, nil
	case sql.JSONWrapper:
		return x, nil
	default:
		return nil, fmt.Errorf("unexpected type for JSON value: %T", baseJson)
	}
}

func getColumn(tuple *val.Tuple, mapping *val.OrdinalMapping, idx int) (col []byte, colIndex int, exists bool) {
	colIdx := (*mapping)[idx]
	if colIdx == -1 {
		return nil, -1, false
	}
	return tuple.GetField(colIdx), colIdx, true
}

// convert takes the `i`th column in the provided tuple and converts it to the type specified in the provided schema.
// returns the new representation.
func convert(ctx context.Context, fromDesc *val.TupleDesc, toType sql.Type, fromIndex int, tuple val.Tuple, ns tree.NodeStore) (interface{}, error) {
	parsedCell, err := tree.GetField(ctx, fromDesc, fromIndex, tuple, ns)
	if err != nil {
		return nil, err
	}
	convertedCell, _, err := toType.Convert(ctx, parsedCell)
	return convertedCell, err
}
