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

package merge

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	errorkinds "gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/expranalysis"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor/creation"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

var ErrRekeyedAncestorCollision = errorkinds.NewKind("error: cannot merge table %s: both sides changed its primary key, and two rows of the common ancestor have the same new primary key")
var ErrRekeyedAncestorNullKey = errorkinds.NewKind("error: cannot merge table %s: both sides changed its primary key, and a row of the common ancestor has a NULL in the new primary key")

func init() {
	doltdb.RebuildRekeyedMergeBase = rebuildRekeyedMergeBase
}

// rekeyAncestor returns |ancRoot| with each table whose primary key was changed the same way on both
// sides of the merge rewritten to that new primary key. The merge diffs each side against the ancestor by primary
// key, so an ancestor keyed differently from both sides cannot otherwise be merged against. Tables that cannot be
// rewritten are left alone, and SchemaMerge rejects them as before.
//
// When it rewrites a table, it also returns a rekeyedMergeBase for |ancestor|, so that conflicts reference a base
// keyed like their rows.
func rekeyAncestor(ctx *sql.Context, ourRoot, theirRoot, ancRoot doltdb.RootValue, ancestor doltdb.Rootish) (doltdb.RootValue, doltdb.Rootish, error) {
	tblNames, err := rekeyCandidateTables(ctx, ourRoot, theirRoot, ancRoot)
	if err != nil {
		return nil, nil, err
	}

	if len(tblNames) == 0 {
		return ancRoot, ancestor, nil
	}

	var conflicted conflictedCells
	if virtualBase, ok := ancestor.(virtualMergeBase); ok {
		conflicted = virtualBase.conflicted
	}

	rekeyedRoot, rekeyedAny, err := rekeyAncestorTables(ctx, ourRoot, theirRoot, ancRoot, conflicted, tblNames, false)
	if err != nil || !rekeyedAny {
		return rekeyedRoot, ancestor, err
	}

	rekeyedBase, err := newRekeyedMergeBase(ctx, rekeyedRoot, ancestor, conflicted)
	if err != nil {
		return nil, nil, err
	}

	return rekeyedRoot, rekeyedBase, nil
}

// rekeyCandidateTables returns all regular tables that exist in |ancRoot|, |ourRoot|, and |theirRoot|
// and whose address changed relative to |ancRoot| on BOTH sides. Only such tables can satisfy
// needsRekeyedAncestor, since if either side matches |ancRoot| its primary key matches |ancRoot|'s.
func rekeyCandidateTables(ctx context.Context, ourRoot, theirRoot, ancRoot doltdb.RootValue) ([]doltdb.TableName, error) {
	ancAM, err := ancRoot.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	theirAM, err := theirRoot.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	ourAM, err := ourRoot.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	if ancAM.HashOf() == theirAM.HashOf() || ancAM.HashOf() == ourAM.HashOf() {
		return nil, nil
	}

	var candidates []doltdb.TableName
	for d, err := range diff.DiffAddressMaps(ctx, ancAM, theirAM) {
		if err != nil {
			return nil, err
		}

		if d.Type != tree.ModifiedDiff {
			continue
		}

		name, ok := doltdb.DecodeTableNameFromSerialization(d.Key)
		if !ok {
			continue
		}

		ourHash, err := ourAM.Get(ctx, d.Key)
		if err != nil {
			return nil, err
		}

		if ourHash.IsEmpty() || ourHash == d.From {
			continue
		}

		candidates = append(candidates, name)
	}

	return candidates, nil
}

// rebuildRekeyedMergeBase rebuilds the rekeyed merge base of a conflict with |meta| from |theirRootIsh| by rekeying
// its merge base again. Each table is rekeyed to their primary key, which the merge rekeyed it to. A table that cannot
// be rekeyed is left alone: the merge did not rekey it, and so it has no conflicts against the rekeyed merge base.
func rebuildRekeyedMergeBase(ctx context.Context, vrw types.ValueReadWriter, ns tree.NodeStore, meta prolly.ConflictMetadata, theirRootIsh hash.Hash) (doltdb.RootValue, error) {
	from := prolly.ConflictMetadata{BaseRootIsh: meta.RekeyedFrom, MergeBases: meta.MergeBases}
	ancRoot, err := doltdb.LoadConflictBaseRoot(ctx, vrw, ns, from, theirRootIsh)
	if err != nil {
		return nil, err
	}

	theirRoot, err := doltdb.LoadRootValueFromRootIshAddr(ctx, vrw, ns, theirRootIsh)
	if err != nil {
		return nil, err
	}

	sqlCtx, ok := ctx.(*sql.Context)
	if !ok {
		sqlCtx = sql.NewContext(ctx)
	}

	tblNames, err := rekeyCandidateTables(sqlCtx, theirRoot, theirRoot, ancRoot)
	if err != nil {
		return nil, err
	}

	if len(tblNames) == 0 {
		return ancRoot, nil
	}

	rekeyed, _, err := rekeyAncestorTables(sqlCtx, theirRoot, theirRoot, ancRoot, nil, tblNames, true)
	return rekeyed, err
}

// rekeyAncestorTables rekeys the tables of |ancRoot| for rekeyAncestor, and returns whether it rekeyed any. It skips
// the tables with |conflicted| cells. It also skips the tables whose rows collide or have a NULL under the new primary
// key, when |skipUnrekeyable| or when the table is the same on both sides: both sides ran the same migration, so the
// merge takes the table without merging it and must not fail because its ancestor cannot be rekeyed.
func rekeyAncestorTables(ctx *sql.Context, ourRoot, theirRoot, ancRoot doltdb.RootValue, conflicted conflictedCells, tblNames []doltdb.TableName, skipUnrekeyable bool) (doltdb.RootValue, bool, error) {
	rekeyedAny := false
	for _, name := range tblNames {
		// The conflicted cells of a virtual merge base are keyed by the ancestor's primary key.
		if len(conflicted[name]) > 0 {
			continue
		}

		ancTbl, ok, err := ancRoot.GetTable(ctx, name)
		if err != nil {
			return nil, false, err
		}

		if !ok {
			continue
		}

		ourTbl, ok, err := ourRoot.GetTable(ctx, name)
		if err != nil {
			return nil, false, err
		}

		if !ok {
			continue
		}

		theirTbl, ok, err := theirRoot.GetTable(ctx, name)
		if err != nil {
			return nil, false, err
		}

		if !ok {
			continue
		}

		ancSchHash, err := ancTbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, false, err
		}

		ourSchHash, err := ourTbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, false, err
		}

		theirSchHash, err := theirTbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, false, err
		}

		if ourSchHash == ancSchHash || theirSchHash == ancSchHash {
			continue
		}

		ancSch, err := ancTbl.GetSchema(ctx)
		if err != nil {
			return nil, false, err
		}

		ourSch, err := ourTbl.GetSchema(ctx)
		if err != nil {
			return nil, false, err
		}

		theirSch, err := theirTbl.GetSchema(ctx)
		if err != nil {
			return nil, false, err
		}

		if !needsRekeyedAncestor(ourSch, theirSch, ancSch) {
			continue
		}

		sameOnBothSides, err := sameTable(ourTbl, theirTbl)
		if err != nil {
			return nil, false, err
		}

		rekeyed, ok, err := rekeyTable(ctx, name, ancTbl, ancSch, ourSch)
		if (skipUnrekeyable || sameOnBothSides) && (ErrRekeyedAncestorCollision.Is(err) || ErrRekeyedAncestorNullKey.Is(err)) {
			continue
		} else if err != nil {
			return nil, false, err
		}

		if !ok {
			continue
		}

		if ancRoot, err = ancRoot.PutTable(ctx, name, rekeyed); err != nil {
			return nil, false, err
		}

		rekeyedAny = true
	}

	return ancRoot, rekeyedAny, nil
}

// rekeyToOtherSide returns |root| with each table that kept the primary key of |ancRoot| rewritten to the primary key
// that |otherRoot| changed it to. Merging two merge bases into a virtual merge base, a primary key change one of them
// made is a change both tips share, so the base that predates it is rekeyed rather than failing the merge. Tables
// whose rows collide or have a NULL under the new primary key are left alone.
func rekeyToOtherSide(ctx *sql.Context, root, otherRoot, ancRoot doltdb.RootValue) (doltdb.RootValue, error) {
	ancAM, err := ancRoot.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	otherAM, err := otherRoot.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	if ancAM.HashOf() == otherAM.HashOf() {
		return root, nil
	}

	rootAM, err := root.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	for d, err := range diff.DiffAddressMaps(ctx, ancAM, otherAM) {
		if err != nil {
			return nil, err
		}

		if d.Type != tree.ModifiedDiff {
			continue
		}

		name, ok := doltdb.DecodeTableNameFromSerialization(d.Key)
		if !ok {
			continue
		}

		rootHash, err := rootAM.Get(ctx, d.Key)
		if err != nil {
			return nil, err
		}

		if rootHash.IsEmpty() {
			continue
		}

		tbl, ok, err := root.GetTable(ctx, name)
		if err != nil {
			return nil, err
		}

		if !ok {
			continue
		}

		otherTbl, ok, err := otherRoot.GetTable(ctx, name)
		if err != nil {
			return nil, err
		}

		if !ok {
			continue
		}

		ancTbl, ok, err := ancRoot.GetTable(ctx, name)
		if err != nil {
			return nil, err
		}

		if !ok {
			continue
		}

		ancSchHash, err := ancTbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, err
		}

		otherSchHash, err := otherTbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, err
		}

		if otherSchHash == ancSchHash {
			continue
		}

		sch, err := tbl.GetSchema(ctx)
		if err != nil {
			return nil, err
		}

		otherSch, err := otherTbl.GetSchema(ctx)
		if err != nil {
			return nil, err
		}

		ancSch, err := ancTbl.GetSchema(ctx)
		if err != nil {
			return nil, err
		}

		if schema.IsKeyless(sch) || schema.IsKeyless(otherSch) ||
			schema.ComparePrimaryKeys(sch, ancSch) != schema.PrimaryKeysSameTags ||
			schema.ComparePrimaryKeys(sch, otherSch) == schema.PrimaryKeysSameTags {
			continue
		}

		rekeyed, ok, err := rekeyTable(ctx, name, tbl, sch, otherSch)
		if ErrRekeyedAncestorCollision.Is(err) || ErrRekeyedAncestorNullKey.Is(err) {
			continue
		} else if err != nil {
			return nil, err
		}

		if !ok {
			continue
		}

		if root, err = root.PutTable(ctx, name, rekeyed); err != nil {
			return nil, err
		}
	}

	return root, nil
}

const rekeyedMergeBaseDescription = "rekeyed merge base"

// rekeyedMergeBase is the ancestor Rootish of a merge whose ancestor had tables rekeyed to the primary key both sides
// changed them to. It is a dangling commit of the rekeyed ancestor, whose parent is the original ancestor when that
// is a commit. Conflicts hold its address, which keeps it from being garbage collected while they exist.
type rekeyedMergeBase struct {
	*doltdb.Commit
	// from is the merge base that was rekeyed, and mergeBases are its merge bases when it is a virtual merge base.
	from       hash.Hash
	mergeBases []hash.Hash
	// conflicted are the conflicted cells of the virtual merge base that was rekeyed, if any.
	conflicted conflictedCells
}

// newRekeyedMergeBase returns a rekeyedMergeBase of |root|, the rekeyed root of |ancestor|. Its commit takes the date
// of |ancestor| when that is a commit, so that the same merge always builds the same commit.
func newRekeyedMergeBase(ctx *sql.Context, root doltdb.RootValue, ancestor doltdb.Rootish, conflicted conflictedCells) (rekeyedMergeBase, error) {
	from, err := ancestor.HashOf()
	if err != nil {
		return rekeyedMergeBase{}, err
	}
	var parent *doltdb.Commit
	var mergeBases []hash.Hash
	switch a := ancestor.(type) {
	case *doltdb.Commit:
		parent = a
	case virtualMergeBase:
		parent = a.Commit
		mergeBases = a.mergeBases
	}
	var parents []*doltdb.Commit
	date := time.Unix(0, 0)
	if parent != nil {
		parents = []*doltdb.Commit{parent}
		if date, err = committerDate(ctx, parent); err != nil {
			return rekeyedMergeBase{}, err
		}
	}
	ident := datas.CommitIdent{Name: virtualMergeBaseName, Email: virtualMergeBaseEmail, Date: datas.CommitDateAt(date)}
	meta, err := datas.NewCommitMetaWithAuthorCommitter(ident, ident, rekeyedMergeBaseDescription)
	if err != nil {
		return rekeyedMergeBase{}, err
	}
	commit, err := doltdb.NewDanglingCommit(ctx, root, parents, meta)
	if err != nil {
		return rekeyedMergeBase{}, err
	}
	return rekeyedMergeBase{Commit: commit, from: from, mergeBases: mergeBases, conflicted: conflicted}, nil
}

// needsRekeyedAncestor returns whether both sides agree on a primary key that differs from the ancestor's.
func needsRekeyedAncestor(ourSch, theirSch, ancSch schema.Schema) bool {
	if schema.IsKeyless(ourSch) || schema.IsKeyless(ancSch) {
		return false
	}
	return schema.ComparePrimaryKeys(ourSch, theirSch) == schema.PrimaryKeysSameTags &&
		schema.ComparePrimaryKeys(ourSch, ancSch) != schema.PrimaryKeysSameTags
}

// ConflictBaseSchema returns the base schema a merge uses for conflicts given
// the merge-base schema |src| and their schema |target|.
//
// When both sides change a table's primary key the same way, merge diffs
// against the ancestor rekeyed to |target|'s key, so conflict base rows use
// that rekeyed schema.
func ConflictBaseSchema(src, target schema.Schema) (schema.Schema, error) {
	if schema.IsKeyless(src) || schema.IsKeyless(target) ||
		schema.ComparePrimaryKeys(target, src) == schema.PrimaryKeysSameTags {
		return src, nil
	}
	plan, ok, err := rekeyPlan(src, target)
	if err != nil || !ok {
		return src, err
	}
	return plan.Target(), nil
}

// rekeyTable returns |tbl|, whose schema is |src|, rewritten to the primary
// key of |target|, or false if |tbl| cannot be rekeyed.
//
// Three-way merge diffs each branch against the common ancestor by primary
// key, so the ancestor must share the branches' new primary key.
func rekeyTable(ctx *sql.Context, name doltdb.TableName, tbl *doltdb.Table, src, target schema.Schema) (*doltdb.Table, bool, error) {
	plan, ok, err := rekeyPlan(src, target)
	if err != nil || !ok {
		return nil, false, err
	}
	if hasArtifacts, err := tableHasArtifacts(ctx, tbl); err != nil || hasArtifacts {
		return nil, false, err
	}

	vrw, ns := tbl.ValueReadWriter(), tbl.NodeStore()
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return nil, false, nil
	}
	rekeyedSch := plan.Target()
	rd, err := tbl.GetRowData(ctx)
	if err != nil {
		return nil, false, err
	}
	srcMap, err := durable.ProllyMapFromIndex(rd)
	if err != nil {
		return nil, false, err
	}
	targetMap, err := rekeyMap(ctx, name, ns, rrk, srcMap, rekeyedSch)
	if err != nil {
		return nil, false, err
	}

	indexes, err := durable.NewIndexSet(ctx, vrw, ns)
	if err != nil {
		return nil, false, err
	}
	for _, index := range rekeyedSch.Indexes().AllIndexes() {
		predicate, err := expranalysis.ResolveIndexPredicate(ctx, name.Name, rekeyedSch, index)
		if err != nil {
			return nil, false, err
		}

		built, err := creation.BuildProllyIndexExternal(ctx, vrw, ns, rekeyedSch, name.Name, index, targetMap, nil, predicate)
		if err != nil {
			return nil, false, err
		}
		if indexes, err = indexes.PutIndex(ctx, index.Name(), built); err != nil {
			return nil, false, err
		}
	}

	var autoInc types.Value
	if schema.HasAutoIncrement(rekeyedSch) {
		v, err := tbl.GetAutoIncrementValue(ctx)
		if err != nil {
			return nil, false, err
		}
		autoInc = types.Uint(v)
	}
	rekeyed, err := doltdb.NewTable(ctx, vrw, ns, rekeyedSch, durable.IndexFromProllyMap(targetMap), indexes, autoInc)
	if err != nil {
		return nil, false, err
	}
	return rekeyed, true, nil
}

// rekeyPlan returns a RekeyPlan for |src| and |target| in merge.
//
// TODO(#12741, #12742): allow virtual columns once merge handles them.
func rekeyPlan(src, target schema.Schema) (schema.RekeyPlan, bool, error) {
	if src.GetAllCols().StoredSize() != src.GetAllCols().Size() {
		return schema.RekeyPlan{}, false, nil
	}
	return schema.NewRekeyPlan(src, target)
}

// rekeyMap rebuilds |srcMap| under |targetSch|'s primary key using |rrk|.
//
// A primary-key map cannot store a NULL key or two rows under the same key, so
// every ancestor row must have a unique, non-NULL key for three-way merge to
// diff against it.
func rekeyMap(ctx context.Context, name doltdb.TableName, ns tree.NodeStore, rrk *durable.RowRekeyer, srcMap prolly.Map, targetSch schema.Schema) (prolly.Map, error) {
	targetKD, targetVD := targetSch.GetMapDescriptors(ns)
	m, err := prolly.NewMapFromTuples(ctx, ns, targetKD, targetVD)
	if err != nil {
		return prolly.Map{}, err
	}
	mutMap := m.Mutate()
	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return prolly.Map{}, err
	}
	for {
		srcKeyTuple, srcValTuple, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return prolly.Map{}, err
		}
		targetKeyTuple, err := rrk.KeyTuple(ctx, srcKeyTuple, srcValTuple)
		if err != nil {
			return prolly.Map{}, err
		}
		status, err := rrk.TargetKeyStatus(ctx, mutMap, targetKeyTuple)
		if err != nil {
			return prolly.Map{}, err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			return prolly.Map{}, ErrRekeyedAncestorNullKey.New(name)
		case durable.RekeyStatusDuplicateKey:
			return prolly.Map{}, ErrRekeyedAncestorCollision.New(name)
		}
		targetValTuple, err := rrk.ValTuple(ctx, srcKeyTuple, srcValTuple)
		if err != nil {
			return prolly.Map{}, err
		}
		if err = mutMap.Put(ctx, targetKeyTuple, targetValTuple); err != nil {
			return prolly.Map{}, err
		}
	}
	return mutMap.Map(ctx)
}

func tableHasArtifacts(ctx context.Context, tbl *doltdb.Table) (bool, error) {
	arts, err := tbl.GetArtifacts(ctx)
	if err != nil {
		return false, err
	}
	cnt, err := arts.Count()
	return cnt > 0, err
}

func sameTable(a, b *doltdb.Table) (bool, error) {
	aHash, err := a.HashOf()
	if err != nil {
		return false, err
	}
	bHash, err := b.HashOf()
	if err != nil {
		return false, err
	}
	return aHash == bHash, nil
}
