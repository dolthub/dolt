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

package dtables

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions/commitwalk"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/expreval"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlutil"
	"github.com/dolthub/dolt/go/libraries/utils/set"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/types"
)

const diffTableDefaultRowCount = 10

const (
	toCommit       = "to_commit"
	fromCommit     = "from_commit"
	toCommitDate   = "to_commit_date"
	fromCommitDate = "from_commit_date"

	diffTypeColName  = "diff_type"
	diffTypeAdded    = "added"
	diffTypeModified = "modified"
	diffTypeRemoved  = "removed"
)

var _ sql.Table = (*DiffTable)(nil)
var _ sql.IndexedTable = (*DiffTable)(nil)
var _ sql.IndexAddressable = (*DiffTable)(nil)
var _ sql.StatisticsTable = (*DiffTable)(nil)
var _ sql.IndexSearchableTable = (*DiffTable)(nil)

type DiffTable struct {
	workingRoot doltdb.RootValue
	// from and to need to be mapped to this schema
	targetSch schema.Schema
	// the schema for the diff table itself. Once from and to are converted to
	// targetSch, the commit names and dates are inserted.
	diffTableSch     schema.Schema
	ddb              *doltdb.DoltDB
	head             *doltdb.Commit
	headAncestry     *doltdb.CommitAncestry
	table            *doltdb.Table
	tableName        doltdb.TableName
	sqlSch           sql.PrimaryKeySchema
	dbName           string
	partitionFilters []sql.Expression
	headHash         hash.Hash
}

var PrimaryKeyChangeWarning = "cannot render full diff between commits %s and %s due to primary key set change"

const unmatchedRowsWarning = "primary key changed between commits %s and %s: rows with NULL or duplicate key values are reported as removed and added"

const disjointKeysWarning = "primary key changed between commits %s and %s: no common key column exists, so all rows are reported as removed and added"

const PrimaryKeyChangeWarningCode = mysql.ERUnknownError

// WarnUnmatchedRows warns once for each kind of unmatched rows in the diff
// between commits |from| and |to| described by |unmatched|.
//
// The warnings name no table, so each covers every table of the diff.
func WarnUnmatchedRows(ctx *sql.Context, unmatched diff.UnmatchedFlags, from, to string) {
	if unmatched.Has(diff.UnmatchedKeyConflict) {
		ctx.Warn(PrimaryKeyChangeWarningCode, unmatchedRowsWarning, from, to)
	}
	if unmatched.Has(diff.UnmatchedDisjointKeys) {
		ctx.Warn(PrimaryKeyChangeWarningCode, disjointKeysWarning, from, to)
	}
}

func getTableInsensitiveOrError(ctx *sql.Context, root doltdb.RootValue, tblName doltdb.TableName) (*doltdb.Table, doltdb.TableName, error) {
	table, correctedTableName, tableExists, err := doltdb.GetTableInsensitive(ctx, root, tblName)
	if err != nil {
		return nil, tblName, err
	}
	if !tableExists {
		return nil, tblName, sql.ErrTableNotFound.New(tblName.String())
	}
	tblName.Name = correctedTableName
	return table, tblName, nil
}

func NewDiffTable(ctx *sql.Context, dbName string, tblName doltdb.TableName, ddb *doltdb.DoltDB, root doltdb.RootValue, head *doltdb.Commit) (sql.Table, error) {
	diffTblName := doltdb.DoltDiffTablePrefix + tblName.Name

	var table *doltdb.Table
	var err error
	table, tblName, err = getTableInsensitiveOrError(ctx, root, tblName)
	if err != nil {
		return nil, err
	}

	sch, err := table.GetSchema(ctx)
	if err != nil {
		return nil, err
	}

	// TODO: This assumes the schema has not changed, but it's possible that columns have been added or deleted.
	//  https://github.com/dolthub/dolt/issues/11140
	diffTableSchema, err := GetDiffTableSchemaAndJoiner(sch, sch)
	if err != nil {
		return nil, err
	}

	sqlSch, err := sqlutil.FromDoltSchema(ctx, dbName, diffTblName, diffTableSchema)
	if err != nil {
		return nil, err
	}

	return &DiffTable{
		tableName:        tblName,
		ddb:              ddb,
		workingRoot:      root,
		head:             head,
		targetSch:        sch,
		diffTableSch:     diffTableSchema,
		sqlSch:           sqlSch,
		dbName:           dbName,
		partitionFilters: nil,
		table:            table,
	}, nil
}

func (dt *DiffTable) DataLength(ctx *sql.Context) (uint64, error) {
	numBytesPerRow := schema.SchemaAvgLength(dt.Schema(ctx))
	numRows, _, err := dt.RowCount(ctx)
	if err != nil {
		return 0, err
	}
	return numBytesPerRow * numRows, nil
}

func (dt *DiffTable) RowCount(_ *sql.Context) (uint64, bool, error) {
	return diffTableDefaultRowCount, false, nil
}

func (dt *DiffTable) Name() string {
	return doltdb.DoltDiffTablePrefix + dt.tableName.Name
}

func (dt *DiffTable) String() string {
	return doltdb.DoltDiffTablePrefix + dt.tableName.Name
}

func (dt *DiffTable) Schema(ctx *sql.Context) sql.Schema {
	return dt.sqlSch.Schema
}

func (dt *DiffTable) Collation() sql.CollationID {
	return sql.Collation_Default
}

// Partitions implements [sql.Table], returning a [sql.PartitionIter] over all
// commits reachable from HEAD plus the working root when it differs from HEAD.
func (dt *DiffTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	return dt.partitionsForRanges(ctx, nil)
}

var commitMetaColumns = set.NewStrSet([]string{toCommit, fromCommit, toCommitDate, fromCommitDate})

// CommitIsInScope returns true if a given commit hash is head or is
// visible from the current head's ancestry graph.
func (dt *DiffTable) CommitIsInScope(ctx context.Context, height uint64, h hash.Hash) (bool, error) {
	a, err := dt.HeadAncestry(ctx)
	if err != nil {
		return false, err
	}
	return a.Contains(ctx, h, height)
}

func (dt *DiffTable) HeadAncestry(ctx context.Context) (*doltdb.CommitAncestry, error) {
	if dt.headAncestry == nil {
		a, err := dt.head.GetAncestry(ctx)
		if err != nil {
			return nil, err
		}
		dt.headAncestry = a
	}
	return dt.headAncestry, nil
}

func (dt *DiffTable) HeadHash() (hash.Hash, error) {
	if dt.headHash.IsEmpty() {
		var err error
		dt.headHash, err = dt.head.HashOf()
		if err != nil {
			return hash.Hash{}, err
		}
	}
	return dt.headHash, nil
}

func (dt *DiffTable) PartitionRows(ctx *sql.Context, part sql.Partition) (sql.RowIter, error) {
	dp := part.(DiffPartition)
	return dp.GetRowIter(ctx)
}

// LookupPartitions implements [sql.IndexedTable], returning a
// [sql.PartitionIter] scoped to |lookup|.
func (dt *DiffTable) LookupPartitions(ctx *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	switch lookup.Index.ID() {
	case index.ToCommitIndexId:
		hs, ok := index.LookupToPointSelectStr(lookup)
		if !ok {
			return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
		}
		hashes, commits, _ := index.HashesToCommits(ctx, dt.ddb, hs, dt.head, false)
		if len(hashes) == 0 {
			return sql.PartitionsToPartitionIter(), nil
		}
		return dt.partitionsForToCommits(ctx, hashes, commits, nil)
	case index.FromCommitIndexId:
		hs, ok := index.LookupToPointSelectStr(lookup)
		if !ok {
			return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
		}
		hashes, commits, _ := index.HashesToCommits(ctx, dt.ddb, hs, nil, false)
		if len(hashes) == 0 {
			return sql.PartitionsToPartitionIter(), nil
		}
		return dt.partitionsForFromCommits(ctx, hashes, commits, nil)
	case index.ToCommitPksIndexId, index.FromCommitPksIndexId:
		return dt.partitionsForCommitPksLookup(ctx, lookup)
	default:
		ranges, err := index.ProllyRangesFromIndexLookup(ctx, lookup)
		if err != nil {
			return nil, err
		}
		return dt.partitionsForRanges(ctx, ranges)
	}
}

// partitionsForCommitPksLookup creates a [sql.PartitionIter] for a |lookup| on
// the to_commit_pks or from_commit_pks index, whose first column is a commit
// and whose remaining columns are the primary key.
//
// When every range names a single commit, only those commits are read, and
// within each only the union of the ranges' primary key parts. Pairing every
// listed commit with every key range can return rows outside |lookup|, which
// is safe because DiffTable is not a precise match and its filters stay above
// the lookup. When any range spans more than one commit, every commit is read,
// limited to the primary key ranges.
func (dt *DiffTable) partitionsForCommitPksLookup(ctx *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	mysqlRanges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
	if !ok {
		return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
	}

	allPoints := true
	var commitHashes []string
	seen := make(map[string]struct{})
	keyRanges := make([]sql.MySQLRange, 0, len(mysqlRanges))
	for _, mysqlRange := range mysqlRanges {
		if len(mysqlRange) < 2 {
			return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
		}

		// A range that is not a single commit, including from_commit IS NULL in a shallow clone, reads every commit.
		commitRange := mysqlRange[0]
		switch commitRange.Type() {
		case sql.RangeType_ClosedClosed:
			lowerKey, isString := sql.GetMySQLRangeCutKey(commitRange.LowerBound).(string)
			upperKey := sql.GetMySQLRangeCutKey(commitRange.UpperBound)
			if !isString || lowerKey != upperKey {
				allPoints = false
				break
			}

			if _, ok := seen[lowerKey]; !ok {
				seen[lowerKey] = struct{}{}
				commitHashes = append(commitHashes, lowerKey)
			}
		default:
			allPoints = false
		}
		keyRanges = append(keyRanges, mysqlRange[1:])
	}

	// Each key range is diffed separately, so overlapping ranges would return a row more than once.
	merged, err := sql.RemoveOverlappingRanges(ctx, keyRanges...)
	if err != nil {
		return nil, err
	}
	ranges, err := index.ProllyRangesFromIndexLookup(ctx, sql.NewIndexLookup(lookup.Index, merged, false, false, false, false))
	if err != nil {
		return nil, err
	}
	if len(ranges) == 0 {
		return sql.PartitionsToPartitionIter(), nil
	}

	if !allPoints {
		return dt.partitionsForRanges(ctx, ranges)
	}

	if lookup.Index.ID() == index.ToCommitPksIndexId {
		hashes, commits, _ := index.HashesToCommits(ctx, dt.ddb, commitHashes, dt.head, false)
		if len(hashes) == 0 {
			return sql.PartitionsToPartitionIter(), nil
		}
		return dt.partitionsForToCommits(ctx, hashes, commits, ranges)
	}
	hashes, commits, _ := index.HashesToCommits(ctx, dt.ddb, commitHashes, nil, false)
	if len(hashes) == 0 {
		return sql.PartitionsToPartitionIter(), nil
	}
	return dt.partitionsForFromCommits(ctx, hashes, commits, ranges)
}

// partitionsForRanges creates a [sql.PartitionIter] across all commits
// reachable from HEAD, limiting rows to the primary key |ranges|.
//
// [commitwalk.GetTopologicalOrderIterator] visits each reachable commit once in
// reverse topological order, skipping ghost commits in shallow clones. The
// working root lives outside the commit graph and is queued upfront when the
// table differs from HEAD.
func (dt *DiffTable) partitionsForRanges(ctx *sql.Context, ranges []prolly.Range) (sql.PartitionIter, error) {
	headHash, err := dt.HeadHash()
	if err != nil {
		return nil, err
	}

	dpi, err := dt.newDiffPartitionIter(ctx, ranges)
	if err != nil {
		return nil, err
	}
	dpi.cachedInfo = make(map[hash.Hash]TblInfoAtCommit)

	cmItr, err := commitwalk.GetTopologicalOrderIterator[*sql.Context](ctx, dt.ddb, []hash.Hash{headHash}, isResolvedCommit)
	if err != nil {
		return nil, err
	}
	dpi.cmItr = cmItr

	if err := dt.queueWorkingPartition(ctx, dpi); err != nil {
		return nil, err
	}

	return dpi, nil
}

// partitionsForFromCommits creates a [sql.PartitionIter] that walks history
// from HEAD to find every child of the parent entries in |hashes| and
// |commits|, limiting rows to the primary key |ranges| when they are non-nil.
//
// The walk stops at the minimum height of the in-scope parents because no
// descendant at or below that height can reference them. In-scope parent
// |hashes| are stored in diffPartitionIter.parentHashFilter so only matching
// children are loaded.
func (dt *DiffTable) partitionsForFromCommits(ctx *sql.Context, hashes []hash.Hash, commits []*doltdb.Commit, ranges []prolly.Range) (sql.PartitionIter, error) {
	headHash, err := dt.HeadHash()
	if err != nil {
		return nil, err
	}

	dpi, err := dt.newDiffPartitionIter(ctx, ranges)
	if err != nil {
		return nil, err
	}
	dpi.skipMissingTarget = true

	parentHashFilter := make(hash.HashSet, len(hashes))
	var minHeight uint64

	for i, h := range hashes {
		if h == headHash {
			if err := dt.queueWorkingPartition(ctx, dpi); err != nil {
				return nil, err
			}
			continue
		}

		cm := commits[i]
		height, err := cm.Height()
		if err != nil {
			return nil, err
		}
		ok, err := dt.CommitIsInScope(ctx, height, h)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if len(parentHashFilter) == 0 || height < minHeight {
			minHeight = height
		}
		parentHashFilter.Insert(h)
	}

	if len(parentHashFilter) == 0 {
		return dpi, nil
	}

	cmItr, err := commitwalk.GetTopologicalOrderIterator[*sql.Context](ctx, dt.ddb, []hash.Hash{headHash}, isResolvedCommit)
	if err != nil {
		return nil, err
	}
	dpi.cmItr = cmItr
	dpi.parentHashFilter = parentHashFilter
	dpi.minHeight = minHeight

	return dpi, nil
}

// partitionsForToCommits creates a [sql.PartitionIter] that pairs each in-scope
// entry in |hashes| and |commits| with its immediate parents, limiting rows to
// the primary key |ranges| when they are non-nil.
//
// Each entry references its parents directly, so in-scope entries are wrapped
// in a [doltdb.CommitSliceIter] and resolved lazily without walking the graph.
// Commits where the table does not exist are skipped so unrelated entries in
// the same lookup are still returned.
func (dt *DiffTable) partitionsForToCommits(ctx *sql.Context, hashes []hash.Hash, commits []*doltdb.Commit, ranges []prolly.Range) (sql.PartitionIter, error) {
	headHash, err := dt.HeadHash()
	if err != nil {
		return nil, err
	}

	dpi, err := dt.newDiffPartitionIter(ctx, ranges)
	if err != nil {
		return nil, err
	}
	dpi.skipMissingTarget = true

	inScopeHashes := make([]hash.Hash, 0, len(hashes))
	inScopeCommits := make([]*doltdb.Commit, 0, len(commits))

	for i, h := range hashes {
		// HashesToCommits marks the working root with headHash and a nil commit.
		if h == headHash && commits[i] == nil {
			if err := dt.queueWorkingPartition(ctx, dpi); err != nil {
				return nil, err
			}
			continue
		}

		cm := commits[i]
		height, err := cm.Height()
		if err != nil {
			return nil, err
		}
		ok, err := dt.CommitIsInScope(ctx, height, h)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}

		inScopeHashes = append(inScopeHashes, h)
		inScopeCommits = append(inScopeCommits, cm)
	}

	if len(inScopeCommits) == 0 {
		return dpi, nil
	}

	dpi.cmItr = doltdb.NewCommitSliceIter[*sql.Context](inScopeCommits, inScopeHashes)
	return dpi, nil
}

// newDiffPartitionIter initializes a diffPartitionIter for |ranges|.
func (dt *DiffTable) newDiffPartitionIter(ctx *sql.Context, ranges []prolly.Range) (*diffPartitionIter, error) {
	sf, err := SelectFuncForFilters(ctx, dt.partitionFilters)
	if err != nil {
		return nil, err
	}

	return &diffPartitionIter{
		tblName:    dt.tableName,
		selectFunc: sf,
		toSch:      dt.targetSch,
		fromSch:    dt.targetSch,
		ranges:     ranges,
	}, nil
}

// queueWorkingPartition queues the uncommitted working root diff against HEAD
// into |dpi| when the table differs from HEAD.
func (dt *DiffTable) queueWorkingPartition(ctx *sql.Context, dpi *diffPartitionIter) error {
	headHash, err := dt.HeadHash()
	if err != nil {
		return err
	}
	workingTblHash, _, err := dt.workingRoot.GetTableHash(ctx, dt.tableName)
	if err != nil {
		return err
	}
	workingInfo := TblInfoAtCommit{
		name:    doltdb.Working,
		tbl:     dt.table,
		tblHash: workingTblHash,
	}
	headInfo, err := tableInfoForCommit(ctx, dt.tableName, dt.head, headHash)
	if err != nil {
		return err
	}
	if dpi.cachedInfo != nil {
		dpi.cachedInfo[headHash] = headInfo
	}
	return dpi.queue(ctx, headInfo, workingInfo)
}

// isResolvedCommit reports whether |optCmt| holds a loaded commit rather than a
// ghost placeholder from a shallow clone.
func isResolvedCommit(optCmt *doltdb.OptionalCommit) (bool, error) {
	_, ok := optCmt.ToCommit()
	return ok, nil
}

// GetIndexes implements sql.IndexAddressable
func (dt *DiffTable) GetIndexes(ctx *sql.Context) ([]sql.Index, error) {
	return index.DoltDiffIndexesFromTable(ctx, "", dt.tableName.Name, dt.table)
}

// IndexedAccess implements sql.IndexAddressable
func (dt *DiffTable) IndexedAccess(ctx *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	nt := *dt
	return &nt
}

// PreciseMatch implements sql.IndexAddressable
func (dt *DiffTable) PreciseMatch() bool {
	return false
}

// SkipIndexCosting implements [sql.IndexSearchable]. Filters that
// LookupForExpressions does not use still go through index costing.
func (dt *DiffTable) SkipIndexCosting() bool {
	return false
}

// LookupForExpressions implements [sql.IndexSearchable]. When |exprs| limit a
// commit column to listed commits and the leading primary key columns of the
// same side of the diff to listed values, it returns a lookup on the
// to_commit_pks or from_commit_pks index, which reads only those commits and
// only those keys within each.
//
// Index costing would not choose that index. The to_pks and from_pks indexes
// are declared unique, so a primary key filter on them looks like a single row
// read, though such a lookup walks every commit reachable from HEAD. They stay
// unique so that joins on the primary key keep using lookup joins.
//
// Only expressions that name this table directly, rather than through an
// alias, are used, since the table does not know its alias. Every expression
// stays as a filter above the lookup.
func (dt *DiffTable) LookupForExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.IndexLookup, *sql.FuncDepSet, sql.Expression, bool, error) {
	keys := make(map[string][]*expression.Literal)
	for _, e := range exprs {
		col, lits, ok := dt.lookupLiteralsForExpression(ctx, e)
		if !ok {
			continue
		}
		// A second filter on the same column can only narrow the rows, so the first is enough for the lookup.
		if _, ok := keys[col]; !ok {
			keys[col] = lits
		}
	}
	if len(keys) == 0 {
		return sql.IndexLookup{}, nil, nil, false, nil
	}

	indexes, err := dt.GetIndexes(ctx)
	if err != nil {
		return sql.IndexLookup{}, nil, nil, false, err
	}
	for _, idx := range indexes {
		if idx.ID() != index.ToCommitPksIndexId && idx.ID() != index.FromCommitPksIndexId {
			continue
		}
		if lookup, ok := commitPksLookup(ctx, idx, keys); ok {
			return lookup, nil, expression.JoinAnd(exprs...), true, nil
		}
	}
	return sql.IndexLookup{}, nil, nil, false, nil
}

// commitPksLookup builds a lookup on |idx|, a commit column followed by primary
// key columns, from the literals in |keys|. It returns false unless |keys|
// cover the commit column and at least the first primary key column.
func commitPksLookup(ctx *sql.Context, idx sql.Index, keys map[string][]*expression.Literal) (sql.IndexLookup, bool) {
	b := sql.NewMySQLIndexBuilder(ctx, idx)
	numCols := 0
	for _, cet := range idx.ColumnExpressionTypes(ctx) {
		colExpr := strings.ToLower(cet.Expression)
		lits, ok := keys[colExpr[strings.LastIndex(colExpr, ".")+1:]]
		if !ok {
			break
		}
		keyTypes := make([]sql.Type, len(lits))
		vals := make([]interface{}, len(lits))
		convertible := true
		for i, lit := range lits {
			keyTypes[i] = lit.Type(ctx)
			if !sql.IsConvertibleKeyType(cet.Type, keyTypes[i]) {
				convertible = false
				break
			}
			vals[i] = lit.Value()
		}
		if !convertible {
			break
		}
		b = b.In(ctx, colExpr, keyTypes, vals)
		numCols++
	}
	if numCols < 2 {
		return sql.IndexLookup{}, false
	}

	lookup, err := b.Build(ctx)
	// A key that cannot be converted to its column's type, or that is out of the type's range, leaves the choice to
	// index costing. The builder marks out of range keys with a range that is not empty but that |idx| cannot support.
	if err != nil || lookup.IsEmpty() || !idx.CanSupport(ctx, lookup.Ranges.ToRanges()...) {
		return sql.IndexLookup{}, false
	}
	return lookup, true
}

// lookupLiteralsForExpression returns the lowercase column name and the
// literals |e| allows for it, if |e| is an equality or IN comparison between a
// column of this table and non-NULL literals.
func (dt *DiffTable) lookupLiteralsForExpression(ctx *sql.Context, e sql.Expression) (string, []*expression.Literal, bool) {
	var left, right sql.Expression
	switch e := e.(type) {
	case *expression.InTuple:
		left, right = e.Left(), e.Right()
	case *expression.HashInTuple:
		left, right = e.Left(), e.Right()
	case expression.Equality:
		if !e.RepresentsEquality() {
			return "", nil, false
		}
		left, right = e.Left(), e.Right()
		if _, ok := left.(*expression.Literal); ok {
			left, right = right, left
		}
	default:
		return "", nil, false
	}

	gf, ok := left.(*expression.GetField)
	if !ok || !strings.EqualFold(gf.Table(), dt.Name()) || !strings.EqualFold(gf.Database(), dt.dbName) {
		return "", nil, false
	}

	exprs := []sql.Expression{right}
	if tup, ok := right.(expression.Tuple); ok {
		exprs = tup
	}
	lits := make([]*expression.Literal, len(exprs))
	for i, e := range exprs {
		lit, ok := e.(*expression.Literal)
		if !ok || lit.Value() == nil {
			return "", nil, false
		}
		lits[i] = lit
	}
	return strings.ToLower(gf.Name()), lits, len(lits) > 0
}

type TblInfoAtCommit struct {
	date    *types.Timestamp
	tbl     *doltdb.Table
	name    string
	tblHash hash.Hash
}

func NewTblInfoAtCommit(name string, date *types.Timestamp, tbl *doltdb.Table, tblHash hash.Hash) TblInfoAtCommit {
	return TblInfoAtCommit{
		name: name, date: date, tbl: tbl, tblHash: tblHash,
	}
}

func (ti TblInfoAtCommit) IsEmpty() bool {
	return ti.name == ""
}

var _ sql.Partition = (*DiffPartition)(nil)

// DiffPartition data partitioned into pairs of table states which get compared
type DiffPartition struct {
	to       *doltdb.Table
	from     *doltdb.Table
	toName   string
	fromName string
	toDate   *types.Timestamp
	fromDate *types.Timestamp
	// fromSch and toSch are usually identical. It is the schema of the table at head.
	toSch   schema.Schema
	fromSch schema.Schema
	ranges  []prolly.Range
	// rangeSch is the schema whose primary key orders ranges. It is nil when
	// ranges is nil.
	rangeSch schema.Schema
	// suppressWarnings disables unmatched-row warnings for internal callers
	// such as dolt_column_diff.
	suppressWarnings bool
	// rekeyCache optionally caches rekeyed primary indexes across repeated
	// iterator creations for the same commit pair.
	rekeyCache *RekeyCache
}

// RekeyCache caches the most recent [diff.RekeyedIndexes] keyed by both sides'
// row-map and schema hashes so repeated lookups against the same commit pair
// do not rekey the table on every iterator creation.
type RekeyCache struct {
	mu        sync.Mutex
	key       [4]hash.Hash
	rekeyed   diff.RekeyedIndexes
	ok        bool
	warnedCtx *sql.Context
}

// Rekey returns cached [diff.RekeyedIndexes] when both row-map and schema
// hashes match, or computes and caches them via [diff.RekeyPrimaryIndexes].
// It also reports whether a warning was already emitted for |ctx| on this key.
func (c *RekeyCache) Rekey(ctx *sql.Context, from, to *doltdb.Table, fromIdx, toIdx durable.Index, fromSch, toSch schema.Schema) (diff.RekeyedIndexes, bool, error) {
	var key [4]hash.Hash
	var err error
	if key[0], err = fromIdx.HashOf(); err != nil {
		return diff.RekeyedIndexes{}, false, err
	}
	if key[1], err = toIdx.HashOf(); err != nil {
		return diff.RekeyedIndexes{}, false, err
	}
	if key[2], err = from.GetSchemaHash(ctx); err != nil {
		return diff.RekeyedIndexes{}, false, err
	}
	if key[3], err = to.GetSchemaHash(ctx); err != nil {
		return diff.RekeyedIndexes{}, false, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok && c.key == key {
		alreadyWarned := c.warnedCtx == ctx
		c.warnedCtx = ctx
		return c.rekeyed, alreadyWarned, nil
	}
	rekeyed, err := diff.RekeyPrimaryIndexes(ctx, fromIdx, toIdx, fromSch, toSch)
	if err != nil {
		return diff.RekeyedIndexes{}, false, err
	}
	c.key, c.rekeyed, c.ok, c.warnedCtx = key, rekeyed, true, ctx
	return rekeyed, false, nil
}

// WithRekeyCache attaches a shared [RekeyCache] to |dp|.
func (dp *DiffPartition) WithRekeyCache(cache *RekeyCache) *DiffPartition {
	dp.rekeyCache = cache
	return dp
}

// NewDiffPartition returns a [sql.Partition] that diffs |to| against |from|.
// Optional |ranges| narrow the diff to rows whose key, encoded under the
// primary key of |rangeSch|, falls in a range.
func NewDiffPartition(to, from *doltdb.Table, toName, fromName string, toDate, fromDate *types.Timestamp, toSch, fromSch schema.Schema, ranges []prolly.Range, rangeSch schema.Schema) *DiffPartition {
	return &DiffPartition{
		to:       to,
		from:     from,
		toName:   toName,
		fromName: fromName,
		toDate:   toDate,
		fromDate: fromDate,
		toSch:    toSch,
		fromSch:  fromSch,
		ranges:   ranges,
		rangeSch: rangeSch,
	}
}

func (dp DiffPartition) Key() []byte {
	// TODO: schema name
	return []byte(dp.toName + dp.fromName)
}

func (dp DiffPartition) GetRowIter(ctx *sql.Context) (sql.RowIter, error) {
	iter, err := newProllyDiffIter(ctx, dp, dp.fromSch, dp.toSch, dp.ranges)
	if errors.Is(err, diff.ErrPrimaryKeySetChanged) {
		if !dp.suppressWarnings {
			dp.warnUnrekeyable(ctx, err)
		}
		return sql.RowsToRowIter(), nil
	}
	return iter, err
}

// isDiffablePartition reports whether the commit pair in |dp| can be diffed,
// emitting a warning when the partition cannot be diffed unless warnings are
// suppressed.
func (dp *DiffPartition) isDiffablePartition(ctx *sql.Context) (bool, error) {
	// dp.to is nil when a table has been deleted previously. Stop processing
	// diffs so an older table with the same name is not mixed in.
	if dp.to == nil {
		if !dp.suppressWarnings {
			dp.warnUnrekeyable(ctx, nil)
		}
		return false, nil
	}

	// dp.from is nil when the to commit created a new table.
	if dp.from == nil {
		return true, nil
	}

	fromSch, err := dp.from.GetSchema(ctx)
	if err != nil {
		return false, err
	}

	toSch, err := dp.to.GetSchema(ctx)
	if err != nil {
		return false, err
	}

	err = diff.CheckRekeyable(fromSch, toSch)
	if errors.Is(err, diff.ErrPrimaryKeySetChanged) {
		if !dp.suppressWarnings {
			dp.warnUnrekeyable(ctx, err)
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (dp DiffPartition) warnUnrekeyable(ctx *sql.Context, rekeyErr error) {
	if rekeyErr != nil {
		ctx.Warn(PrimaryKeyChangeWarningCode, "cannot render full diff between commits %s and %s: %s", dp.fromName, dp.toName, rekeyErr.Error())
		return
	}
	ctx.Warn(PrimaryKeyChangeWarningCode, PrimaryKeyChangeWarning, dp.fromName, dp.toName)
}

type partitionSelectFunc func(*sql.Context, DiffPartition) (bool, error)

// SelectFuncForFilters compiles |filters| into a partitionSelectFunc that
// evaluates commit metadata predicates against each DiffPartition.
func SelectFuncForFilters(ctx *sql.Context, filters []sql.Expression) (partitionSelectFunc, error) {
	sch := sql.Schema{
		{Name: toCommit, Type: gmstypes.LongText},
		{Name: fromCommit, Type: gmstypes.LongText},
		{Name: toCommitDate, Type: gmstypes.Datetime},
		{Name: fromCommitDate, Type: gmstypes.Datetime},
	}

	expFunc, err := expreval.ExpressionFuncFromSQLExpressions(ctx, sch, filters)
	if err != nil {
		return nil, err
	}

	return func(ctx *sql.Context, partition DiffPartition) (bool, error) {
		var fromName, toDate, fromDate interface{}
		if partition.fromName != "" {
			fromName = partition.fromName
		}
		if partition.toDate != nil {
			toDate = time.Time(*partition.toDate)
		}
		if partition.fromDate != nil {
			fromDate = time.Time(*partition.fromDate)
		}
		row := sql.Row{partition.toName, fromName, toDate, fromDate}
		return expFunc(ctx, row)
	}, nil
}

var _ sql.PartitionIter = &diffPartitionIter{}

// diffPartitionIter iterates DiffPartition values across commit-parent pairs.
type diffPartitionIter struct {
	tblName          doltdb.TableName
	cmItr            doltdb.CommitItr[*sql.Context]
	toSch            schema.Schema
	fromSch          schema.Schema
	selectFunc       partitionSelectFunc
	parentHashFilter hash.HashSet
	cachedInfo       map[hash.Hash]TblInfoAtCommit
	ranges           []prolly.Range
	buf              []DiffPartition
	// minHeight halts Next on the first commit at or below this height.
	minHeight uint64
	// skipMissingTarget skips commits where the table is absent.
	skipMissingTarget bool
	stopNext          bool
}

// Next implements [sql.PartitionIter], advancing the commit iterator to yield
// each matching DiffPartition.
//
// Partitions are buffered when a commit yields multiple parent edges (such as a
// merge commit) or when the uncommitted working root diff is queued upfront.
//
// If primary key definitions or types differ across a partition, Next emits a
// warning. A partition with mappable keys is returned before halting subsequent
// calls with [io.EOF] so older incompatible commits are not diffed.
func (dpi *diffPartitionIter) Next(ctx *sql.Context) (sql.Partition, error) {
	if dpi.stopNext {
		return nil, io.EOF
	}

	for {
		if len(dpi.buf) > 0 {
			next := dpi.buf[0]
			dpi.buf = dpi.buf[1:]

			isDiffable, err := next.isDiffablePartition(ctx)
			if err != nil {
				return nil, err
			}

			if !isDiffable {
				dpi.stopNext = true
				return nil, io.EOF
			}

			return next, nil
		}

		if dpi.cmItr == nil {
			return nil, io.EOF
		}

		cmHash, optCmt, _, height, err := dpi.cmItr.Next(ctx)
		if err != nil {
			return nil, err
		}
		if dpi.minHeight > 0 && height <= dpi.minHeight {
			return nil, io.EOF
		}
		cm, ok := optCmt.ToCommit()
		if !ok {
			return nil, doltdb.ErrGhostCommitRuntimeFailure
		}

		if err := dpi.queueForCommit(ctx, cmHash, cm); err != nil {
			return nil, err
		}
	}
}

// Close implements [sql.PartitionIter].
func (dpi *diffPartitionIter) Close(*sql.Context) error {
	return nil
}

// queueForCommit pairs |cm| at |cmHash| with each reachable parent and queues a
// DiffPartition whenever the table differs.
//
// When every parent of |cm| is a ghost commit from a shallow clone, |cm| is
// diffed once against an empty table with no parent commit so all rows appear
// as added. When |cm| has both resolved and ghost parents, only the resolved
// parents are diffed and ghost edges are skipped.
func (dpi *diffPartitionIter) queueForCommit(ctx *sql.Context, cmHash hash.Hash, cm *doltdb.Commit) error {
	phs, err := cm.ParentHashes(ctx)
	if err != nil {
		return err
	}

	var toInfo TblInfoAtCommit
	var hasRealParent, hasGhostParent bool
	for i, ph := range phs {
		if dpi.parentHashFilter != nil && !dpi.parentHashFilter.Has(ph) {
			continue
		}
		// Delay loading |cm|'s table until a parent passes the filter.
		if toInfo.IsEmpty() {
			if info, ok := dpi.cachedInfo[cmHash]; ok {
				toInfo = info
				delete(dpi.cachedInfo, cmHash)
			} else {
				toInfo, err = tableInfoForCommit(ctx, dpi.tblName, cm, cmHash)
				if err != nil {
					return err
				}
			}
			if dpi.skipMissingTarget && toInfo.tbl == nil {
				return nil
			}
		}
		optParent, err := cm.GetParent(ctx, i)
		if err != nil {
			return err
		}
		parentCm, ok := optParent.ToCommit()
		if !ok {
			hasGhostParent = true
			continue
		}
		hasRealParent = true
		fromInfo, ok := dpi.cachedInfo[optParent.Addr]
		if !ok {
			fromInfo, err = tableInfoForCommit(ctx, dpi.tblName, parentCm, optParent.Addr)
			if err != nil {
				return err
			}
			if dpi.cachedInfo != nil {
				dpi.cachedInfo[optParent.Addr] = fromInfo
			}
		}
		if err := dpi.queue(ctx, fromInfo, toInfo); err != nil {
			return err
		}
	}
	if hasGhostParent && !hasRealParent {
		return dpi.queue(ctx, TblInfoAtCommit{}, toInfo)
	}
	return nil
}

// queue appends a DiffPartition for |fromInfo| and |toInfo| to the buffer when
// the table changed and satisfies the configured partition filters.
func (dpi *diffPartitionIter) queue(ctx *sql.Context, fromInfo, toInfo TblInfoAtCommit) error {
	if toInfo.tblHash == fromInfo.tblHash {
		return nil
	}
	partition := *NewDiffPartition(
		toInfo.tbl, fromInfo.tbl,
		toInfo.name, fromInfo.name,
		toInfo.date, fromInfo.date,
		dpi.toSch, dpi.fromSch,
		dpi.ranges, dpi.toSch,
	)
	selected, err := dpi.selectFunc(ctx, partition)
	if err != nil || !selected {
		return err
	}
	dpi.buf = append(dpi.buf, partition)
	return nil
}

// tableInfoForCommit loads the TblInfoAtCommit for |tableName| at |cm| and
// commit address |hs|.
//
// Commit metadata is still returned with a nil table and zero hash when
// |tableName| is absent in |cm|. That allows table creation to diff against a
// nil parent table, while full scans halt on a nil child table and lookups
// skip absent-table commits.
func tableInfoForCommit(ctx *sql.Context, tableName doltdb.TableName, cm *doltdb.Commit, hs hash.Hash) (TblInfoAtCommit, error) {
	r, err := cm.GetRootValue(ctx)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	tbl, correctedName, ok, err := doltdb.GetTableInsensitive(ctx, r, tableName)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	var tblHash hash.Hash
	if ok {
		resolvedName := doltdb.TableName{Name: correctedName, Schema: tableName.Schema}
		tblHash, _, err = r.GetTableHash(ctx, resolvedName)
		if err != nil {
			return TblInfoAtCommit{}, err
		}
	}

	meta, err := cm.GetCommitMeta(ctx)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	ts := types.Timestamp(meta.Committer.Date.Time())
	return NewTblInfoAtCommit(hs.String(), &ts, tbl, tblHash), nil
}

// GetDiffTableSchemaAndJoiner returns the schema for the diff table given a
// target schema for a row |sch|. In the old storage format, it also returns the
// associated joiner.
func GetDiffTableSchemaAndJoiner(fromSch, toSch schema.Schema) (diffTableSchema schema.Schema, err error) {
	return CalculateDiffSchema(fromSch, toSch)
}

// expandFromToSchemas converts input schemas to schemas appropriate for diffs. One argument must be
// non-nil. If one is null, the result will be the columns of the non-nil argument.
func expandFromToSchemas(fromSch, toSch schema.Schema) (newFromSch, newToSch schema.Schema, err error) {
	var fromClmCol, toClmCol *schema.ColCollection
	if fromSch == nil && toSch == nil {
		return nil, nil, errors.New("non-nil argument required to CalculateDiffSchema")
	} else if fromSch == nil {
		fromClmCol = toSch.GetAllCols()
		toClmCol = toSch.GetAllCols()
	} else if toSch == nil {
		toClmCol = fromSch.GetAllCols()
		fromClmCol = fromSch.GetAllCols()
	} else {
		fromClmCol = fromSch.GetAllCols()
		toClmCol = toSch.GetAllCols()
	}

	fromClmCol = fromClmCol.Append(
		schema.NewColumn("commit", schema.DiffCommitTag, types.StringKind, false),
		schema.NewColumn("commit_date", schema.DiffCommitDateTag, types.TimestampKind, false))
	newFromSch = schema.MustSchemaFromCols(fromClmCol)

	toClmCol = toClmCol.Append(
		schema.NewColumn("commit", schema.DiffCommitTag, types.StringKind, false),
		schema.NewColumn("commit_date", schema.DiffCommitDateTag, types.TimestampKind, false))
	newToSch = schema.MustSchemaFromCols(toClmCol)

	return
}

// CalculateDiffSchema returns the schema for the dolt_diff table based on the schemas from the from and to tables.
// Either may be nil, in which case the nil argument will use the schema of the non-nil argument
func CalculateDiffSchema(fromSch, toSch schema.Schema) (schema.Schema, error) {
	fromSch, toSch, err := expandFromToSchemas(fromSch, toSch)
	if err != nil {
		return nil, err
	}

	cols := make([]schema.Column, toSch.GetAllCols().Size()+fromSch.GetAllCols().Size()+1)

	i := 0
	err = toSch.GetAllCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		toCol, err := schema.NewColumnWithTypeInfo(diff.ToColNamer(col.Name), uint64(i), col.TypeInfo, false, col.Default, false, col.Comment)
		if err != nil {
			return true, err
		}
		cols[i] = toCol
		i++
		return false, nil
	})
	if err != nil {
		return nil, err
	}

	j := toSch.GetAllCols().Size()
	err = fromSch.GetAllCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		fromCol, err := schema.NewColumnWithTypeInfo(diff.FromColNamer(col.Name), uint64(j), col.TypeInfo, false, col.Default, false, col.Comment)
		if err != nil {
			return true, err
		}
		cols[j] = fromCol

		j++
		return false, nil
	})
	if err != nil {
		return nil, err
	}

	cols[len(cols)-1] = schema.NewColumn(diffTypeColName, schema.DiffTypeTag, types.StringKind, false)

	return schema.UnkeyedSchemaFromCols(schema.NewColCollection(cols...)), nil
}
