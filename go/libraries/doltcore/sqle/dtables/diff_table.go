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
	"sync"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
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
	partitionFilters []sql.Expression
	headHash         hash.Hash
}

var PrimaryKeyChangeWarning = "cannot render full diff between commits %s and %s due to primary key set change"

const unpairedRowsWarning = "some rows have a duplicate or NULL primary key across the primary key change between commits %s and %s, so they are reported as removed and added rather than modified"

const noCommonKeyWarning = "the primary key changed between commits %s and %s in a way that no row can pair across, so every row is reported as removed and added"

const PrimaryKeyChangeWarningCode = mysql.ERUnknownError

// WarnUnmatched warns once for each kind of unmatched rows in the diff between
// commits from and to described by unmatched.
//
// The warnings name no table, so each covers every table of the diff.
func WarnUnmatched(ctx *sql.Context, unmatched diff.UnmatchedRows, from, to string) {
	if unmatched.Has(diff.UnmatchedKeyConflict) {
		ctx.Warn(PrimaryKeyChangeWarningCode, unpairedRowsWarning, from, to)
	}
	if unmatched.Has(diff.UnmatchedDisjointKeys) {
		ctx.Warn(PrimaryKeyChangeWarningCode, noCommonKeyWarning, from, to)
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

func (dt *DiffTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	return dt.PartitionRanges(ctx, nil)
}

func (dt *DiffTable) PartitionRanges(ctx *sql.Context, ranges []prolly.Range) (sql.PartitionIter, error) {
	cmItr := doltdb.CommitItrForRoots[*sql.Context](dt.ddb, dt.head)

	sf, err := SelectFuncForFilters(ctx, dt.partitionFilters)
	if err != nil {
		return nil, err
	}

	table, exists, err := dt.workingRoot.GetTable(ctx, dt.tableName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("table: %s does not exist", dt.tableName.String())
	}

	wrTblHash, _, err := dt.workingRoot.GetTableHash(ctx, dt.tableName)
	if err != nil {
		return nil, err
	}

	cmHash, _, _, _, err := cmItr.Next(ctx)
	if err != nil {
		return nil, err
	}

	cmHashToTblInfo := make(map[hash.Hash]TblInfoAtCommit)
	cmHashToTblInfo[cmHash] = TblInfoAtCommit{name: "WORKING", tbl: table, tblHash: wrTblHash}

	err = cmItr.Reset(ctx)
	if err != nil {
		return nil, err
	}

	return &DiffPartitions{
		tblName:         dt.tableName,
		cmItr:           cmItr,
		cmHashToTblInfo: cmHashToTblInfo,
		selectFunc:      sf,
		toSch:           dt.targetSch,
		fromSch:         dt.targetSch,
		ranges:          ranges,
	}, nil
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
		return dt.toCommitLookupPartitions(ctx, hashes, commits)
	case index.FromCommitIndexId:
		hs, ok := index.LookupToPointSelectStr(lookup)
		if !ok {
			return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
		}
		hashes, commits, _ := index.HashesToCommits(ctx, dt.ddb, hs, nil, false)
		if len(hashes) == 0 {
			return sql.PartitionsToPartitionIter(), nil
		}
		return dt.fromCommitLookupPartitions(ctx, hashes, commits)
	default:
		ranges, err := index.ProllyRangesFromIndexLookup(ctx, lookup)
		if err != nil {
			return nil, err
		}
		return dt.PartitionRanges(ctx, ranges)
	}
}

// fromCommitLookupPartitions creates a diff partition iterator for a set
// of commits. The structure of the iter requires we pre-populate the
// children of from_commit for diffing. We walk the commit graph looking
// for commits that reference |from_commit| as a parent, and forward populate
// for the |from_commit| diff partitions we will iterate.
// TODO the structure of the diff iterator doesn't appear to accommodate
// several children for a parent hash.
func (dt *DiffTable) fromCommitLookupPartitions(ctx *sql.Context, hashes []hash.Hash, commits []*doltdb.Commit) (sql.PartitionIter, error) {
	tbl, ok, err := dt.workingRoot.GetTable(ctx, dt.tableName)
	if err != nil {
		return nil, err
	} else if !ok {
		return nil, fmt.Errorf("table: %s does not exist", dt.tableName.String())
	}

	var parentHashes []hash.Hash
	cmHashToTblInfo := make(map[hash.Hash]TblInfoAtCommit)
	var pCommits []*doltdb.Commit
	for i, hs := range hashes {
		headHash, err := dt.head.HashOf()
		if err != nil {
			return nil, err
		}
		if hs.Equal(headHash) {
			// If from_commit specifies the 'HEAD' commit, we need to include
			// the working root in the parent commits because 'WORKING' is one step
			// above 'HEAD'.
			wrTblHash, _, err := dt.workingRoot.GetTableHash(ctx, dt.tableName)
			if err != nil {
				return nil, err
			}
			toCmInfo := TblInfoAtCommit{name: "WORKING", tbl: tbl, tblHash: wrTblHash}
			cmHashToTblInfo[hs] = toCmInfo
			parentHashes = append(parentHashes, hs)
			pCommits = append(pCommits, dt.head)
			continue
		}

		cm := commits[i]

		// scope check
		height, err := cm.Height()
		if err != nil {
			return nil, err
		}

		childCm, childHs, err := dt.scanHeightForChild(ctx, hs, height+1)
		if err != nil {
			return nil, err
		}
		if childCm == nil {
			// non-linear commit graph, fallback to top-down scan
			childCm, childHs, err = dt.reverseIterForChild(ctx, hs)
			if err != nil {
				return nil, err
			}
		}

		if childCm != nil {
			ti, err := tableInfoForCommit(ctx, dt.tableName, childCm, childHs)
			if err != nil {
				return nil, err
			}
			cmHashToTblInfo[hs] = ti
			parentHashes = append(parentHashes, hs)
			pCommits = append(pCommits, cm)
		}
	}

	if len(parentHashes) == 0 {
		return sql.PartitionsToPartitionIter(), nil
	}

	sf, err := SelectFuncForFilters(ctx, dt.partitionFilters)
	if err != nil {
		return nil, err
	}

	cmItr := doltdb.NewCommitSliceIter[*sql.Context](pCommits, parentHashes)

	return &DiffPartitions{
		tblName:         dt.tableName,
		cmItr:           cmItr,
		cmHashToTblInfo: cmHashToTblInfo,
		selectFunc:      sf,
		toSch:           dt.targetSch,
		fromSch:         dt.targetSch,
	}, nil
}

// scanHeightForChild searches for a child commit that references a target parent hash
// at a specific height. This is an optimization for the common case where a parent and
// its child are one level apart, and there is no branching that creates the potential
// for a child higher in the graph.
func (dt *DiffTable) scanHeightForChild(ctx *sql.Context, parent hash.Hash, height uint64) (*doltdb.Commit, hash.Hash, error) {
	a, err := dt.HeadAncestry(ctx)
	if err != nil {
		return nil, hash.Hash{}, err
	}
	iter, err := a.IterHeight(ctx, height)
	if err != nil {
		return nil, hash.Hash{}, err
	}
	var childHs hash.Hash
	var childCm *doltdb.Commit
	var cnt int
	for {
		k, _, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, hash.Hash{}, err
		}
		cnt++
		if cnt > 1 {
			return nil, hash.Hash{}, nil
		}

		c, err := doltdb.HashToCommit(ctx, dt.ddb.ValueReadWriter(), dt.ddb.NodeStore(), k.Addr())
		phs, err := c.ParentHashes(ctx)
		if err != nil {
			return nil, hash.Hash{}, err
		}
		for _, ph := range phs {
			if ph == parent {
				childCm = c
				childHs = k.Addr()
				break
			}
		}
	}
	return childCm, childHs, nil
}

// reverseIterForChild finds the commit with the largest height that
// is a child of the |parent| hash, or nil if no commit is found.
func (dt *DiffTable) reverseIterForChild(ctx *sql.Context, parent hash.Hash) (*doltdb.Commit, hash.Hash, error) {
	iter := doltdb.CommitItrForRoots[*sql.Context](dt.ddb, dt.head)
	for {
		childHs, optCmt, _, _, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil, hash.Hash{}, nil
		} else if err != nil {
			return nil, hash.Hash{}, err
		}

		childCm, ok := optCmt.ToCommit()
		if !ok {
			// Should have been caught above from the Next() call on the iter. This is a runtime error.
			return nil, hash.Hash{}, doltdb.ErrGhostCommitRuntimeFailure
		}

		phs, err := childCm.ParentHashes(ctx)
		if err != nil {
			return nil, hash.Hash{}, err
		}
		for _, ph := range phs {
			if ph == parent {
				return childCm, childHs, nil
			}
		}
	}
}

func tableInfoForCommit(ctx *sql.Context, tableName doltdb.TableName, cm *doltdb.Commit, hs hash.Hash) (TblInfoAtCommit, error) {
	r, err := cm.GetRootValue(ctx)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	tbl, exists, err := r.GetTable(ctx, tableName)
	if err != nil {
		return TblInfoAtCommit{}, err
	}
	if !exists {
		return TblInfoAtCommit{}, nil
	}

	tblHash, _, err := r.GetTableHash(ctx, tableName)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	meta, err := cm.GetCommitMeta(ctx)
	if err != nil {
		return TblInfoAtCommit{}, err
	}

	ts := types.Timestamp(meta.Committer.Date.Time())
	return NewTblInfoAtCommit(hs.String(), &ts, tbl, tblHash), nil
}

// toCommitLookupPartitions creates a diff partition iterator for a set of
// commits. The structure of the iter requires we pre-populate the parents
// of to_commit for diffing.
func (dt *DiffTable) toCommitLookupPartitions(ctx *sql.Context, hashes []hash.Hash, commits []*doltdb.Commit) (sql.PartitionIter, error) {
	t, ok, err := dt.workingRoot.GetTable(ctx, dt.tableName)
	if err != nil {
		return nil, err
	} else if !ok {
		return nil, fmt.Errorf("table: %s does not exist", dt.tableName.String())
	}

	working, err := dt.head.HashOf()
	if err != nil {
		return nil, err
	}

	var parentHashes []hash.Hash
	cmHashToTblInfo := make(map[hash.Hash]TblInfoAtCommit)
	var pCommits []*doltdb.Commit
	for i, hs := range hashes {
		cm := commits[i]

		var toCmInfo TblInfoAtCommit
		if hs == working && cm == nil {
			wrTblHash, _, err := dt.workingRoot.GetTableHash(ctx, dt.tableName)
			if err != nil {
				return nil, err
			}

			toCmInfo = TblInfoAtCommit{name: "WORKING", tbl: t, tblHash: wrTblHash}
			cmHashToTblInfo[hs] = toCmInfo
			parentHashes = append(parentHashes, hs)
			pCommits = append(pCommits, dt.head)
			continue
		}

		// scope check
		height, err := cm.Height()
		if err != nil {
			return nil, err
		}
		ok, err = dt.CommitIsInScope(ctx, height, hs)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}

		ti, err := tableInfoForCommit(ctx, dt.tableName, cm, hs)
		if err != nil {
			return nil, err
		}
		if ti.IsEmpty() {
			continue
		}

		ph, err := cm.ParentHashes(ctx)
		if err != nil {
			return nil, err
		}

		for i, pj := range ph {
			optCmt, err := cm.GetParent(ctx, i)
			if err != nil {
				return nil, err
			}
			pc, ok := optCmt.ToCommit()
			if !ok {
				return nil, doltdb.ErrGhostCommitEncountered
			}

			cmHashToTblInfo[pj] = toCmInfo
			cmHashToTblInfo[pj] = ti
			pCommits = append(pCommits, pc)
		}
		parentHashes = append(parentHashes, ph...)
	}

	if len(parentHashes) == 0 {
		return sql.PartitionsToPartitionIter(), nil
	}

	sf, err := SelectFuncForFilters(ctx, dt.partitionFilters)
	if err != nil {
		return nil, err
	}

	cmItr := doltdb.NewCommitSliceIter[*sql.Context](pCommits, parentHashes)

	return &DiffPartitions{
		tblName:         dt.tableName,
		cmItr:           cmItr,
		cmHashToTblInfo: cmHashToTblInfo,
		selectFunc:      sf,
		toSch:           dt.targetSch,
		fromSch:         dt.targetSch,
	}, nil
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
	ranges []prolly.Range
	// rangeSch is the schema whose primary key orders ranges. It is nil
	// when ranges is nil.
	rangeSch schema.Schema
	// plan holds the key-match plan computed by isDiffablePartition so
	// newProllyDiffIter does not re-derive it.
	plan *diff.KeyMatchPlan
	// suppressWarnings disables unmatched-row warnings for internal callers
	// such as dolt_column_diff.
	suppressWarnings bool
	// alignmentCache optionally caches the aligned maps across repeated
	// iterator creations for the same table pair.
	alignmentCache *AlignmentCache
}

// AlignmentCache caches the most recent primary-key alignment keyed by both
// sides' row-map and schema hashes so repeated lookups against the same commit
// pair do not rekey the table on every iterator creation.
type AlignmentCache struct {
	mu          sync.Mutex
	fromHash    hash.Hash
	toHash      hash.Hash
	fromSchHash hash.Hash
	toSchHash   hash.Hash
	aligned     diff.Alignment
	valid       bool
}

// Align returns the cached alignment when both row-map and schema hashes match,
// or computes and caches it via diff.AlignWithPlan.
func (c *AlignmentCache) Align(ctx context.Context, plan diff.KeyMatchPlan, from, to prolly.Map, fromSch, toSch schema.Schema, fromSchHash, toSchHash hash.Hash) (diff.Alignment, error) {
	var fh, th hash.Hash
	if from.Node() != nil {
		fh = from.HashOf()
	}
	if to.Node() != nil {
		th = to.HashOf()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.valid && c.fromHash == fh && c.toHash == th && c.fromSchHash == fromSchHash && c.toSchHash == toSchHash {
		return c.aligned, nil
	}
	aligned, err := diff.AlignWithPlan(ctx, plan, from, to, fromSch, toSch)
	if err != nil {
		return diff.Alignment{}, err
	}
	c.fromHash, c.toHash = fh, th
	c.fromSchHash, c.toSchHash = fromSchHash, toSchHash
	c.aligned, c.valid = aligned, true
	return aligned, nil
}

// WithAlignmentCache attaches a shared AlignmentCache to dp.
func (dp *DiffPartition) WithAlignmentCache(cache *AlignmentCache) *DiffPartition {
	dp.alignmentCache = cache
	return dp
}

// NewDiffPartition returns a sql.Partition that diffs to against from.
// Optional ranges narrow the diff to rows whose key, encoded under the primary
// key of rangeSch, falls in a range. Nil ranges diff every row.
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
	if schema.IsPrimaryKeyAlignmentError(err) {
		if !dp.suppressWarnings {
			dp.warnUnalignable(ctx, err)
		}
		return sql.RowsToRowIter(), nil
	}
	return iter, err
}

func (dp DiffPartition) warnUnalignable(ctx *sql.Context, alignErr error) {
	if alignErr != nil {
		ctx.Warn(PrimaryKeyChangeWarningCode, PrimaryKeyChangeWarning+": %s", dp.fromName, dp.toName, alignErr.Error())
		return
	}
	ctx.Warn(PrimaryKeyChangeWarningCode, PrimaryKeyChangeWarning, dp.fromName, dp.toName)
}

// isDiffablePartition reports whether the partition can be diffed and returns
// the diff.KeyMatchPlan for newProllyDiffIter. When not diffable due to an
// unalignable primary key change, alignErr holds the specific reason.
func (dp DiffPartition) isDiffablePartition(ctx *sql.Context) (diff.KeyMatchPlan, error, bool, error) {
	// dp.to is nil when a table has been deleted previously. In this case, we return
	// false, to stop processing diffs, since that previously deleted table is considered
	// a logically different table and we don't want to mix the diffs together.
	if dp.to == nil {
		return diff.KeyMatchPlan{}, nil, false, nil
	}

	// dp.from is nil when the to commit created a new table
	if dp.from == nil {
		return diff.KeyMatchPlan{Mode: diff.KeyMatchDirect}, nil, true, nil
	}

	fromSch, err := dp.from.GetSchema(ctx)
	if err != nil {
		return diff.KeyMatchPlan{}, nil, false, err
	}

	toSch, err := dp.to.GetSchema(ctx)
	if err != nil {
		return diff.KeyMatchPlan{}, nil, false, err
	}

	plan, err := diff.PlanKeyMatch(fromSch, toSch)
	if err != nil {
		if schema.IsPrimaryKeyAlignmentError(err) {
			return diff.KeyMatchPlan{}, err, false, nil
		}
		return diff.KeyMatchPlan{}, nil, false, err
	}
	return plan, nil, true, nil
}

type partitionSelectFunc func(*sql.Context, DiffPartition) (bool, error)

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
		var toDate, fromDate interface{}
		if partition.toDate != nil {
			toDate = time.Time(*partition.toDate)
		}
		if partition.fromDate != nil {
			fromDate = time.Time(*partition.fromDate)
		}
		row := sql.Row{partition.toName, partition.fromName, toDate, fromDate}
		return expFunc(ctx, row)
	}, nil
}

var _ sql.PartitionIter = &DiffPartitions{}

// DiffPartitions a collection of partitions. Implements PartitionItr
type DiffPartitions struct {
	cmItr           doltdb.CommitItr[*sql.Context]
	toSch           schema.Schema
	fromSch         schema.Schema
	cmHashToTblInfo map[hash.Hash]TblInfoAtCommit
	selectFunc      partitionSelectFunc
	tblName         doltdb.TableName
	ranges          []prolly.Range
	done            bool
}

// processCommit is called in a commit iteration loop. Adds partitions when it finds a commit and its parent that have
// different values for the hash of the table being looked at.
func (dps *DiffPartitions) processCommit(ctx *sql.Context, cmHash hash.Hash, cm *doltdb.Commit, root doltdb.RootValue, tbl *doltdb.Table) (*DiffPartition, error) {
	tblHash, _, err := root.GetTableHash(ctx, dps.tblName)

	if err != nil {
		return nil, err
	}

	toInfoForCommit := dps.cmHashToTblInfo[cmHash]
	cmHashStr := cmHash.String()
	meta, err := cm.GetCommitMeta(ctx)

	if err != nil {
		return nil, err
	}

	ts := types.Timestamp(meta.Committer.Date.Time())

	var nextPartition *DiffPartition
	if tblHash != toInfoForCommit.tblHash {
		partition := DiffPartition{
			to:       toInfoForCommit.tbl,
			from:     tbl,
			toName:   toInfoForCommit.name,
			fromName: cmHashStr,
			toDate:   toInfoForCommit.date,
			fromDate: &ts,
			fromSch:  dps.fromSch,
			toSch:    dps.toSch,
			ranges:   dps.ranges,
			rangeSch: dps.toSch,
		}
		selected, err := dps.selectFunc(ctx, partition)

		if err != nil {
			return nil, err
		}

		if selected {
			nextPartition = &partition
		}
	}

	newInfo := TblInfoAtCommit{name: cmHashStr, date: &ts, tbl: tbl, tblHash: tblHash}
	parentHashes, err := cm.ParentHashes(ctx)

	if err != nil {
		return nil, err
	}

	for _, h := range parentHashes {
		dps.cmHashToTblInfo[h] = newInfo
	}

	return nextPartition, nil
}

func (dps *DiffPartitions) Next(ctx *sql.Context) (sql.Partition, error) {
	if dps.done {
		return nil, io.EOF
	}
	for {
		cmHash, optCmt, _, _, err := dps.cmItr.Next(ctx)
		if err != nil {
			return nil, err
		}
		cm, ok := optCmt.ToCommit()
		if !ok {
			// Should have been caught above from the Next() call on the iter. This is a runtime error.
			return nil, doltdb.ErrGhostCommitRuntimeFailure
		}

		root, err := cm.GetRootValue(ctx)

		if err != nil {
			return nil, err
		}

		tbl, _, _, err := doltdb.GetTableInsensitive(ctx, root, dps.tblName)

		if err != nil {
			return nil, err
		}

		next, err := dps.processCommit(ctx, cmHash, cm, root, tbl)

		if err != nil {
			return nil, err
		}

		if next != nil {
			// If we can't diff this commit with its parent, don't traverse any lower
			plan, alignErr, isDiffable, err := next.isDiffablePartition(ctx)
			if err != nil {
				return nil, err
			}

			if !isDiffable {
				dps.done = true
				next.warnUnalignable(ctx, alignErr)
				return nil, io.EOF
			}

			next.plan = &plan
			return *next, nil
		}
	}
}

func (dps *DiffPartitions) Close(*sql.Context) error {
	return nil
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
