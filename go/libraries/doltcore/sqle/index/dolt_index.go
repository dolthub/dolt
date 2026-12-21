// Copyright 2020-2021 Dolthub, Inc.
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

package index

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/vector"
	"github.com/dolthub/go-mysql-server/sql/fulltext"
	"github.com/dolthub/go-mysql-server/sql/sets"
	sqltypes "github.com/dolthub/go-mysql-server/sql/types"
	vttypes "github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

const (
	CommitHashIndexId = "commit_hash"
	ToCommitIndexId   = "to_commit"
	FromCommitIndexId = "from_commit"
	// ToCommitPksIndexId and FromCommitPksIndexId name the dolt_diff_<table> indexes on a commit column followed by
	// the primary key columns of the same side of the diff.
	ToCommitPksIndexId   = "to_commit_pks"
	FromCommitPksIndexId = "from_commit_pks"
)

type DoltTableable interface {
	DoltTable(*sql.Context) (*doltdb.Table, error)
	DataCacheKey(*sql.Context) (doltdb.DataCacheKey, bool, error)
}

// PendingRowsTable is implemented by tables whose rows can include edits that have not been materialized into a
// doltdb.Table.
type PendingRowsTable interface {
	// PendingRows returns views of the table's rows that include its pending edits, or nil if it has none, or if
	// they can't be read without materializing them. In that case, DoltTable materializes them.
	PendingRows(*sql.Context) (*PendingRows, error)
}

// PendingRows holds read-only views of a table's indexes, including edits that have not been materialized into a
// doltdb.Table.
type PendingRows struct {
	// Key identifies the edits included in the views, and changes whenever they do.
	Key       doltdb.DataCacheKey
	Primary   prolly.MapView
	Secondary map[string]prolly.MapView
}

type DoltIndex interface {
	sql.FilteredIndex
	sql.OrderedIndex
	fulltext.Index
	Schema() schema.Schema
	IndexSchema() schema.Schema
	Format() *types.NomsBinFormat
	IsPrimaryKey() bool

	coversColumnsByTag(s *durableIndexState, columns []uint64) bool
}

func NewCommitIndex(i *doltIndex) *CommitIndex {
	return &CommitIndex{doltIndex: i}
}

type CommitIndex struct {
	*doltIndex
}

// CanSupportOrderBy implements the interface sql.Index.
func (p *CommitIndex) CanSupportOrderBy(_ sql.Expression) bool {
	return false
}

func (p *CommitIndex) CanSupport(c *sql.Context, ranges ...sql.Range) bool {
	var selects []string
	for _, r := range ranges {
		mysqlRange, ok := r.(sql.MySQLRange)
		if !ok {
			return false
		}
		if len(mysqlRange) != 1 {
			return false
		}
		lb, ok := mysqlRange[0].LowerBound.(sql.Below)
		if !ok {
			return false
		}
		lk, ok := lb.Key.(string)
		if !ok {
			return false
		}
		ub, ok := mysqlRange[0].UpperBound.(sql.Above)
		if !ok {
			return false
		}
		uk, ok := ub.Key.(string)
		if uk != lk {
			return false
		}
		selects = append(selects, uk)
	}
	return true
}

var _ DoltIndex = (*CommitIndex)(nil)

// CommitPksIndex is a dolt_diff_<table> index on a commit column followed by the primary key columns. Like
// CommitIndex, it supports only ranges on a single commit, since a lookup over a range of commits reads every commit
// and is no cheaper than a table scan.
type CommitPksIndex struct {
	*doltIndex
}

// CanSupportOrderBy implements the interface sql.Index.
func (p *CommitPksIndex) CanSupportOrderBy(_ sql.Expression) bool {
	return false
}

// CanSupport implements the interface sql.Index.
func (p *CommitPksIndex) CanSupport(ctx *sql.Context, ranges ...sql.Range) bool {
	for _, r := range ranges {
		mysqlRange, ok := r.(sql.MySQLRange)
		if !ok || len(mysqlRange) == 0 {
			return false
		}

		commitRange := mysqlRange[0]
		if commitRange.Type() != sql.RangeType_ClosedClosed {
			return false
		}

		lowerKey, isString := sql.GetMySQLRangeCutKey(commitRange.LowerBound).(string)
		if !isString || lowerKey != sql.GetMySQLRangeCutKey(commitRange.UpperBound) {
			return false
		}
	}
	return true
}

var _ DoltIndex = (*CommitPksIndex)(nil)

func DoltDiffIndexesFromTable(ctx context.Context, db, tbl string, t *doltdb.Table) (indexes []sql.Index, err error) {
	sch, err := t.GetSchema(ctx)
	if err != nil {
		return nil, err
	}

	// Currently, only support diffs on tables with primary keys, panic?
	if schema.IsKeyless(sch) {
		return nil, nil
	}

	tableRows, err := t.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	keyBld := keyBuilderForIndex(tableRows)

	cols := sch.GetPKCols().GetColumns()

	for _, toFrom := range []string{"to", "from"} {
		// add to_ prefix
		keyCols := make([]schema.Column, len(cols))
		for i, col := range cols {
			keyCols[i] = col
			keyCols[i].Name = toFrom + "_" + col.Name
		}

		// to_ columns
		keyIndex := doltIndex{
			id:       toFrom + "_pks",
			tblName:  doltdb.DoltDiffTablePrefix + tbl,
			dbName:   db,
			columns:  keyCols,
			indexSch: sch,
			tableSch: sch,
			unique:   true,
			comment:  "",
			vrw:      t.ValueReadWriter(),
			ns:       t.NodeStore(),
			keyBld:   keyBld,
			// only ordered on PK within a diff partition
			order:                         sql.IndexOrderNone,
			constrainedToLookupExpression: false,
		}

		indexes = append(indexes, &keyIndex)

		// A lookup on the commit column and primary key reads only the listed commits, and only the key ranges within
		// each, so it is cheaper than a lookup on either the commit or the primary key alone. A commit can change a
		// primary key's row once per parent, so this index is not unique.
		commitKeyCols := make([]schema.Column, 0, len(keyCols)+1)
		commitKeyCols = append(commitKeyCols, schema.NewColumn(toFrom+"_commit", schema.DiffCommitTag, types.StringKind, false))
		commitKeyCols = append(commitKeyCols, keyCols...)
		indexes = append(indexes, &CommitPksIndex{doltIndex: &doltIndex{
			id:                            toFrom + "_commit_pks",
			tblName:                       doltdb.DoltDiffTablePrefix + tbl,
			dbName:                        db,
			columns:                       commitKeyCols,
			indexSch:                      sch,
			tableSch:                      sch,
			unique:                        false,
			comment:                       "",
			vrw:                           t.ValueReadWriter(),
			ns:                            t.NodeStore(),
			keyBld:                        keyBld,
			order:                         sql.IndexOrderNone,
			constrainedToLookupExpression: false,
		}})
	}

	indexes = append(indexes, NewCommitIndex(&doltIndex{
		id:      ToCommitIndexId,
		tblName: doltdb.DoltDiffTablePrefix + tbl,
		dbName:  db,
		columns: []schema.Column{
			schema.NewColumn(ToCommitIndexId, schema.DiffCommitTag, types.StringKind, false),
		},
		indexSch: sch,
		tableSch: sch,
		// A single commit changes many rows, so the to_commit and from_commit indexes are not unique.
		unique:                        false,
		comment:                       "",
		vrw:                           t.ValueReadWriter(),
		ns:                            t.NodeStore(),
		order:                         sql.IndexOrderNone,
		constrainedToLookupExpression: false,
	}),
		NewCommitIndex(&doltIndex{
			id:      FromCommitIndexId,
			tblName: doltdb.DoltDiffTablePrefix + tbl,
			dbName:  db,
			columns: []schema.Column{
				schema.NewColumn(FromCommitIndexId, schema.DiffCommitTag, types.StringKind, false),
			},
			indexSch:                      sch,
			tableSch:                      sch,
			unique:                        false,
			comment:                       "",
			vrw:                           t.ValueReadWriter(),
			ns:                            t.NodeStore(),
			order:                         sql.IndexOrderNone,
			constrainedToLookupExpression: false,
		}),
	)
	return indexes, nil
}

// MakeDiffTableIndex creates a *doltIndex over the primary key columns of |sch|, with each column name prefixed by
// |prefix| (e.g. "to_pk"). |ns| must be the NodeStore of the rows the index will be used to range over: it serves as
// the ValueStore for comparing and building key tuples, which is required for adaptively-encoded key columns (such as
// Doltgres text keys).
func MakeDiffTableIndex(tableName string, prefix string, sch schema.Schema, includeCommitColumns bool, ns tree.NodeStore) *doltIndex {
	cols := make([]schema.Column, 0, len(sch.GetAllCols().GetColumns())+2)
	if includeCommitColumns {
		cols = append(cols,
			schema.NewColumn(ToCommitIndexId, schema.DiffCommitTag, types.StringKind, false),
			schema.NewColumn(FromCommitIndexId, schema.DiffCommitTag, types.StringKind, false),
		)
	}
	for _, col := range sch.GetPKCols().GetColumns() {
		col.Name = prefix + "_" + col.Name
		cols = append(cols, col)
	}

	return &doltIndex{
		id:                            "commits_" + prefix,
		tblName:                       tableName,
		columns:                       cols,
		unique:                        true,
		comment:                       "",
		order:                         sql.IndexOrderNone,
		constrainedToLookupExpression: false,
		ns:                            ns,
		keyBld:                        val.NewTupleBuilder(sch.GetKeyDescriptor(ns), ns),
	}
}

func MakeDiffTableIndexes(tbl string, toSchema, fromSchema schema.Schema, ns tree.NodeStore, includeCommits bool) (indexes []sql.Index) {
	indexes = make([]sql.Index, 0)
	if toSchema != nil {
		indexes = append(indexes, MakeDiffTableIndex(tbl, "to", toSchema, includeCommits, ns))
	}
	if fromSchema != nil {
		indexes = append(indexes, MakeDiffTableIndex(tbl, "from", fromSchema, includeCommits, ns))
	}
	return indexes
}

// SecondaryDiffIndexType indicates a type of index on DOLT_DIFF.
// DOLT_DIFF tables can be indexed on columns from the "to_" side of the diff, or the "from_" side.
type SecondaryDiffIndexType int

const (
	SecondaryDiffIndexType_To SecondaryDiffIndexType = iota
	SecondaryDiffIndexType_From
)

// Indexes on DOLT_DIFF are named after the index on the underlying table, prefixed by whether the "to" or "from" table
// is having its columns selected on.
func (t SecondaryDiffIndexType) Prefix() string {
	switch t {
	case SecondaryDiffIndexType_To:
		return "to"
	case SecondaryDiffIndexType_From:
		return "from"
	default:
		panic("unknown secondary diff index type")
	}
}

// MakeDiffTableSecondaryIndex creates a *doltIndex for a secondary index on the diff table function.
// The prefix should be "to" or "from" and determines the column name prefix (e.g., "to_c1").
// Returns nil, nil for fulltext, spatial, or vector indexes which are not supported.
func MakeDiffTableSecondaryIndex(ctx context.Context, tableName string, indexType SecondaryDiffIndexType, t *doltdb.Table, sch schema.Schema, idx schema.Index) (*doltIndex, error) {
	if idx.IsFullText() || idx.IsSpatial() || idx.IsVector() {
		return nil, nil
	}

	indexRows, err := t.GetIndexRowData(ctx, idx.Name())
	if err != nil {
		return nil, err
	}
	keyBld := keyBuilderForIndex(indexRows)

	cols := make([]schema.Column, idx.Count())
	for i, tag := range idx.IndexedColumnTags() {
		col, _ := idx.GetColumn(tag)
		col.Name = indexType.Prefix() + "_" + col.Name
		cols[i] = col
	}

	return &doltIndex{
		id:                            indexType.Prefix() + "_" + idx.Name(),
		tblName:                       tableName,
		columns:                       cols,
		indexSch:                      idx.Schema(),
		tableSch:                      sch,
		unique:                        idx.IsUnique(),
		isPk:                          false,
		comment:                       idx.Comment(),
		vrw:                           t.ValueReadWriter(),
		ns:                            t.NodeStore(),
		keyBld:                        keyBld,
		order:                         sql.IndexOrderNone,
		constrainedToLookupExpression: false,
		prefixLengths:                 idx.PrefixLengths(),
		columnOrders:                  idx.ColumnOrders(),
		opClasses:                     idx.OpClasses(),
		nullsNotDistinct:              idx.NullsNotDistinct(),
	}, nil
}

// MockIndex returns a sql.Index that is not backed by an actual datastore. It's useful for system tables and
// system table functions provide indexes but produce their rows at execution time based on the provided `IndexLookup`
func MockIndex(indexId, dbName, tableName, columnName string, columnType types.NomsKind, unique bool) (index *doltIndex) {
	return &doltIndex{
		id:      indexId,
		tblName: tableName,
		dbName:  dbName,
		columns: []schema.Column{
			schema.NewColumn(columnName, 0, columnType, false),
		},
		indexSch:                      nil,
		tableSch:                      nil,
		unique:                        unique,
		comment:                       "",
		vrw:                           nil,
		ns:                            nil,
		order:                         sql.IndexOrderNone,
		constrainedToLookupExpression: false,
	}
}

func DoltCommitIndexes(dbName, tab string, db *doltdb.DoltDB, unique bool) (indexes []sql.Index, err error) {
	return []sql.Index{
		NewCommitIndex(MockIndex(CommitHashIndexId, dbName, tab, CommitHashIndexId, types.StringKind, unique)),
	}, nil
}

// IndexOption configures optional behavior on indexes returned by
// [DoltIndexesFromTable].
type IndexOption func(*doltIndex)

// WithTable attaches |dt| to each constructed index so ordinal index methods
// can read the table's live durable and pending state.
func WithTable(dt DoltTableable) IndexOption {
	return func(di *doltIndex) {
		di.table = dt
	}
}

// DoltIndexesFromTable returns the SQL indexes for |t|.
func DoltIndexesFromTable(ctx context.Context, db, tbl string, t *doltdb.Table, opts ...IndexOption) (indexes []sql.Index, err error) {
	sch, err := t.GetSchema(ctx)
	if err != nil {
		return nil, err
	}

	if !schema.IsKeyless(sch) {
		idx, err := getPrimaryKeyIndex(ctx, db, tbl, t, sch)
		if err != nil {
			return nil, err
		}
		if di, ok := idx.(*doltIndex); ok {
			for _, opt := range opts {
				opt(di)
			}
		}
		indexes = append(indexes, idx)
	}

	for _, definition := range sch.Indexes().AllIndexes() {
		idx, err := getSecondaryIndex(ctx, db, tbl, t, sch, definition)
		if err != nil {
			return nil, err
		}
		if di, ok := idx.(*doltIndex); ok {
			for _, opt := range opts {
				opt(di)
			}
		}
		indexes = append(indexes, idx)
	}

	return indexes, nil
}

func TableHasIndex(ctx context.Context, db, tbl string, t *doltdb.Table, i sql.Index) (bool, error) {
	sch, err := t.GetSchema(ctx)
	if err != nil {
		return false, err
	}

	if !schema.IsKeyless(sch) {
		idx, err := getPrimaryKeyIndex(ctx, db, tbl, t, sch)
		if err != nil {
			return false, err
		}
		if indexesMatch(idx, i) {
			return true, nil
		}
	}

	for _, definition := range sch.Indexes().AllIndexes() {
		idx, err := getSecondaryIndex(ctx, db, tbl, t, sch, definition)
		if err != nil {
			return false, err
		}
		if indexesMatch(idx, i) {
			return true, nil
		}
	}

	return false, nil
}

// indexesMatch returns whether the two index objects should be considered the same index for the purpose of a lookup,
// i.e. whether they have the same name and index the same table columns.
func indexesMatch(a sql.Index, b sql.Index) bool {
	dia, dib := a.(*doltIndex), b.(*doltIndex)
	if dia.isPk != dib.isPk || dia.id != dib.id {
		return false
	}

	if len(dia.columns) != len(dib.columns) {
		return false
	}
	for i := range dia.columns {
		if dia.columns[i].Name != dib.columns[i].Name {
			return false
		}
	}

	return true
}

func DoltHistoryIndexesFromTable(ctx context.Context, db, tbl string, t *doltdb.Table, ddb *doltdb.DoltDB) ([]sql.Index, error) {
	indexes, err := DoltIndexesFromTable(ctx, db, tbl, t)
	if err != nil {
		return nil, err
	}

	unorderedIndexes := make([]sql.Index, len(indexes))
	for i := range indexes {
		di := indexes[i].(*doltIndex)
		// History table indexed reads don't come back in order (iterated by commit graph first), and can include rows that
		// weren't asked for (because the index needed may not exist at all revisions)
		di.order = sql.IndexOrderNone
		di.constrainedToLookupExpression = false
		di.unique = false
		unorderedIndexes[i] = di
	}

	cmIdx, err := DoltCommitIndexes(db, tbl, ddb, false)
	if err != nil {
		return nil, err
	}
	unorderedIndexes = append(unorderedIndexes, cmIdx...)

	return unorderedIndexes, nil
}

func getPrimaryKeyIndex(ctx context.Context, db, tbl string, t *doltdb.Table, sch schema.Schema) (sql.Index, error) {
	tableRows, err := t.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	keyBld := keyBuilderForIndex(tableRows)

	cols := sch.GetPKCols().GetColumns()

	vrw := t.ValueReadWriter()

	return &doltIndex{
		id:                            "PRIMARY",
		tblName:                       tbl,
		dbName:                        db,
		columns:                       cols,
		indexSch:                      sch,
		tableSch:                      sch,
		unique:                        true,
		isPk:                          true,
		comment:                       "",
		vrw:                           vrw,
		ns:                            t.NodeStore(),
		keyBld:                        keyBld,
		order:                         sql.IndexOrderAsc,
		constrainedToLookupExpression: true,
	}, nil
}

func getSecondaryIndex(ctx context.Context, db, tbl string, t *doltdb.Table, sch schema.Schema, idx schema.Index) (sql.Index, error) {
	indexRows, err := t.GetIndexRowData(ctx, idx.Name())
	if err != nil {
		return nil, err
	}
	keyBld := keyBuilderForIndex(indexRows)

	cols := make([]schema.Column, idx.Count())
	for i, tag := range idx.IndexedColumnTags() {
		cols[i], _ = idx.GetColumn(tag)
	}
	vrw := t.ValueReadWriter()

	return &doltIndex{
		id:                            idx.Name(),
		tblName:                       tbl,
		dbName:                        db,
		columns:                       cols,
		indexSch:                      idx.Schema(),
		tableSch:                      sch,
		unique:                        idx.IsUnique(),
		spatial:                       idx.IsSpatial(),
		fulltext:                      idx.IsFullText(),
		vector:                        idx.IsVector(),
		isPk:                          false,
		comment:                       idx.Comment(),
		predicate:                     idx.Predicate(),
		vrw:                           vrw,
		ns:                            t.NodeStore(),
		keyBld:                        keyBld,
		order:                         sql.IndexOrderAsc,
		constrainedToLookupExpression: true,
		prefixLengths:                 idx.PrefixLengths(),
		columnOrders:                  idx.ColumnOrders(),
		opClasses:                     idx.OpClasses(),
		nullsNotDistinct:              idx.NullsNotDistinct(),
		fullTextProps:                 idx.FullTextProperties(),
		vectorProps:                   idx.VectorProperties(),
	}, nil
}

// ConvertFullTextToSql converts a given Full-Text schema.Index into a sql.Index. As we do not need to write to a
// Full-Text index, we can omit all such fields. This must not be used in any other circumstance.
func ConvertFullTextToSql(ctx context.Context, db, tbl string, sch schema.Schema, idx schema.Index) (sql.Index, error) {
	cols := make([]schema.Column, idx.Count())
	for i, tag := range idx.IndexedColumnTags() {
		cols[i], _ = idx.GetColumn(tag)
	}

	return &doltIndex{
		id:                            idx.Name(),
		tblName:                       tbl,
		dbName:                        db,
		columns:                       cols,
		indexSch:                      idx.Schema(),
		tableSch:                      sch,
		unique:                        idx.IsUnique(),
		spatial:                       idx.IsSpatial(),
		fulltext:                      idx.IsFullText(),
		vector:                        idx.IsVector(),
		isPk:                          false,
		comment:                       idx.Comment(),
		predicate:                     idx.Predicate(),
		vrw:                           nil,
		ns:                            nil,
		keyBld:                        nil,
		order:                         sql.IndexOrderAsc,
		constrainedToLookupExpression: true,
		prefixLengths:                 idx.PrefixLengths(),
		columnOrders:                  idx.ColumnOrders(),
		opClasses:                     idx.OpClasses(),
		nullsNotDistinct:              idx.NullsNotDistinct(),
		fullTextProps:                 idx.FullTextProperties(),
		vectorProps:                   idx.VectorProperties(),
	}, nil
}

type durableIndexState struct {
	Primary               durable.Index
	Secondary             durable.Index
	cachedLookupTags      atomic.Value
	cachedSqlRowConverter atomic.Value
	cachedProjections     atomic.Value
	coversAllCols         uint32
	key                   doltdb.DataCacheKey
	// pending, when set, replaces |Primary| and |Secondary| with views that include edits that have not been
	// materialized
	pending *pendingIndexState
}

type pendingIndexState struct {
	primary, secondary prolly.MapView
}

// primaryMap returns the rows of the index's table.
func (s *durableIndexState) primaryMap() (prolly.MapReader, error) {
	if s.pending != nil {
		return s.pending.primary, nil
	}
	return durable.ProllyMapFromIndex(s.Primary)
}

// secondaryMap returns the rows of the index. It returns an error for proximity indexes.
func (s *durableIndexState) secondaryMap() (prolly.MapReader, error) {
	if s.pending != nil {
		return s.pending.secondary, nil
	}
	return durable.ProllyMapFromIndex(s.Secondary)
}

func (s *durableIndexState) coversAllColumns(i *doltIndex) bool {
	coversI := atomic.LoadUint32(&s.coversAllCols)
	if coversI != 0 {
		return coversI == 1
	}
	cols := i.Schema().GetAllCols()
	var idxCols *schema.ColCollection
	// prolly indexes can cover an index lookup using
	// both the key and value fields of the index,
	// this allows using covering index machinery for
	// primary key index lookups.
	idxCols = i.IndexSchema().GetAllCols()
	covers := true
	for i := 0; i < cols.Size(); i++ {
		col := cols.GetByIndex(i)
		if _, ok := idxCols.GetByNameCaseInsensitive(col.Name); !ok {
			covers = false
			break
		}
	}
	if covers {
		atomic.StoreUint32(&s.coversAllCols, 1)
	} else {
		atomic.StoreUint32(&s.coversAllCols, 2)
	}
	return covers
}

type cachedDurableIndexes struct {
	val atomic.Value
}

func (i *cachedDurableIndexes) load() *durableIndexState {
	l := i.val.Load()
	if l == nil {
		return nil
	}
	return l.(*durableIndexState)
}

func (i *cachedDurableIndexes) store(v *durableIndexState) {
	i.val.Store(v)
}

type doltIndex struct {
	table       DoltTableable
	ns          tree.NodeStore
	vrw         types.ValueReadWriter
	keyBld      *val.TupleBuilder
	cache       cachedDurableIndexes
	indexSch    schema.Schema
	tableSch    schema.Schema
	vectorProps schema.VectorProperties

	id        string
	dbName    string
	tblName   string
	comment   string
	predicate string

	fullTextProps schema.FullTextProperties
	prefixLengths []uint16
	columnOrders  []sql.IndexColumnOrder
	opClasses     []string

	columns      []schema.Column
	colExprTypes []sql.ColumnExpressionType
	colExprNames []string

	order                         sql.IndexOrder
	constrainedToLookupExpression bool

	vector           bool
	isPk             bool
	unique           bool
	nullsNotDistinct bool
	spatial          bool
	fulltext         bool
}

type LookupMeta struct {
	Idx      sql.Index
	Fds      *sql.FuncDepSet
	Cols     sets.FastIntSet
	Ordinals []int
}

// GetStrictLookups searches |indexes| and returns a slice of LookupMeta that indicates which indexes can be used
// for strict lookups. Indexes may be used for strict lookups if they are a unique index and the columns they
// cover are not nullable.
func GetStrictLookups(ctx *sql.Context, schCols *schema.ColCollection, indexes []sql.Index) []LookupMeta {
	var lookups []LookupMeta
	for _, i := range indexes {
		idx := i.(*doltIndex)
		if !idx.IsUnique() {
			continue
		}
		if idx.predicate != "" {
			continue
		}
		var nullAccepting bool
		for _, c := range idx.columns {
			if c.IsNullable() {
				nullAccepting = true
				break
			}
		}
		if nullAccepting {
			continue
		}
		var ordinals []int
		allCols := sets.NewFastIntSet()
		for _, c := range idx.columns {
			idx := schCols.TagToIdx[c.Tag]
			allCols.Add(idx + 1)
			ordinals = append(ordinals, idx+1)
		}
		colset := sql.NewColSetFromIntSet(allCols)
		lookups = append(lookups, LookupMeta{Cols: allCols, Idx: i, Ordinals: ordinals, Fds: sql.NewLookupFDs(&sql.FuncDepSet{}, colset, colset, colset, nil)})
	}
	return lookups
}

var _ DoltIndex = (*doltIndex)(nil)
var _ sql.ExtendedIndex = (*doltIndex)(nil)
var _ sql.NullsNotDistinctIndex = (*doltIndex)(nil)
var _ sql.OrdinalIndex = (*doltIndex)(nil)

// OrdinalCount implements [sql.OrdinalIndex].
func (di *doltIndex) OrdinalCount(ctx *sql.Context) (uint64, bool, error) {
	if di.table == nil || schema.IsKeyless(di.tableSch) || di.spatial || di.fulltext || di.vector || di.predicate != "" {
		return 0, false, nil
	}
	s, err := di.getDurableState(ctx, di.table)
	if err != nil {
		return 0, false, err
	}
	if s.pending != nil {
		return 0, false, nil
	}
	m, ok := durable.MapFromIndex(s.Secondary).(prolly.Map)
	if !ok {
		return 0, false, nil
	}
	cnt, err := m.Count()
	if err != nil {
		return 0, false, err
	}
	return uint64(cnt), true, nil
}

// OrdinalLookup implements [sql.OrdinalIndex].
func (di *doltIndex) OrdinalLookup(_ *sql.Context, ordinal uint64) (sql.IndexLookup, error) {
	return sql.IndexLookup{
		Index:           di,
		Ordinal:         ordinal,
		IsOrdinalLookup: true,
	}, nil
}

func (di *doltIndex) String() string {
	return di.dbName + "." + di.tblName + "." + di.id
}

// CanSupport implements sql.Index
func (di *doltIndex) CanSupport(ctx *sql.Context, ranges ...sql.Range) bool {
	if !di.hasCellEncodedField() {
		return true
	}

	// geometry columns in non-spatial indexes are stored as lossy spatial cells, which don't preserve the order of
	// geometry values. Only equality and NULL lookups can be served from such columns.
	for _, rng := range ranges {
		mysqlRange, ok := rng.(sql.MySQLRange)
		if !ok {
			continue
		}

		for i, expr := range mysqlRange {
			if !di.isCellEncodedField(i) {
				continue
			}

			switch expr.Type() {
			case sql.RangeType_All, sql.RangeType_EqualNull, sql.RangeType_Empty:
				continue
			case sql.RangeType_ClosedClosed:
				lower, upper := sql.GetMySQLRangeCutKey(expr.LowerBound), sql.GetMySQLRangeCutKey(expr.UpperBound)
				cmp, err := expr.Typ.Compare(ctx, lower, upper)
				if err == nil && cmp == 0 {
					continue
				}
			}

			return false
		}
	}

	return true
}

// hasCellEncodedField returns whether any column of this index is a geometry column stored as a spatial cell in a
// non-spatial index. Such columns are lossy: they can't be read back from the index, and the index isn't ordered by
// their values.
func (di *doltIndex) hasCellEncodedField() bool {
	for i := range di.columns {
		if di.isCellEncodedField(i) {
			return true
		}
	}

	return false
}

// isCellEncodedField returns whether the |i|th column of this non-spatial index is stored as a spatial cell.
func (di *doltIndex) isCellEncodedField(i int) bool {
	if di.spatial || di.keyBld == nil || i >= len(di.keyBld.Desc.Types) {
		return false
	}

	return di.keyBld.Desc.Types[i].Enc == val.CellEnc
}

// CanSupportOrderBy implements the interface sql.Index.
func (di *doltIndex) CanSupportOrderBy(expr sql.Expression) bool {
	distance, ok := expr.(vector.OrderableDistance)
	if !ok {
		return false
	}
	return di.vector && di.vectorProps.DistanceType != nil && di.vectorProps.DistanceType.CanEval(distance.DistanceMetric())
}

// ColumnExpressionTypes implements the interface sql.Index.
func (di *doltIndex) ColumnExpressionTypes(ctx *sql.Context) []sql.ColumnExpressionType {
	if di.colExprTypes == nil {
		di.colExprTypes = make([]sql.ColumnExpressionType, len(di.columns))
		for i, col := range di.columns {
			di.colExprTypes[i] = sql.ColumnExpressionType{
				Expression: di.tblName + "." + col.Name,
				Type:       col.TypeInfo.ToSqlType(),
			}
		}
	}
	return di.colExprTypes
}

// ExtendedColumnExpressionTypes implements the interface sql.ExtendedIndex.
func (di *doltIndex) ExtendedColumnExpressionTypes(ctx *sql.Context) []sql.ColumnExpressionType {
	pkCols := di.indexSch.GetPKCols()
	cets := make([]sql.ColumnExpressionType, 0, len(pkCols.Tags))
	_ = pkCols.Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		cets = append(cets, sql.ColumnExpressionType{
			Expression: di.tblName + "." + col.Name,
			Type:       col.TypeInfo.ToSqlType(),
		})
		return false, nil
	})
	return cets
}

func (di *doltIndex) getDurableState(ctx *sql.Context, ti DoltTableable) (*durableIndexState, error) {
	var newkey doltdb.DataCacheKey
	var cancache bool
	var err error
	newkey, cancache, err = ti.DataCacheKey(ctx)
	if err != nil {
		return nil, err
	}

	var ret *durableIndexState
	if cancache {
		ret = di.cache.load()
		if ret != nil && ret.key == newkey {
			return ret, nil
		}
	}

	ret = new(durableIndexState)
	ret.key = newkey

	if pt, ok := ti.(PendingRowsTable); ok {
		var rows *PendingRows
		if rows, err = pt.PendingRows(ctx); err != nil {
			return nil, err
		}
		if rows != nil {
			secondary, ok := rows.Primary, true
			if di.ID() != "PRIMARY" {
				// indexes without a view, such as full-text indexes, are read from the materialized table
				secondary, ok = rows.Secondary[di.ID()]
			}
			if ok {
				ret.pending = &pendingIndexState{primary: rows.Primary, secondary: secondary}
				if cancache {
					di.cache.store(ret)
				}
				return ret, nil
			}
		}
	}

	var t *doltdb.Table
	t, err = ti.DoltTable(ctx)
	if err != nil {
		return nil, err
	}

	var primary, secondary durable.Index

	primary, err = t.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	if di.ID() == "PRIMARY" {
		secondary = primary
	} else {
		secondary, err = t.GetIndexRowData(ctx, di.ID())
		if err != nil {
			return nil, err
		}
	}

	ret.Primary = primary
	ret.Secondary = secondary

	if cancache {
		di.cache.store(ret)
	}

	return ret, nil
}

func (di *doltIndex) prollyRanges(ctx *sql.Context, ns tree.NodeStore, ranges ...sql.MySQLRange) ([]prolly.Range, error) {
	// todo(max): it is important that *doltIndexLookup maintains a reference
	// to empty sqlRanges, otherwise the analyzer will dismiss the index and
	// chose a less optimal lookup index. This is a GMS concern, so GMS should
	// really not rely on the integrator to maintain this tenuous relationship.
	var err error
	if !di.spatial {
		ranges, err = pruneEmptyRanges(ctx, ranges)
		if err != nil {
			return nil, err
		}
	}
	pranges, err := di.prollyRangesFromSqlRanges(ctx, ns, ranges, di.keyBld)
	if err != nil {
		return nil, err
	}
	return pranges, nil
}

// coversColumnsByTag determines if this index covers a list of columns
func (di *doltIndex) coversColumnsByTag(s *durableIndexState, cols []uint64) bool {
	if di.hasCellEncodedField() {
		return false
	}

	if cols == nil {
		return s.coversAllColumns(di)
	}

	if len(di.prefixLengths) > 0 {
		return false
	}

	if di.IsSpatial() {
		return false
	}

	var idxCols *schema.ColCollection
	// prolly indexes can cover an index lookup using
	// both the key and value fields of the index,
	// this allows using covering index machinery for
	// primary key index lookups.
	idxCols = di.IndexSchema().GetAllCols()

	if len(cols) > len(idxCols.Tags) {
		return false
	}

	covers := true
	for _, colTag := range cols {
		if _, ok := idxCols.TagToIdx[colTag]; !ok {
			covers = false
			break
		}
	}

	return covers
}

// CoversColumns determines if this index covers the columns by name.
func (di *doltIndex) CoversColumns(cols []string) bool {
	if di.indexSch == nil {
		return false
	}
	idxCols := di.indexSch.GetAllCols()
	if len(cols) > len(idxCols.Tags) {
		return false
	}

	covers := true
	for _, colName := range cols {
		if _, ok := idxCols.LowerNameToCol[strings.ToLower(colName)]; !ok {
			covers = false
			break
		}
	}
	return covers
}

func (di *doltIndex) HandledFilters(ctx *sql.Context, filters []sql.Expression) []sql.Expression {
	if !di.constrainedToLookupExpression {
		return nil
	}

	// filters on indexes with prefix lengths or lossy geometry cells are not completely handled
	if len(di.prefixLengths) > 0 || di.hasCellEncodedField() {
		return nil
	}

	var handled []sql.Expression
	for _, f := range filters {
		if !expression.PreciseComparison(ctx, f) {
			continue
		}
		handled = append(handled, f)
	}
	return handled
}

func (di *doltIndex) isMockIndex() bool {
	return di.indexSch == nil
}

// HasContentHashedField returns true if any of the fields in this index are "content-hashed", meaning that the index
// stores a hash of the content, instead of the content itself. This is currently limited to unique indexes, which can
// use this property to store hashes of TEXT or BLOB fields and still efficiently detect uniqueness.
func (di *doltIndex) HasContentHashedField() bool {
	// content-hashed fields can currently only be used in unique indexes
	if !di.IsUnique() {
		return false
	}

	contentHashedField := false
	if di.isMockIndex() {
		return false
	}
	indexPkCols := di.indexSch.GetPKCols()
	indexPkCols.Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		i := indexPkCols.TagToIdx[tag]
		prefixLength := uint16(0)
		if len(di.prefixLengths) > i {
			prefixLength = di.prefixLengths[i]
		}

		if isHashEncoded(col.TypeInfo) && prefixLength == 0 {
			contentHashedField = true
			return true, nil
		}

		return false, nil
	})

	return contentHashedField
}

func isHashEncoded(ti typeinfo.TypeInfo) bool {
	return val.IsAddrEncoding(ti.Encoding()) || val.IsAdaptiveEncoding(ti.Encoding())
}

func (di *doltIndex) Order(ctx *sql.Context) sql.IndexOrder {
	if di.HasContentHashedField() || di.IsSpatial() || di.hasCellEncodedField() {
		return sql.IndexOrderNone
	}
	// A descending column leaves the index without a single order, while placing NULLs last keeps the values
	// ascending, which is all that consumers of the order rely on
	for _, order := range di.columnOrders {
		if order.Descending {
			return sql.IndexOrderNone
		}
	}

	return di.order
}

// ColumnOrders implements sql.ColumnOrderedIndex.
func (di *doltIndex) ColumnOrders(ctx *sql.Context) []sql.IndexColumnOrder {
	if di.HasContentHashedField() || di.IsSpatial() || di.hasCellEncodedField() {
		return nil
	}
	return di.columnOrders
}

func (di *doltIndex) Reversible(ctx *sql.Context) bool {
	if di.HasContentHashedField() || di.hasCellEncodedField() {
		return false
	}

	return true
}

// Database implement sql.Index
func (di *doltIndex) Database() string {
	return di.dbName
}

// Expressions implements sql.Index
func (di *doltIndex) Expressions() []string {
	if di.colExprNames == nil {
		di.colExprNames = make([]string, len(di.columns))
		for i, col := range di.columns {
			di.colExprNames[i] = di.tblName + "." + col.Name
		}
	}
	return di.colExprNames
}

// ExtendedExpressions implements sql.ExtendedIndex
func (di *doltIndex) ExtendedExpressions(ctx *sql.Context) []string {
	pkCols := di.indexSch.GetPKCols()
	strs := make([]string, 0, len(pkCols.Tags))
	_ = pkCols.Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
		strs = append(strs, di.tblName+"."+col.Name)
		return false, nil
	})
	return strs
}

// ID implements sql.Index
func (di *doltIndex) ID() string {
	return di.id
}

// IsUnique implements sql.Index
func (di *doltIndex) IsUnique() bool {
	return di.unique
}

// IsSpatial implements sql.Index
func (di *doltIndex) IsSpatial() bool {
	return di.spatial
}

// IsFullText implements sql.Index
func (di *doltIndex) IsFullText() bool {
	return di.fulltext
}

// IsVector implements sql.Index
func (di *doltIndex) IsVector() bool {
	return di.vector
}

// VectorProperties returns the vector index properties of this index. Only set when IsVector is true.
func (di *doltIndex) VectorProperties() schema.VectorProperties {
	return di.vectorProps
}

// IsPrimaryKey implements DoltIndex.
func (di *doltIndex) IsPrimaryKey() bool {
	return di.isPk
}

// Comment implements sql.Index
func (di *doltIndex) Comment() string {
	return di.comment
}

// Predicate implements sql.PartialIndex
func (di *doltIndex) Predicate() string {
	return di.predicate
}

// PrefixLengths implements sql.Index
func (di *doltIndex) PrefixLengths() []uint16 {
	return di.prefixLengths
}

// OpClasses implements sql.OpClassIndex.
func (di *doltIndex) OpClasses() []string {
	return di.opClasses
}

// NullsNotDistinct implements sql.NullsNotDistinctIndex.
func (di *doltIndex) NullsNotDistinct() bool {
	return di.nullsNotDistinct
}

// IndexType implements sql.Index
func (di *doltIndex) IndexType() string {
	return "BTREE"
}

// IsGenerated implements sql.Index
func (di *doltIndex) IsGenerated() bool {
	return false
}

// Schema returns the dolt Table schema of this index.
func (di *doltIndex) Schema() schema.Schema {
	return di.tableSch
}

// IndexSchema returns the dolt index schema.
func (di *doltIndex) IndexSchema() schema.Schema {
	return di.indexSch
}

// Table implements sql.Index
func (di *doltIndex) Table() string {
	return di.tblName
}

func (di *doltIndex) Format() *types.NomsBinFormat {
	return di.vrw.Format()
}

// FullTextTableNames implements sql.Index
func (di *doltIndex) FullTextTableNames(ctx *sql.Context) (fulltext.IndexTableNames, error) {
	return fulltext.IndexTableNames{
		Config:      di.fullTextProps.ConfigTable,
		Position:    di.fullTextProps.PositionTable,
		DocCount:    di.fullTextProps.DocCountTable,
		GlobalCount: di.fullTextProps.GlobalCountTable,
		RowCount:    di.fullTextProps.RowCountTable,
	}, nil
}

// FullTextKeyColumns implements sql.Index
func (di *doltIndex) FullTextKeyColumns(ctx *sql.Context) (fulltext.KeyColumns, error) {
	var positions []int
	if len(di.fullTextProps.KeyPositions) > 0 {
		positions = make([]int, len(di.fullTextProps.KeyPositions))
		for i := range positions {
			positions[i] = int(di.fullTextProps.KeyPositions[i])
		}
	}

	return fulltext.KeyColumns{
		Type:      fulltext.KeyType(di.fullTextProps.KeyType),
		Name:      di.fullTextProps.KeyName,
		Positions: positions,
	}, nil
}

var sharePool = pool.NewBuffPool()

func keyBuilderForIndex(idx durable.Index) *val.TupleBuilder {
	m := durable.MapFromIndex(idx)
	kd, _ := m.Descriptors()
	return val.NewTupleBuilder(kd, m.NodeStore())
}

func pruneEmptyRanges(ctx context.Context, sqlRanges []sql.MySQLRange) (pruned []sql.MySQLRange, err error) {
	pruned = make([]sql.MySQLRange, 0, len(sqlRanges))
	for _, sr := range sqlRanges {
		empty := false
		for _, colExpr := range sr {
			empty, err = colExpr.IsEmpty(ctx)
			if err != nil {
				return nil, err
			} else if empty {
				// one of the RangeColumnExprs in |sr|
				// is empty: prune the entire range
				break
			}
		}
		for _, ce := range sr {
			if lb, ok := ce.LowerBound.(sql.Below); ok && lb.Key == nil {
				empty = true
				break
			}
		}
		if !empty {
			pruned = append(pruned, sr)
		}
	}
	return pruned, nil
}

// trimRangeCutValue will trim the key value retrieved, depending on its type and prefix length. Returns the
// (possibly) trimmed value, whether it fills the prefix, in which case longer values share its index key, and
// whether trimming shortened it.
// TODO: this is just the trimKeyPart in the SecondaryIndexWriters, maybe find a different place
func (di *doltIndex) trimRangeCutValue(to int, keyPart interface{}) (trimmed interface{}, fillsPrefix, shortened bool) {
	var prefixLength uint16
	if len(di.prefixLengths) > to {
		prefixLength = di.prefixLengths[to]
	}
	if prefixLength == 0 {
		return keyPart, false, false
	}

	switch kp := keyPart.(type) {
	case string:
		if int(prefixLength) <= len(kp) {
			return kp[:prefixLength], true, int(prefixLength) < len(kp)
		}
	case []uint8:
		if int(prefixLength) <= len(kp) {
			return kp[:prefixLength], true, int(prefixLength) < len(kp)
		}
	}

	return keyPart, false, false
}

// isBytewiseField returns whether the |i|th key field compares by byte order, so that no value sorts before its own
// prefix. Collated strings make no such guarantee.
func (di *doltIndex) isBytewiseField(i int) bool {
	enc := di.keyBld.Desc.Types[i].Enc
	return enc == val.ByteStringEnc || enc == val.BytesAdaptiveEnc
}

func (di *doltIndex) valueReadWriter() types.ValueReadWriter {
	return di.vrw
}

func (di *doltIndex) prollySpatialRanges(ranges []sql.MySQLRange) ([]prolly.Range, error) {
	// should be exactly one range
	rng := ranges[0][0]
	lower, upper := sql.GetMySQLRangeCutKey(rng.LowerBound), sql.GetMySQLRangeCutKey(rng.UpperBound)

	minPoint, ok := lower.(sqltypes.Point)
	if !ok {
		return nil, fmt.Errorf("spatial index bounding box using non-point type")
	}
	maxPoint, ok := upper.(sqltypes.Point)
	if !ok {
		return nil, fmt.Errorf("spatial index bounding box using non-point type")
	}

	var pRanges []prolly.Range
	zMin := tree.ZValue(minPoint)
	zMax := tree.ZValue(maxPoint)
	zRanges := tree.SplitZRanges(tree.ZRange{zMin, zMax})
	for level := byte(0); level < 65; level++ {
		// For example, at highest level, we'll just look at origin point multiple times
		var prevMinCell, prevMaxCell val.Cell
		for i, zRange := range zRanges {
			minCell := tree.ZMask(level, zRange[0])
			maxCell := tree.ZMask(level, zRange[1])
			if i != 0 && minCell == prevMinCell && maxCell == prevMaxCell {
				continue
			}
			prevMinCell = minCell
			prevMaxCell = maxCell
			field := prolly.RangeField{
				Lo: prolly.Bound{
					Binding:   true,
					Inclusive: true,
					Value:     minCell[:],
				},
				Hi: prolly.Bound{
					Binding:   true,
					Inclusive: true,
					Value:     maxCell[:],
				},
			}
			pRange := prolly.Range{
				Fields: []prolly.RangeField{field},
				Desc:   di.keyBld.Desc,
			}
			pRanges = append(pRanges, pRange)
		}
	}

	return pRanges, nil
}

func (di *doltIndex) prollyRangesFromSqlRanges(ctx context.Context, ns tree.NodeStore, ranges []sql.MySQLRange, tb *val.TupleBuilder) ([]prolly.Range, error) {
	var err error
	if !di.spatial {
		ranges, err = pruneEmptyRanges(ctx, ranges)
		if err != nil {
			return nil, err
		}
	}

	if di.spatial {
		return di.prollySpatialRanges(ranges)
	}
	if len(di.columnOrders) > 0 {
		ranges, err = splitNullsFromRanges(ctx, ranges, di.columnOrders)
		if err != nil {
			return nil, err
		}
	}

	pranges := make([]prolly.Range, len(ranges))
	for k, rng := range ranges {
		fields := make([]prolly.RangeField, len(rng))
		skipRangeMatchCallback := true
		for j, expr := range rng {
			// String, decimal, float, datetime ranges can return
			// false positive prefix matches. More precise range.Matches
			// comparison is required.
			if extTyp, ok := expr.Typ.(sql.ExtendedType); ok {
				// TODO: is there a better way to tell if this is an INT?
				if !vttypes.IsIntegral(extTyp.Type()) {
					skipRangeMatchCallback = false
				}
			} else if !sqltypes.IsInteger(expr.Typ) {
				skipRangeMatchCallback = false
			}

			if rangeCutIsBinding(expr.LowerBound) {
				// accumulate bound values in |tb|
				v, err := getRangeCutValue(ctx, expr.LowerBound, rng[j].Typ)
				if err != nil {
					return nil, err
				}
				// a bound that fills the prefix must be inclusive, since longer values share its index key
				nv, fillsPrefix, _ := di.trimRangeCutValue(j, v)
				if err = tree.PutField(ctx, ns, tb, j, nv); err != nil {
					return nil, err
				}
				bound := expr.LowerBound.TypeAsLowerBound()
				fields[j].Lo = prolly.Bound{
					Binding:   true,
					Inclusive: bound == sql.Closed || fillsPrefix,
				}
			} else {
				fields[j].Lo = prolly.Bound{}
			}
		}
		// BuildPermissive() allows nulls in non-null fields
		tup, err := tb.BuildPermissive(ctx, sharePool)
		if err != nil {
			return nil, err
		}
		for i := range fields {
			fields[i].Lo.Value = tup.GetField(i)
		}

		for i, expr := range rng {
			if rangeCutIsBinding(expr.UpperBound) {
				bound := expr.UpperBound.TypeAsUpperBound()
				// accumulate bound values in |tb|
				v, err := getRangeCutValue(ctx, expr.UpperBound, rng[i].Typ)
				if err != nil {
					return nil, err
				}
				// a bound that fills the prefix must be inclusive, since longer values share its index key, unless it was
				// not shortened and longer values can only sort after it
				nv, fillsPrefix, shortened := di.trimRangeCutValue(i, v)
				if err = tree.PutField(ctx, ns, tb, i, nv); err != nil {
					return nil, err
				}

				fields[i].Hi = prolly.Bound{
					Binding:   true,
					Inclusive: bound == sql.Closed || shortened || (fillsPrefix && !di.isBytewiseField(i)),
				}
			} else {
				fields[i].Hi = prolly.Bound{}
			}
		}

		tup, err = tb.BuildPermissive(ctx, sharePool)
		if err != nil {
			return nil, err
		}
		for i := range fields {
			fields[i].Hi.Value = tup.GetField(i)
		}
		for j, colOrder := range di.columnOrders {
			if j < len(fields) && (colOrder.Descending || colOrder.NullsLast) {
				fields[j] = physicalRangeField(colOrder, rng[j], fields[j])
			}
		}

		order := di.keyBld.Desc.Comparator()
		var foundDiscontinuity bool
		var isContiguous bool = true
		for i, field := range fields {
			typ := di.keyBld.Desc.Types[i]
			cmp, err := order.CompareValues(ctx, i, field.Hi.Value, field.Lo.Value, typ)
			if err != nil {
				return nil, err
			}
			fields[i].BoundsAreEqual = cmp == 0

			if !field.Hi.Binding || !field.Lo.Binding {
				// infinity bound
				fields[i].BoundsAreEqual = false
			}

			nilBound := field.Lo.Value == nil && field.Hi.Value == nil
			if foundDiscontinuity || nilBound {
				// A discontinuous variable followed by any restriction
				// can partition the key space.
				isContiguous = false
			}
			foundDiscontinuity = foundDiscontinuity || !fields[i].BoundsAreEqual || nilBound

		}
		pranges[k] = prolly.Range{
			Fields:                 fields,
			Desc:                   di.keyBld.Desc,
			Tup:                    tup,
			SkipRangeMatchCallback: skipRangeMatchCallback,
			IsContiguous:           isContiguous,
		}
	}
	if (len(di.prefixLengths) > 0 || di.hasCellEncodedField()) && len(pranges) > 1 {
		// Ranges that GMS made disjoint can share keys once their bounds are cut to prefixes or spatial cells.
		pranges, err = prolly.MergeIntersectingRanges(ctx, pranges)
		if err != nil {
			return nil, err
		}
	}
	// GMS orders ranges by value, which is not the physical order of an index with descending or NULLS LAST columns
	if err = prolly.SortRangesByStart(ctx, pranges); err != nil {
		return nil, err
	}
	return pranges, nil
}

func rangeCutIsBinding(c sql.MySQLRangeCut) bool {
	switch c.(type) {
	case sql.Below, sql.Above, sql.AboveNull:
		return true
	case sql.BelowNull, sql.AboveAll:
		return false
	default:
		panic(fmt.Errorf("unknown range cut %v", c))
	}
}

func getRangeCutValue(ctx context.Context, cut sql.MySQLRangeCut, typ sql.Type) (interface{}, error) {
	if _, ok := cut.(sql.AboveNull); ok {
		return nil, nil
	}
	ret, inRange, err := typ.Convert(ctx, sql.GetMySQLRangeCutKey(cut))
	// TODO: seems like we should check for error before inRange, but certain tests fail
	if inRange != sql.InRange {
		return ret, nil
	}
	return ret, err
}

// physicalRangeField converts the bounds of `field`, which GMS expresses for a column stored ascending with NULLs
// first, into the bounds of the same values in a column stored with `order`. Ranges over such a column pass through
// splitNullsFromRanges first, so `expr` either matches only NULL, matches every value, or excludes NULL.
func physicalRangeField(order sql.IndexColumnOrder, expr sql.MySQLRangeColumnExpr, field prolly.RangeField) prolly.RangeField {
	if _, ok := expr.LowerBound.(sql.BelowNull); ok {
		if _, ok = expr.UpperBound.(sql.AboveNull); ok {
			nullBound := prolly.Bound{Binding: true, Inclusive: true}
			field.Lo, field.Hi = nullBound, nullBound
		} else {
			field.Lo, field.Hi = prolly.Bound{}, prolly.Bound{}
		}
		return field
	}
	// the non-NULL values begin just after NULL when NULLs are first, and end just before NULL when they are last
	nonNullStart, nonNullEnd := prolly.Bound{Binding: true}, prolly.Bound{}
	if order.NullsLast {
		nonNullStart, nonNullEnd = nonNullEnd, nonNullStart
	}
	lo, hi := field.Lo, field.Hi
	if order.Descending {
		lo, hi = hi, lo
	}
	if lo.Value == nil {
		lo = nonNullStart
	}
	if hi.Value == nil {
		hi = nonNullEnd
	}
	field.Lo, field.Hi = lo, hi
	return field
}

// splitNullsFromRanges applies SplitNullsFromRange to every range in `ranges`.
func splitNullsFromRanges(ctx context.Context, ranges []sql.MySQLRange, orders []sql.IndexColumnOrder) ([]sql.MySQLRange, error) {
	res := make([]sql.MySQLRange, 0, len(ranges))
	for _, r := range ranges {
		split, err := SplitNullsFromRange(ctx, r, orders)
		if err != nil {
			return nil, err
		}
		res = append(res, split...)
	}
	return res, nil
}

// SplitNullsFromRange given a sql.Range, splits it up into multiple ranges, where each column expr
// that could be NULL and non-NULL is replaced with two column expressions, one
// matching only NULL, and one matching the non-NULL component.
//
// This is for building physical scans against storage which does not store NULL contiguous and
// ordered < non-NULL values, which is the case for the columns of `orders` stored descending or
// with NULLs last. Unrestricted column exprs are left whole.
func SplitNullsFromRange(ctx context.Context, r sql.MySQLRange, orders []sql.IndexColumnOrder) ([]sql.MySQLRange, error) {
	res := []sql.MySQLRange{{}}

	for i, rce := range r {
		_, lowerIsNull := rce.LowerBound.(sql.BelowNull)
		_, unrestricted := rce.UpperBound.(sql.AboveAll)
		if lowerIsNull && !unrestricted && i < len(orders) && (orders[i].Descending || orders[i].NullsLast) {
			// May include NULL. Split it and add each non-empty range.
			withnull, nullok, err := rce.TryIntersect(ctx, sql.NullRangeColumnExpr(rce.Typ))
			if err != nil {
				return nil, err
			}
			fornull := res[:]
			withoutnull, withoutnullok, err := rce.TryIntersect(ctx, sql.NotNullRangeColumnExpr(rce.Typ))
			if err != nil {
				return nil, err
			}
			forwithoutnull := res[:]
			if withoutnullok && nullok {
				n := len(res)
				res = append(res, res...)
				fornull = res[:n]
				forwithoutnull = res[n:]
			}
			if nullok {
				for j := range fornull {
					fornull[j] = append(fornull[j], withnull)
				}
			}
			if withoutnullok {
				for j := range forwithoutnull {
					forwithoutnull[j] = append(forwithoutnull[j], withoutnull)
				}
			}
		} else {
			for j := range res {
				res[j] = append(res[j], rce)
			}
		}
	}

	return res, nil
}

// LookupToPointSelectStr converts a set of point lookups on string
// fields, returning a nil list and false if any expression failed
// to convert.
func LookupToPointSelectStr(lookup sql.IndexLookup) ([]string, bool) {
	var selects []string
	mysqlRanges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
	if !ok {
		return nil, false
	}
	for _, r := range mysqlRanges {
		if len(r) != 1 {
			return nil, false
		}
		lb, ok := r[0].LowerBound.(sql.Below)
		if !ok {
			return nil, false
		}
		if lb.Key == nil {
			continue
		}
		lk, ok := lb.Key.(string)
		if !ok {
			return nil, false
		}
		ub, ok := r[0].UpperBound.(sql.Above)
		if !ok {
			return nil, false
		}
		if ub.Key == nil {
			continue
		}
		uk, ok := ub.Key.(string)
		if uk != lk {
			return nil, false
		}
		selects = append(selects, uk)
	}
	return selects, true
}

// HashesToCommits converts a set of strings into hashes, commits,
// and commit metadata. Strings that are invalid hashes, or do
// not refer to commits are filtered from the return lists.
//
// The doltdb.Working edge case is handled specially depending on
// whether we are: 1) interested in converting "WORKING" into a
// commit hash (or leave it as "WORKING"), and 2) whether we want
// to attempt to load a commit if WORKING == HEAD. The commit and
// metadata for a working hash will be nil if indicated.
func HashesToCommits(
	ctx *sql.Context,
	ddb *doltdb.DoltDB,
	hashStrs []string,
	head *doltdb.Commit,
	convertWorkingToCommit bool,
) ([]hash.Hash, []*doltdb.Commit, []*datas.CommitMeta) {
	var hashes []hash.Hash
	var commits []*doltdb.Commit
	var metas []*datas.CommitMeta
	var addedHead bool
	var err error
	var ok bool
	for _, hs := range hashStrs {
		var h hash.Hash
		var cm *doltdb.Commit
		var meta *datas.CommitMeta
		if !addedHead && (strings.EqualFold(hs, doltdb.Working) || strings.EqualFold(hs, doltdb.Staged)) {
			if head == nil {
				continue
			}
			h, err = head.HashOf()
			if err != nil {
				continue
			}
			addedHead = true

			if convertWorkingToCommit {
				cm, err = doltdb.HashToCommit(ctx, ddb.ValueReadWriter(), ddb.NodeStore(), h)
				if err != nil {
					cm = nil
				} else {
					cm = head
					meta, err = cm.GetCommitMeta(ctx)
					if err != nil {
						continue
					}
				}
			}
		} else {
			h, ok = hash.MaybeParse(hs)
			if !ok {
				continue
			}
			cm, err = doltdb.HashToCommit(ctx, ddb.ValueReadWriter(), ddb.NodeStore(), h)
			if err != nil {
				continue
			}
			meta, err = cm.GetCommitMeta(ctx)
			if err != nil {
				continue
			}
		}
		if err != nil {
			continue
		}
		hashes = append(hashes, h)
		commits = append(commits, cm)
		metas = append(metas, meta)
	}
	return hashes, commits, metas
}
