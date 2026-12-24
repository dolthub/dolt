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
	"context"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess/mutexmap"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
)

// The types below instantiate the generic SequenceTracker over stub relations, so that
// merge behavior can be exercised without building a real database. gatedState doubles as
// an ordinary counter (when its channels are nil) and as a way to park a Next() call
// exactly between its read of the tracked state and its write-back of the successor.

type gatedState struct {
	v       uint64
	entered chan struct{}
	release chan struct{}
}

func (s gatedState) Next() (uint64, bool, gatedState, error) {
	if s.entered != nil {
		close(s.entered)
		<-s.release
	}
	return s.v, true, gatedState{v: s.v + 1}, nil
}
func (s gatedState) CurrentValue() uint64          { return s.v }
func (s gatedState) WithValue(v uint64) gatedState { return gatedState{v: v} }
func (s gatedState) GreaterThan(o gatedState) bool { return s.v > o.v }
func (s gatedState) AtEnd() bool                   { return false }
func (s gatedState) Merge(o gatedState) gatedState {
	if o.v > s.v {
		return o
	}
	return s
}
func (s gatedState) WithSQLValue(ctx *sql.Context, v interface{}) (gatedState, error) {
	return gatedState{v: v.(uint64)}, nil
}

type stubRelation struct{ state gatedState }

func (r stubRelation) GetSequenceState(ctx context.Context) (gatedState, error) { return r.state, nil }
func (r stubRelation) HasSequenceState(ctx context.Context) (bool, error)       { return true, nil }
func (r stubRelation) GetSequenceSqlType(ctx context.Context) (sql.Type, bool, error) {
	return nil, false, nil
}
func (r stubRelation) SetSequenceState(ctx context.Context, v gatedState) (stubRelation, error) {
	return stubRelation{state: v}, nil
}
func (r stubRelation) TrySetSequenceState(ctx *sql.Context, v gatedState) (stubRelation, bool, error) {
	return stubRelation{state: v}, true, nil
}

// stubSource reports a single relation, "t", whose recorded value the test controls.
type stubSource struct{ value uint64 }

func (s *stubSource) GetRelation(ctx context.Context, root doltdb.RootValue, n doltdb.TableName) (stubRelation, string, bool, error) {
	return stubRelation{state: gatedState{v: s.value}}, n.Name, true, nil
}
func (s *stubSource) IterRelations(ctx context.Context, root doltdb.RootValue) iter.Seq2[doltdb.TableName, stubRelation] {
	return func(yield func(doltdb.TableName, stubRelation) bool) {
		yield(stubTable, stubRelation{state: gatedState{v: s.value}})
	}
}

var stubTable = doltdb.TableName{Name: "t"}

type nilRoot struct{}

func (nilRoot) ResolveRootValue(ctx context.Context) (doltdb.RootValue, error) { return nil, nil }
func (nilRoot) HashOf() (hash.Hash, error)                                     { return hash.Hash{}, nil }

type stubTracker = SequenceTracker[stubRelation, gatedState, uint64]

func newStubTracker(src *stubSource) *stubTracker {
	trk := &stubTracker{
		dbName:         "db",
		sequences:      &SyncMap[doltdb.TableName, gatedState]{},
		mm:             mutexmap.NewMutexMap(),
		init:           make(chan struct{}),
		cancelInit:     make(chan struct{}),
		relationSource: src,
		lockMode:       LockMode_Interleaved,
	}
	close(trk.init)
	return trk
}

// TestMergeRootsOnlyRaises pins the semantics dolt_reset --hard depends on: global
// sequence state is a high-water mark across every branch, so telling the tracker about a
// working set can raise a sequence but never lower it.
func TestMergeRootsOnlyRaises(t *testing.T) {
	src := &stubSource{}
	trk := newStubTracker(src)
	trk.sequences.Store(stubTable, gatedState{v: 10})

	src.value = 5
	require.NoError(t, trk.MergeRoots(context.Background(), nilRoot{}))
	got, _ := trk.sequences.Load(stubTable)
	require.Equal(t, uint64(10), got.v, "a lower root must not lower the tracked value")

	src.value = 20
	require.NoError(t, trk.MergeRoots(context.Background(), nilRoot{}))
	got, _ = trk.sequences.Load(stubTable)
	require.Equal(t, uint64(20), got.v, "a higher root must raise the tracked value")
}

// TestMergeRootsAddsUnseenRelations covers the case dolt_reset --hard actually exists for:
// a table the tracker has no entry for, because it was dropped and the reset brought it
// back.
func TestMergeRootsAddsUnseenRelations(t *testing.T) {
	trk := newStubTracker(&stubSource{value: 7})
	require.NoError(t, trk.MergeRoots(context.Background(), nilRoot{}))

	got, ok := trk.sequences.Load(stubTable)
	require.True(t, ok)
	require.Equal(t, uint64(7), got.v)
}

// TestMergeRootsDoesNotClobberInFlightAllocation pins the per-relation locking in the
// merge. Without it, an allocation parked between its read of the tracked state and its
// write-back overwrites whatever the merge raised the value to, sending the tracker
// backwards and handing out values another branch has already used.
func TestMergeRootsDoesNotClobberInFlightAllocation(t *testing.T) {
	const highWater = uint64(1 << 40)
	trk := newStubTracker(&stubSource{value: highWater})

	gate := gatedState{v: 1, entered: make(chan struct{}), release: make(chan struct{})}
	trk.sequences.Store(stubTable, gate)

	// An in-flight insert allocates off the tracker and parks mid-allocation.
	nextDone := make(chan struct{})
	go func() {
		defer close(nextDone)
		_, err := trk.Next(sql.NewEmptyContext(), stubTable, nil)
		require.NoError(t, err)
	}()
	<-gate.entered

	// dolt_reset --hard merges a much higher value while that insert is parked. It must
	// block behind the allocation rather than interleave with it.
	mergeDone := make(chan struct{})
	go func() {
		defer close(mergeDone)
		require.NoError(t, trk.MergeRoots(context.Background(), nilRoot{}))
	}()
	select {
	case <-mergeDone:
		t.Fatal("merge did not serialize against the in-flight allocation")
	case <-time.After(100 * time.Millisecond):
	}

	close(gate.release)
	<-nextDone
	<-mergeDone

	got, _ := trk.sequences.Load(stubTable)
	require.GreaterOrEqual(t, got.v, highWater,
		"in-flight allocation clobbered the value raised by the concurrent merge")
}

// TestConcurrentMergeRootsWithReaders runs merges against a database that is being read
// and written at the same time, which is the dolt_reset/dolt_checkout-on-separate-sessions
// shape. Under -race it also pins that a merge does not race readers of the tracker's
// initialization result.
func TestConcurrentMergeRootsWithReaders(t *testing.T) {
	trk := newStubTracker(&stubSource{value: 1})
	trk.sequences.Store(stubTable, gatedState{v: 1})

	stop := make(chan struct{})
	var workers sync.WaitGroup

	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var last uint64
			for {
				select {
				case <-stop:
					return
				default:
				}
				cur, err := trk.Current(context.Background(), stubTable)
				require.NoError(t, err)
				require.GreaterOrEqual(t, cur.v, last, "tracked value went backwards")
				last = cur.v

				_, err = trk.Next(sql.NewEmptyContext(), stubTable, nil)
				require.NoError(t, err)
			}
		}()
	}

	for i := 0; i < 200; i++ {
		require.NoError(t, trk.MergeRoots(context.Background(), nilRoot{}, nilRoot{}))
	}
	close(stop)
	workers.Wait()
}

// TestMergeRootsIsCancellableWhileWaitingForARelationLock pins that a merge blocked behind
// a long holder of the per-relation lock gives up when its own query is killed. Outside
// interleaved lock mode that holder is an entire insert statement, so a dolt_reset --hard
// arriving mid-insert would otherwise park somewhere KILL QUERY cannot reach it.
func TestMergeRootsIsCancellableWhileWaitingForARelationLock(t *testing.T) {
	const highWater = uint64(1 << 40)
	trk := newStubTracker(&stubSource{value: highWater})
	trk.sequences.Store(stubTable, gatedState{v: 1})

	// The statement-level lock AcquireLock hands to the engine for the duration of an insert.
	release, err := trk.mm.Lock(context.Background(), stubTable.ToLower())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	mergeErr := make(chan error, 1)
	go func() { mergeErr <- trk.MergeRoots(ctx, nilRoot{}) }()

	select {
	case err := <-mergeErr:
		t.Fatalf("merge returned %v without waiting for the relation lock", err)
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-mergeErr:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(30 * time.Second):
		t.Fatal("merge did not return after its context was canceled")
	}

	got, _ := trk.sequences.Load(stubTable)
	require.Equal(t, uint64(1), got.v, "an abandoned merge must not have applied")

	release()
}

// TestAcquireLockIsCancellable pins the same for the statement-level lock itself: an insert
// waiting on another statement's auto-increment lock answers KILL QUERY.
func TestAcquireLockIsCancellable(t *testing.T) {
	trk := newStubTracker(&stubSource{value: 1})
	trk.lockMode = LockMode_Traditional

	release, err := trk.mm.Lock(context.Background(), stubTable.ToLower())
	require.NoError(t, err)
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		release func()
		err     error
	}
	acquired := make(chan result, 1)
	go func() {
		r, err := trk.AcquireLock(sql.NewContext(ctx), stubTable)
		acquired <- result{release: r, err: err}
	}()

	select {
	case r := <-acquired:
		t.Fatalf("AcquireLock returned (%v) while the lock was held", r.err)
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case r := <-acquired:
		require.ErrorIs(t, r.err, context.Canceled)
		require.Nil(t, r.release)
	case <-time.After(30 * time.Second):
		t.Fatal("AcquireLock did not return after its context was canceled")
	}
}

// countingTableSource wraps doltdb.TableSource and records every relation load so tests can assert
// root-hash deduplication, table-address deduplication, and delta-only diffs.
type countingTableSource struct {
	mu          sync.Mutex
	addrLoads   map[hash.Hash]int
	totalAddr   atomic.Int64
	iterCalls   atomic.Int64
	getRelCalls atomic.Int64
	getRelNames []doltdb.TableName
}

func newCountingTableSource() *countingTableSource {
	return &countingTableSource{
		addrLoads: make(map[hash.Hash]int),
	}
}

func (c *countingTableSource) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.addrLoads = make(map[hash.Hash]int)
	c.totalAddr.Store(0)
	c.iterCalls.Store(0)
	c.getRelCalls.Store(0)
	c.getRelNames = nil
}

func (c *countingTableSource) GetRelation(ctx context.Context, root doltdb.RootValue, tName doltdb.TableName) (*doltdb.Table, string, bool, error) {
	c.getRelCalls.Add(1)
	c.mu.Lock()
	c.getRelNames = append(c.getRelNames, tName)
	c.mu.Unlock()

	return (doltdb.TableSource{}).GetRelation(ctx, root, tName)
}

func (c *countingTableSource) GetRelationByAddr(ctx context.Context, root doltdb.RootValue, addr hash.Hash) (*doltdb.Table, bool, error) {
	c.totalAddr.Add(1)
	c.mu.Lock()
	c.addrLoads[addr]++
	c.mu.Unlock()

	return (doltdb.TableSource{}).GetRelationByAddr(ctx, root, addr)
}

func (c *countingTableSource) IterRelations(ctx context.Context, root doltdb.RootValue) iter.Seq2[doltdb.TableName, *doltdb.Table] {
	c.iterCalls.Add(1)
	return (doltdb.TableSource{}).IterRelations(ctx, root)
}

var _ doltdb.AddressableRelationSource[*doltdb.Table] = (*countingTableSource)(nil)

// nonAddressableTableSource wraps doltdb.TableSource without implementing AddressableRelationSource,
// exercising the fallback path used by Doltgres root-object RelationSources.
type nonAddressableTableSource struct {
	mu          sync.Mutex
	getRelNames []doltdb.TableName
	iterCalls   atomic.Int64
}

func (s *nonAddressableTableSource) GetRelation(ctx context.Context, root doltdb.RootValue, tName doltdb.TableName) (*doltdb.Table, string, bool, error) {
	s.mu.Lock()
	s.getRelNames = append(s.getRelNames, tName)
	s.mu.Unlock()

	return (doltdb.TableSource{}).GetRelation(ctx, root, tName)
}

func (s *nonAddressableTableSource) IterRelations(ctx context.Context, root doltdb.RootValue) iter.Seq2[doltdb.TableName, *doltdb.Table] {
	s.iterCalls.Add(1)
	return (doltdb.TableSource{}).IterRelations(ctx, root)
}

var _ doltdb.RelationSource[*doltdb.Table] = (*nonAddressableTableSource)(nil)

func newTestAutoIncTable(t *testing.T, ctx context.Context, ddb *doltdb.DoltDB, tagOffset uint64, autoInc bool, aiVal uint64) *doltdb.Table {
	t.Helper()

	pkCol := schema.Column{
		Name:          "id",
		Tag:           tagOffset,
		Kind:          typeinfo.Int64Type.NomsKind(),
		IsPartOfPK:    true,
		TypeInfo:      typeinfo.Int64Type,
		AutoIncrement: autoInc,
		Constraints:   []schema.ColConstraint{schema.NotNullConstraint{}},
	}

	valCol := schema.Column{
		Name:     "v",
		Tag:      tagOffset + 1,
		Kind:     typeinfo.Int64Type.NomsKind(),
		TypeInfo: typeinfo.Int64Type,
	}

	sch, err := schema.SchemaFromCols(schema.NewColCollection(pkCol, valCol))
	require.NoError(t, err)

	idx, err := durable.NewEmptyPrimaryIndex(ctx, ddb.ValueReadWriter(), ddb.NodeStore(), sch)
	require.NoError(t, err)

	idxSet, err := durable.NewIndexSet(ctx, ddb.ValueReadWriter(), ddb.NodeStore())
	require.NoError(t, err)

	tbl, err := doltdb.NewTable(ctx, ddb.ValueReadWriter(), ddb.NodeStore(), sch, idx, idxSet, nil)
	require.NoError(t, err)

	if autoInc && aiVal > 0 {
		tbl, err = tbl.SetAutoIncrementValue(ctx, doltdb.AutoIncrementState(aiVal))
		require.NoError(t, err)
	}

	return tbl
}

func TestMergeRootsDeduplicatesSharedRootsAndTables(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	ddb := dEnv.DoltDB(ctx)
	mainCommit, err := ddb.ResolveCommitRef(ctx, ref.NewBranchRef("main"))
	require.NoError(t, err)

	baseRoot, err := mainCommit.GetRootValue(ctx)
	require.NoError(t, err)

	t1Base := newTestAutoIncTable(t, ctx, ddb, 1, true, 10)
	t2Base := newTestAutoIncTable(t, ctx, ddb, 10, true, 20)
	t3NonAI := newTestAutoIncTable(t, ctx, ddb, 20, false, 0)

	rootA, err := baseRoot.PutTable(ctx, doltdb.TableName{Name: "t1"}, t1Base)
	require.NoError(t, err)
	rootA, err = rootA.PutTable(ctx, doltdb.TableName{Name: "t2"}, t2Base)
	require.NoError(t, err)
	rootA, err = rootA.PutTable(ctx, doltdb.TableName{Name: "t3"}, t3NonAI)
	require.NoError(t, err)
	rootA, _, err = ddb.WriteRootValue(ctx, rootA)
	require.NoError(t, err)

	// rootC only changes t1; t2 and t3 keep identical table chunk addresses.
	t1Higher := newTestAutoIncTable(t, ctx, ddb, 1, true, 50)
	rootC, err := rootA.PutTable(ctx, doltdb.TableName{Name: "t1"}, t1Higher)
	require.NoError(t, err)
	rootC, _, err = ddb.WriteRootValue(ctx, rootC)
	require.NoError(t, err)

	// Two working sets with different metadata pointing to rootA, and two pointing to rootC.
	wsA1 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/a1")).WithWorkingRoot(rootA)
	wsA2 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/a2")).WithWorkingRoot(rootA)
	wsC1 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/c1")).WithWorkingRoot(rootC)
	wsC2 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/c2")).WithWorkingRoot(rootC)

	src := newCountingTableSource()
	trk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](
		ctx,
		"db",
		src,
		wsA1,
		wsA2,
		wsC1,
		wsC2,
	)
	require.NoError(t, err)
	defer trk.Close()

	gotT1, err := trk.Current(ctx, doltdb.TableName{Name: "t1"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(50), gotT1)

	gotT2, err := trk.Current(ctx, doltdb.TableName{Name: "t2"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(20), gotT2)

	gotT3, err := trk.Current(ctx, doltdb.TableName{Name: "t3"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(0), gotT3)

	// Must use AddressMap path (never IterRelations) and load each distinct (table, addr) only once:
	// t1@10, t2@20, t3@nonAI, and t1@50 = 4 loads total instead of 4 roots * 3 tables = 12.
	require.Equal(t, int64(0), src.iterCalls.Load())
	require.Equal(t, int64(4), src.totalAddr.Load())
	for addr, count := range src.addrLoads {
		require.Equal(t, 1, count, "table address %s should only be loaded once", addr)
	}
}

func TestNewSequenceTrackerDeduplicatesBranchesAndRemotes(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	ddb := dEnv.DoltDB(ctx)
	mainRef := ref.NewBranchRef("main")
	mainCommit, err := ddb.ResolveCommitRef(ctx, mainRef)
	require.NoError(t, err)

	baseRoot, err := mainCommit.GetRootValue(ctx)
	require.NoError(t, err)

	t1Base := newTestAutoIncTable(t, ctx, ddb, 1, true, 10)
	t2Base := newTestAutoIncTable(t, ctx, ddb, 10, true, 20)
	sharedRoot, err := baseRoot.PutTable(ctx, doltdb.TableName{Name: "t1"}, t1Base)
	require.NoError(t, err)
	sharedRoot, err = sharedRoot.PutTable(ctx, doltdb.TableName{Name: "t2"}, t2Base)
	require.NoError(t, err)
	sharedRoot, sharedRootHash, err := ddb.WriteRootValue(ctx, sharedRoot)
	require.NoError(t, err)

	meta, err := datas.NewCommitMeta("test", "test@dolthub.com", "init")
	require.NoError(t, err)
	sharedCommit, err := ddb.Commit(ctx, sharedRootHash, mainRef, meta)
	require.NoError(t, err)

	mainWSRef, err := ref.WorkingSetRefForHead(mainRef)
	require.NoError(t, err)
	mainWS, err := ddb.ResolveWorkingSet(ctx, mainWSRef)
	require.NoError(t, err)
	mainWSHash, err := mainWS.HashOf()
	require.NoError(t, err)
	require.NoError(t, ddb.UpdateWorkingSet(ctx, mainWSRef, mainWS.WithWorkingRoot(sharedRoot).WithStagedRoot(sharedRoot), mainWSHash, doltdb.TodoWorkingSetMeta(), nil))

	updateBranchWS := func(bRef ref.BranchRef, root doltdb.RootValue, wsMeta *datas.WorkingSetMeta) {
		wsRef, err := ref.WorkingSetRefForHead(bRef)
		require.NoError(t, err)

		var prevHash hash.Hash
		ws, err := ddb.ResolveWorkingSet(ctx, wsRef)
		if err == doltdb.ErrWorkingSetNotFound {
			ws = doltdb.EmptyWorkingSet(wsRef)
		} else {
			require.NoError(t, err)
			prevHash, err = ws.HashOf()
			require.NoError(t, err)
		}

		require.NoError(t, ddb.UpdateWorkingSet(ctx, wsRef, ws.WithWorkingRoot(root).WithStagedRoot(root), prevHash, wsMeta, nil))
	}

	// Create 15 branches sharing sharedRoot with distinct working set metadata timestamps.
	for i := 0; i < 15; i++ {
		bRef := ref.NewBranchRef(fmt.Sprintf("b-%d", i))
		require.NoError(t, ddb.NewBranchAtCommit(ctx, bRef, sharedCommit, nil))

		wsMeta := &datas.WorkingSetMeta{
			Name:      "test",
			Email:     "test@dolthub.com",
			Timestamp: uint64(1000 + i),
		}
		updateBranchWS(bRef, sharedRoot, wsMeta)
	}

	// Create 1 branch updating only t1 to 75.
	t1Branch := newTestAutoIncTable(t, ctx, ddb, 1, true, 75)
	branchRoot, err := sharedRoot.PutTable(ctx, doltdb.TableName{Name: "t1"}, t1Branch)
	require.NoError(t, err)
	branchRoot, _, err = ddb.WriteRootValue(ctx, branchRoot)
	require.NoError(t, err)

	modBranchRef := ref.NewBranchRef("mod-branch")
	require.NoError(t, ddb.NewBranchAtCommit(ctx, modBranchRef, sharedCommit, nil))
	updateBranchWS(modBranchRef, branchRoot, doltdb.TodoWorkingSetMeta())

	// Create 1 remote ref updating only t2 to 99.
	t2Remote := newTestAutoIncTable(t, ctx, ddb, 10, true, 99)
	remoteRoot, err := sharedRoot.PutTable(ctx, doltdb.TableName{Name: "t2"}, t2Remote)
	require.NoError(t, err)
	remoteRoot, remoteRootHash, err := ddb.WriteRootValue(ctx, remoteRoot)
	require.NoError(t, err)
	_, err = ddb.Commit(ctx, remoteRootHash, ref.NewRemoteRef("origin", "remote-feat"), meta)
	require.NoError(t, err)

	src := newCountingTableSource()
	trk, err := NewSequenceTracker[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", ddb, src)
	require.NoError(t, err)
	defer trk.Close()

	gotT1, err := trk.Current(ctx, doltdb.TableName{Name: "t1"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(75), gotT1)

	gotT2, err := trk.Current(ctx, doltdb.TableName{Name: "t2"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(99), gotT2)

	// Only 4 distinct (table, addr) pairs across all 18 branches/remotes:
	// t1@10, t2@20, t1@75, t2@99.
	require.Equal(t, int64(4), src.totalAddr.Load())
}

func TestMergeRootDiffSkipsUnchangedTables(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	ddb := dEnv.DoltDB(ctx)
	mainCommit, err := ddb.ResolveCommitRef(ctx, ref.NewBranchRef("main"))
	require.NoError(t, err)

	baseRoot, err := mainCommit.GetRootValue(ctx)
	require.NoError(t, err)

	t1 := newTestAutoIncTable(t, ctx, ddb, 1, true, 10)
	t2 := newTestAutoIncTable(t, ctx, ddb, 10, true, 20)
	t3 := newTestAutoIncTable(t, ctx, ddb, 20, true, 30)

	fromRoot, err := baseRoot.PutTable(ctx, doltdb.TableName{Name: "t1"}, t1)
	require.NoError(t, err)
	fromRoot, err = fromRoot.PutTable(ctx, doltdb.TableName{Name: "t2"}, t2)
	require.NoError(t, err)
	fromRoot, err = fromRoot.PutTable(ctx, doltdb.TableName{Name: "t3"}, t3)
	require.NoError(t, err)
	fromRoot, _, err = ddb.WriteRootValue(ctx, fromRoot)
	require.NoError(t, err)

	// Modify t2 and add t4; leave t1 and t3 untouched.
	t2New := newTestAutoIncTable(t, ctx, ddb, 10, true, 55)
	t4New := newTestAutoIncTable(t, ctx, ddb, 30, true, 40)
	toRoot, err := fromRoot.PutTable(ctx, doltdb.TableName{Name: "t2"}, t2New)
	require.NoError(t, err)
	toRoot, err = toRoot.PutTable(ctx, doltdb.TableName{Name: "t4"}, t4New)
	require.NoError(t, err)
	toRoot, _, err = ddb.WriteRootValue(ctx, toRoot)
	require.NoError(t, err)

	src := newCountingTableSource()
	trk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", src, fromRoot)
	require.NoError(t, err)
	defer trk.Close()

	require.NoError(t, trk.awaitInit(ctx))
	src.reset()

	// Diffing identical roots is a no-op with zero table loads.
	require.NoError(t, trk.MergeRootDiff(ctx, fromRoot, fromRoot))
	require.Equal(t, int64(0), src.totalAddr.Load())

	// Diffing fromRoot -> toRoot only loads the 2 changed/added tables (t2 and t4).
	require.NoError(t, trk.MergeRootDiff(ctx, fromRoot, toRoot))
	require.Equal(t, int64(2), src.totalAddr.Load())
	require.Equal(t, int64(0), src.iterCalls.Load())

	gotT1, err := trk.Current(ctx, doltdb.TableName{Name: "t1"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(10), gotT1)

	gotT2, err := trk.Current(ctx, doltdb.TableName{Name: "t2"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(55), gotT2)

	gotT3, err := trk.Current(ctx, doltdb.TableName{Name: "t3"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(30), gotT3)

	gotT4, err := trk.Current(ctx, doltdb.TableName{Name: "t4"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(40), gotT4)

	// Non-AddressableRelationSource falls back to IterRelations on differing roots,
	// and skips work when root hashes are identical.
	fallbackSrc := &nonAddressableTableSource{}
	fallbackTrk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", fallbackSrc, fromRoot)
	require.NoError(t, err)
	defer fallbackTrk.Close()

	require.NoError(t, fallbackTrk.awaitInit(ctx))
	fallbackSrc.iterCalls.Store(0)

	require.NoError(t, fallbackTrk.MergeRootDiff(ctx, fromRoot, fromRoot))
	require.Equal(t, int64(0), fallbackSrc.iterCalls.Load())

	require.NoError(t, fallbackTrk.MergeRootDiff(ctx, fromRoot, toRoot))
	require.Equal(t, int64(1), fallbackSrc.iterCalls.Load())

	gotT4Fallback, err := fallbackTrk.Current(ctx, doltdb.TableName{Name: "t4"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(40), gotT4Fallback)
}

func TestDropRelationAndStateAcrossOtherBranchesPreserveCaseAndDeduplicate(t *testing.T) {
	ctx := context.Background()
	sqlCtx := sql.NewEmptyContext()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	ddb := dEnv.DoltDB(ctx)
	mainRef := ref.NewBranchRef("main")
	mainCommit, err := ddb.ResolveCommitRef(ctx, mainRef)
	require.NoError(t, err)

	baseRoot, err := mainCommit.GetRootValue(ctx)
	require.NoError(t, err)

	mixedName := doltdb.TableName{Name: "MyMixedTable"}
	tbl30 := newTestAutoIncTable(t, ctx, ddb, 1, true, 30)
	tbl15 := newTestAutoIncTable(t, ctx, ddb, 1, true, 15)
	tbl88 := newTestAutoIncTable(t, ctx, ddb, 1, true, 88)
	otherTbl := newTestAutoIncTable(t, ctx, ddb, 10, false, 0)

	rootA, err := baseRoot.PutTable(ctx, mixedName, tbl30)
	require.NoError(t, err)
	rootA, _, err = ddb.WriteRootValue(ctx, rootA)
	require.NoError(t, err)

	// rootB has a different root hash (extra unrelated table), but identical MyMixedTable address!
	rootB, err := rootA.PutTable(ctx, doltdb.TableName{Name: "unrelated"}, otherTbl)
	require.NoError(t, err)
	rootB, _, err = ddb.WriteRootValue(ctx, rootB)
	require.NoError(t, err)

	rootC, err := baseRoot.PutTable(ctx, mixedName, tbl15)
	require.NoError(t, err)
	rootC, _, err = ddb.WriteRootValue(ctx, rootC)
	require.NoError(t, err)

	wsA1 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/a1")).WithWorkingRoot(rootA)
	wsA2 := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/a2")).WithWorkingRoot(rootA)
	wsB := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/b")).WithWorkingRoot(rootB)
	wsC := doltdb.EmptyWorkingSet(ref.NewWorkingSetRef("heads/c")).WithWorkingRoot(rootC)

	t.Run("DropRelationDeduplicatesRootsAndTableAddrs", func(t *testing.T) {
		src := newCountingTableSource()
		trk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", src)
		require.NoError(t, err)
		defer trk.Close()

		require.NoError(t, trk.AddNewRelation(ctx, mixedName, 100))
		src.reset()

		require.NoError(t, trk.DropRelation(sqlCtx, mixedName, wsA1, wsA2, wsB, wsC))

		got, err := trk.Current(ctx, mixedName)
		require.NoError(t, err)
		require.Equal(t, doltdb.AutoIncrementState(30), got)

		// wsA2 shares rootA with wsA1, and wsB shares MyMixedTable's table addr with wsA1.
		// Only tbl30 and tbl15 should be loaded (2 loads instead of 4).
		require.Equal(t, int64(2), src.totalAddr.Load())
	})

	t.Run("DropRelationPreservesOriginalCaseForRelationSource", func(t *testing.T) {
		src := &nonAddressableTableSource{}
		trk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", src)
		require.NoError(t, err)
		defer trk.Close()

		require.NoError(t, trk.AddNewRelation(ctx, mixedName, 100))
		require.NoError(t, trk.DropRelation(sqlCtx, mixedName, wsA1, wsA2, wsC))

		got, err := trk.Current(ctx, doltdb.TableName{Name: "mymixedtable"})
		require.NoError(t, err)
		require.Equal(t, doltdb.AutoIncrementState(30), got)

		// wsA2 shares rootA with wsA1, so GetRelation is called twice (rootA, rootC),
		// both times preserving original "MyMixedTable" casing.
		require.Equal(t, []doltdb.TableName{mixedName, mixedName}, src.getRelNames)
	})

	t.Run("InitSequenceForRewritePreservesCaseAndDeduplicates", func(t *testing.T) {
		meta, err := datas.NewCommitMeta("test", "test@dolthub.com", "branch commit")
		require.NoError(t, err)

		rootRemote, err := baseRoot.PutTable(ctx, mixedName, tbl88)
		require.NoError(t, err)
		rootRemote, rootRemoteHash, err := ddb.WriteRootValue(ctx, rootRemote)
		require.NoError(t, err)
		_, err = ddb.Commit(ctx, rootRemoteHash, ref.NewRemoteRef("origin", "feat"), meta)
		require.NoError(t, err)

		for _, name := range []string{"dup1", "dup2"} {
			bRef := ref.NewBranchRef(name)
			require.NoError(t, ddb.NewBranchAtCommit(ctx, bRef, mainCommit, nil))

			wsRef, err := ref.WorkingSetRefForHead(bRef)
			require.NoError(t, err)

			var prevHash hash.Hash
			ws, err := ddb.ResolveWorkingSet(ctx, wsRef)
			if err == doltdb.ErrWorkingSetNotFound {
				ws = doltdb.EmptyWorkingSet(wsRef)
			} else {
				require.NoError(t, err)
				prevHash, err = ws.HashOf()
				require.NoError(t, err)
			}

			require.NoError(t, ddb.UpdateWorkingSet(ctx, wsRef, ws.WithWorkingRoot(rootA).WithStagedRoot(rootA), prevHash, doltdb.TodoWorkingSetMeta(), nil))
		}

		mainWSRef, err := ref.WorkingSetRefForHead(mainRef)
		require.NoError(t, err)

		src := newCountingTableSource()
		trk, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", src)
		require.NoError(t, err)
		defer trk.Close()

		require.NoError(t, trk.InitSequenceForRewrite(sqlCtx, mixedName, ddb, mainWSRef, 1))

		got, err := trk.Current(ctx, mixedName)
		require.NoError(t, err)
		require.Equal(t, doltdb.AutoIncrementState(88), got)
		// dup1 and dup2 share rootA; only rootA (tbl30) and remote (tbl88) are loaded.
		require.Equal(t, int64(2), src.totalAddr.Load())

		nonAddrSrc := &nonAddressableTableSource{}
		trk2, err := NewSequenceTrackerFromRoots[*doltdb.Table, doltdb.AutoIncrementState, uint64](ctx, "db", nonAddrSrc)
		require.NoError(t, err)
		defer trk2.Close()

		require.NoError(t, trk2.InitSequenceForRewrite(sqlCtx, mixedName, ddb, mainWSRef, 1))
		require.NotEmpty(t, nonAddrSrc.getRelNames)
		for _, seenName := range nonAddrSrc.getRelNames {
			require.Equal(t, mixedName, seenName)
		}
	})
}
