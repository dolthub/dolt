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

package doltdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/libraries/utils/test"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

const (
	idTag        = 0
	firstTag     = 1
	lastTag      = 2
	isMarriedTag = 3
	ageTag       = 4
	emptyTag     = 5
)
const testSchemaIndexName = "idx_name"
const testSchemaIndexAge = "idx_age"

var id0, _ = uuid.NewRandom()
var id1, _ = uuid.NewRandom()
var id2, _ = uuid.NewRandom()
var id3, _ = uuid.NewRandom()

func createTestSchema(t *testing.T) schema.Schema {
	colColl := schema.NewColCollection(
		schema.NewColumn("id", idTag, types.UUIDKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("first", firstTag, types.StringKind, false, schema.NotNullConstraint{}),
		schema.NewColumn("last", lastTag, types.StringKind, false, schema.NotNullConstraint{}),
		schema.NewColumn("is_married", isMarriedTag, types.BoolKind, false),
		schema.NewColumn("age", ageTag, types.UintKind, false),
		schema.NewColumn("empty", emptyTag, types.IntKind, false),
	)
	sch, err := schema.SchemaFromCols(colColl)
	require.NoError(t, err)
	_, err = sch.Indexes().AddIndexByColTags(testSchemaIndexName, []uint64{firstTag, lastTag}, nil, schema.IndexProperties{IsUnique: false, Comment: ""})
	require.NoError(t, err)
	_, err = sch.Indexes().AddIndexByColTags(testSchemaIndexAge, []uint64{ageTag}, nil, schema.IndexProperties{IsUnique: false, Comment: ""})
	require.NoError(t, err)
	return sch
}

func CreateTestTable(vrw types.ValueReadWriter, ns tree.NodeStore, tSchema schema.Schema, rowData durable.Index) (*Table, error) {
	tbl, err := NewTable(context.Background(), vrw, ns, tSchema, rowData, nil, nil)

	if err != nil {
		return nil, err
	}

	return tbl, nil
}

func TestIsValidTableName(t *testing.T) {
	assert.True(t, IsValidTableName("a"))
	assert.True(t, IsValidTableName("a1"))
	assert.True(t, IsValidTableName("_a1"))
	assert.True(t, IsValidTableName("a1_b_c------1"))
	assert.True(t, IsValidTableName("Add-098234_lkjasdf0p98"))
	assert.True(t, IsValidTableName("1"))
	assert.True(t, IsValidTableName("-"))
	assert.True(t, IsValidTableName("-a"))
	assert.True(t, IsValidTableName("a1-"))
	assert.True(t, IsValidTableName("ab!!c"))
	assert.True(t, IsValidTableName("           space"))
	assert.True(t, IsValidTableName("this     is     ok"))
	assert.True(t, IsValidTableName(" ~!@#$%^&*()_+`-=[]{}|;':\",./<>?"))
	assert.True(t, IsValidTableName("あえいおう"))
	assert.True(t, IsValidTableName("might/be/problematic"))
	assert.False(t, IsValidTableName(""))
	assert.False(t, IsValidTableName(string(rune(0))))
	assert.False(t, IsValidTableName("𐌃𐌏𐌋𐌕"))
	assert.False(t, IsValidTableName("space            "))
}

// DO NOT CHANGE THIS TEST
// It is necessary to ensure consistent system table definitions
// for more info: https://github.com/dolthub/dolt/pull/663
func TestSystemTableTags(t *testing.T) {
	var sysTableMin uint64 = 1 << 51

	t.Run("asdf", func(t *testing.T) {
		assert.Equal(t, sysTableMin, schema.SystemTableReservedMin)
	})
	t.Run("dolt_doc tags", func(t *testing.T) {
		docTableMin := sysTableMin + uint64(5)
		assert.Equal(t, docTableMin+0, schema.DocNameTag)
		assert.Equal(t, docTableMin+1, schema.DocTextTag)
	})
	t.Run("dolt_history_ tags", func(t *testing.T) {
		doltHistoryMin := sysTableMin + uint64(1000)
		assert.Equal(t, doltHistoryMin+0, schema.HistoryCommitterTag)
		assert.Equal(t, doltHistoryMin+1, schema.HistoryCommitHashTag)
		assert.Equal(t, doltHistoryMin+2, schema.HistoryCommitDateTag)
	})
	t.Run("dolt_diff_ tags", func(t *testing.T) {
		diffTableMin := sysTableMin + uint64(2000)
		assert.Equal(t, diffTableMin+0, schema.DiffCommitTag)
	})
	t.Run("dolt_query_catalog tags", func(t *testing.T) {
		queryCatalogMin := sysTableMin + uint64(3005)
		assert.Equal(t, queryCatalogMin+0, schema.QueryCatalogIdTag)
		assert.Equal(t, queryCatalogMin+1, schema.QueryCatalogOrderTag)
		assert.Equal(t, queryCatalogMin+2, schema.QueryCatalogNameTag)
		assert.Equal(t, queryCatalogMin+3, schema.QueryCatalogQueryTag)
		assert.Equal(t, queryCatalogMin+4, schema.QueryCatalogDescriptionTag)
	})
	t.Run("dolt_schemas tags", func(t *testing.T) {
		doltSchemasMin := sysTableMin + uint64(4007)
		assert.Equal(t, doltSchemasMin+0, schema.DoltSchemasIdTag)
		assert.Equal(t, doltSchemasMin+1, schema.DoltSchemasTypeTag)
		assert.Equal(t, doltSchemasMin+2, schema.DoltSchemasNameTag)
		assert.Equal(t, doltSchemasMin+3, schema.DoltSchemasFragmentTag)
		assert.Equal(t, doltSchemasMin+4, schema.DoltSchemasExtraTag)
	})
	t.Run("dolt_conflicts_ tags", func(t *testing.T) {
		doltConflictsMin := sysTableMin + uint64(7000)
		assert.Equal(t, doltConflictsMin+0, schema.DoltConflictsOurDiffTypeTag)
		assert.Equal(t, doltConflictsMin+1, schema.DoltConflictsTheirDiffTypeTag)
		assert.Equal(t, doltConflictsMin+2, schema.DoltConflictsBaseCardinalityTag)
		assert.Equal(t, doltConflictsMin+3, schema.DoltConflictsOurCardinalityTag)
		assert.Equal(t, doltConflictsMin+4, schema.DoltConflictsTheirCardinalityTag)
	})
}

func TestEmptyInMemoryRepoCreation(t *testing.T) {
	ddb, err := LoadDoltDB(context.Background(), types.Format_DOLT, InMemDoltDB, filesys.LocalFS)

	if err != nil {
		t.Fatal("Failed to load db")
	}
	defer ddb.Close()

	err = ddb.WriteEmptyRepo(context.Background(), "master", "Bill Billerson", "bigbillieb@fake.horse")

	if err != nil {
		t.Fatal("Unexpected error creating empty repo", err)
	}

	cs, _ := NewCommitSpec("master")
	optCmt, err := ddb.Resolve(context.Background(), cs, nil)
	if err != nil {
		t.Fatal("Could not find commit")
	}
	commit, ok := optCmt.ToCommit()
	assert.True(t, ok)

	h, err := commit.HashOf()
	assert.NoError(t, err)
	cs2, _ := NewCommitSpec(h.String())
	_, err = ddb.Resolve(context.Background(), cs2, nil)

	if err != nil {
		t.Fatal("Failed to get commit by hash")
	}
}

func TestCopyWorkingSetPreservesDestination(t *testing.T) {
	ddb, ctx, commit := newMemDoltDBWithDefaultBranch(t, "main")
	root, err := commit.GetRootValue(ctx)
	require.NoError(t, err)
	source := ref.NewWorkingSetRef("heads/main")
	target := ref.NewWorkingSetRef("heads/copy")
	ws := EmptyWorkingSet(source).WithWorkingRoot(root).WithStagedRoot(root)
	require.ErrorContains(t, ddb.UpdateWorkingSet(ctx, target, ws, hash.Hash{}, TodoWorkingSetMeta(), nil), "does not match target")
	_, err = ddb.ResolveWorkingSet(ctx, target)
	require.ErrorIs(t, err, ErrWorkingSetNotFound)
	require.NoError(t, ddb.UpdateWorkingSet(ctx, source, ws, hash.Hash{}, TodoWorkingSetMeta(), nil))
	// A branch's working set can only be written while the branch exists
	require.ErrorIs(t, ddb.CopyWorkingSet(ctx, source, target, false), datas.ErrHeadNotFound)
	require.NoError(t, ddb.SetHeadToCommit(ctx, ref.NewBranchRef("copy"), commit))
	require.NoError(t, ddb.CopyWorkingSet(ctx, source, target, false))
	copied, err := ddb.ResolveWorkingSet(ctx, target)
	require.NoError(t, err)
	require.Equal(t, target, copied.Ref())
	require.Equal(t, source, ws.Ref())
	require.Error(t, ddb.CopyWorkingSet(ctx, source, target, false))
	require.NoError(t, ddb.CopyWorkingSet(ctx, source, target, true))
}

type workingRootListener struct {
	updated func(string, RootValue, RootValue)
}

type batchCommitHook struct {
	datasets        []string
	skipWorkingSets bool
}

func (h *batchCommitHook) Execute(_ context.Context, ds datas.Dataset, _ *DoltDB) (func(context.Context) error, error) {
	h.datasets = append(h.datasets, ds.ID())
	return func(context.Context) error {
		return nil
	}, nil
}
func (h *batchCommitHook) ExecuteForWorkingSets() bool {
	return !h.skipWorkingSets
}
func (*batchCommitHook) ExecuteForReplicaWrite() bool {
	return false
}

func (l workingRootListener) WorkingRootUpdated(_ *sql.Context, _ string, branch string, previous, current RootValue) error {
	l.updated(branch, previous, current)
	return nil
}
func (workingRootListener) DatabaseCreated(*sql.Context, string) error {
	return nil
}
func (workingRootListener) DatabaseDropped(*sql.Context, string) error {
	return nil
}

type notificationSnapshotCountingDatabase struct {
	datas.Database
	snapshots int
}

func (db *notificationSnapshotCountingDatabase) GetDatasetByRootHash(ctx context.Context, id string, root hash.Hash) (datas.Dataset, error) {
	db.snapshots++
	return db.Database.GetDatasetByRootHash(ctx, id, root)
}

type notificationValueCountingStore struct {
	types.ValueReadWriter
	reads int
}

func (s *notificationValueCountingStore) MustReadValue(ctx context.Context, h hash.Hash) (types.Value, error) {
	s.reads++
	return s.ValueReadWriter.MustReadValue(ctx, h)
}

func TestCommitHeadUpdatesOnlyLoadsWorkingSetsForListeners(t *testing.T) {
	for _, test := range []struct {
		name       string
		listener   bool
		sqlContext bool
	}{
		{"no listeners", false, true},
		{"listener", true, true},
		{"non-SQL context", true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ddb, ctx, commit := newMemDoltDBWithDefaultBranch(t, "main")
			root, err := commit.GetRootValue(ctx)
			require.NoError(t, err)
			ws := EmptyWorkingSet(ref.NewWorkingSetRef("heads/main")).WithWorkingRoot(root).WithStagedRoot(root)
			require.NoError(t, ddb.UpdateWorkingSet(ctx, ws.Ref(), ws, hash.Hash{}, TodoWorkingSetMeta(), nil))
			ws, err = ddb.ResolveWorkingSet(ctx, ws.Ref())
			require.NoError(t, err)
			previous, err := ws.HashOf()
			require.NoError(t, err)

			listeners := DatabaseUpdateListeners
			t.Cleanup(func() {
				DatabaseUpdateListeners = listeners
			})
			DatabaseUpdateListeners = nil
			called := 0
			if test.listener {
				DatabaseUpdateListeners = []DatabaseUpdateListener{workingRootListener{func(_ string, _, _ RootValue) {
					called++
				}}}
			}
			if test.sqlContext {
				ctx = sql.NewContext(ctx)
			}
			db := &notificationSnapshotCountingDatabase{
				Database: ddb.db.Database,
			}
			ddb.db.Database = db
			store := &notificationValueCountingStore{
				ValueReadWriter: ddb.vrw,
			}
			ddb.vrw = store
			heads, err := ddb.CommitHeadUpdates(ctx, []HeadUpdate{WorkingSetUpdate{
				WorkingSet: ws,
				PrevHash:   previous,
				Meta:       TodoWorkingSetMeta(),
			}}, nil)
			require.NoError(t, err)
			require.Len(t, heads, 1)
			if test.listener && test.sqlContext {
				require.Equal(t, 1, called)
				require.Equal(t, 1, db.snapshots)
				require.Positive(t, store.reads)
			} else {
				require.Zero(t, called)
				require.Zero(t, db.snapshots)
				require.Zero(t, store.reads, "neither before nor after working sets should be loaded")
			}
		})
	}
}

func TestResolveTagWithNonTagHead(t *testing.T) {
	ddb, ctx, commit := newMemDoltDBWithDefaultBranch(t, "main")
	tagRef := ref.NewTagRef("invalid-tag")
	// A ref in the tag namespace must point to a tag, not directly to a commit.
	require.NoError(t, ddb.SetHeadToCommit(ctx, tagRef, commit))
	root, err := ddb.NomsRoot(ctx)
	require.NoError(t, err)

	_, err = ddb.ResolveTag(ctx, tagRef)
	require.EqualError(t, err, "tagRef refs/tags/invalid-tag head is not a tag")
	_, err = ddb.ResolveTagAtRoot(ctx, tagRef, root)
	require.EqualError(t, err, "tagRef refs/tags/invalid-tag head is not a tag")
}

func TestLoadNonExistentLocalFSRepo(t *testing.T) {
	_, err := test.ChangeToTestDir("TestLoadRepo")

	if err != nil {
		panic("Couldn't change the working directory to the test directory.")
	}

	ddb, err := LoadDoltDB(context.Background(), types.Format_DOLT, LocalDirDoltDB, filesys.LocalFS)
	assert.Nil(t, ddb, "Should return nil when loading a non-existent data dir")
	assert.Error(t, err, "Should see an error here")
}

func TestLoadBadLocalFSRepo(t *testing.T) {
	testDir, err := test.ChangeToTestDir("TestLoadRepo")

	if err != nil {
		panic("Couldn't change the working directory to the test directory.")
	}

	contents := []byte("not a directory")
	os.WriteFile(filepath.Join(testDir, dbfactory.DoltDataDir), contents, 0644)

	ddb, err := LoadDoltDB(context.Background(), types.Format_DOLT, LocalDirDoltDB, filesys.LocalFS)
	assert.Nil(t, ddb, "Should return nil when loading a non-directory data dir file")
	assert.Error(t, err, "Should see an error here")
}

func TestResolveCommitRefFailsAfterClose(t *testing.T) {
	ctx := context.Background()
	fs, err := filesys.LocalFS.WithWorkingDir(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, fs.MkDirs(dbfactory.DoltDataDir))
	params := map[string]any{dbfactory.DisableSingletonCacheParam: struct{}{}}
	ddb, err := LoadDoltDBWithParams(ctx, types.Format_DOLT, LocalDirDoltDB, fs, params)
	require.NoError(t, err)
	require.NoError(t, ddb.WriteEmptyRepo(ctx, "main", "Bill Billerson", "bigbillieb@fake.horse"))

	// Populate the value caches, which would otherwise serve this after Close.
	branch := ref.NewBranchRef("main")
	_, err = ddb.ResolveCommitRef(ctx, branch)
	require.NoError(t, err)

	require.NoError(t, ddb.Close())
	_, err = ddb.ResolveCommitRef(ctx, branch)
	require.ErrorIs(t, err, chunks.ErrStoreClosed)
}

func TestLDNoms(t *testing.T) {
	testDir, err := test.ChangeToTestDir("TestLoadRepo")

	if err != nil {
		panic("Couldn't change the working directory to the test directory.")
	}

	committerName := "Bill Billerson"
	committerEmail := "bigbillieb@fake.horse"

	// Create an empty repo in a temp dir on the filesys
	{
		err := filesys.LocalFS.MkDirs(filepath.Join(testDir, dbfactory.DoltDataDir))

		if err != nil {
			t.Fatal("Failed to create noms directory")
		}

		ddb, err := LoadDoltDB(context.Background(), types.Format_DOLT, LocalDirDoltDB, filesys.LocalFS)
		require.NoError(t, err)
		err = ddb.WriteEmptyRepo(context.Background(), "master", committerName, committerEmail)

		if err != nil {
			t.Fatal("Unexpected error creating empty repo", err)
		}
		require.NoError(t, ddb.Close())
	}

	// read the empty repo back and add a new table.  Write the value, but don't commit
	var valHash hash.Hash
	var tbl *Table
	{
		ddb, err := LoadDoltDB(context.Background(), types.Format_DOLT, LocalDirDoltDB, filesys.LocalFS)
		require.NoError(t, err)
		defer ddb.Close()
		cs, _ := NewCommitSpec("master")
		optCmt, err := ddb.Resolve(context.Background(), cs, nil)
		if err != nil {
			t.Fatal("Couldn't find commit")
		}
		commit, ok := optCmt.ToCommit()
		assert.True(t, ok)

		meta, err := commit.GetCommitMeta(context.Background())
		assert.NoError(t, err)

		if meta.Committer.Name != committerName || meta.Committer.Email != committerEmail {
			t.Error("Unexpected metadata")
		}

		root, err := commit.GetRootValue(context.Background())

		assert.NoError(t, err)

		names, err := root.GetTableNames(context.Background(), DefaultSchemaName, true)
		assert.NoError(t, err)
		if len(names) != 0 {
			t.Fatal("There should be no tables in empty db")
		}

		ctx := context.Background()
		tSchema := createTestSchema(t)
		rowData, err := durable.NewEmptyPrimaryIndex(ctx, ddb.vrw, ddb.ns, tSchema)
		if err != nil {
			t.Fatal("Failed to create new empty index")
		}

		tbl, err = CreateTestTable(ddb.vrw, ddb.ns, tSchema, rowData)
		if err != nil {
			t.Fatal("Failed to create test table with data")
		}

		root, err = root.PutTable(context.Background(), TableName{Name: "test"}, tbl)
		assert.NoError(t, err)

		root, valHash, err = ddb.WriteRootValue(context.Background(), root)
		assert.NoError(t, err)

		meta, err = datas.NewCommitMeta(committerName, committerEmail, "Sample data")
		if err != nil {
			t.Error("Failed to commit")
		}

		commit, err = ddb.Commit(context.Background(), valHash, ref.NewBranchRef("master"), meta)
		if err != nil {
			t.Error("Failed to commit")
		}

		rootHash, err := ddb.NomsRoot(context.Background())
		if err != nil {
			t.Error("Failed to get root hash")
		}
		branches, err := ddb.GetBranchesByRootHash(context.Background(), rootHash)
		if err != nil {
			t.Error("Failed to get branches by root hash")
		}
		assert.Equal(t, len(branches), 1)
		assert.Equal(t, branches[0].Ref.GetPath(), "master")

		numParents := commit.NumParents()
		assert.NoError(t, err)

		if numParents != 1 {
			t.Error("Unexpected ancestry")
		}

		root, err = commit.GetRootValue(context.Background())
		assert.NoError(t, err)

		readTable, ok, err := root.GetTable(context.Background(), TableName{Name: "test"})
		assert.NoError(t, err)

		if !ok {
			t.Error("Could not retrieve test table")
		}

		ts, err := tbl.GetSchema(context.Background())
		require.NoError(t, err)

		rs, err := readTable.GetSchema(context.Background())
		require.NoError(t, err)

		if !schema.SchemasAreEqual(ts, rs) {
			t.Error("Unexpected schema")
		}
	}
}

func TestResolveUniqueBranchRootValues(t *testing.T) {
	ctx := context.Background()
	const committerName = "test"
	const committerEmail = "test@dolthub.com"

	ddb, err := LoadDoltDB(ctx, types.Format_DOLT, InMemDoltDB, filesys.LocalFS)
	require.NoError(t, err)
	defer ddb.Close()

	require.NoError(t, ddb.WriteEmptyRepo(ctx, "main", committerName, committerEmail))

	mainRef := ref.NewBranchRef("main")
	mainCommit, err := ddb.ResolveCommitRef(ctx, mainRef)
	require.NoError(t, err)

	mainRoot, err := mainCommit.GetRootValue(ctx)
	require.NoError(t, err)
	mainRootHash, err := mainRoot.HashOf()
	require.NoError(t, err)

	mainWSRef, err := ref.WorkingSetRefForHead(mainRef)
	require.NoError(t, err)

	updateBranchWS := func(bRef ref.BranchRef, root RootValue, meta *datas.WorkingSetMeta) ref.WorkingSetRef {
		wsRef, err := ref.WorkingSetRefForHead(bRef)
		require.NoError(t, err)

		var prevHash hash.Hash
		ws, err := ddb.ResolveWorkingSet(ctx, wsRef)
		if err == ErrWorkingSetNotFound {
			ws = EmptyWorkingSet(wsRef)
		} else {
			require.NoError(t, err)
			prevHash, err = ws.HashOf()
			require.NoError(t, err)
		}

		ws = ws.WithWorkingRoot(root).WithStagedRoot(root)
		require.NoError(t, ddb.UpdateWorkingSet(ctx, wsRef, ws, prevHash, meta, nil))
		return wsRef
	}

	// Create 5 branches sharing the exact same root via working sets with distinct timestamps.
	for i := 0; i < 5; i++ {
		bRef := ref.NewBranchRef(fmt.Sprintf("shared-%d", i))
		require.NoError(t, ddb.NewBranchAtCommit(ctx, bRef, mainCommit, nil))

		meta := &datas.WorkingSetMeta{
			Name:      committerName,
			Email:     committerEmail,
			Timestamp: uint64(100 + i),
		}
		updateBranchWS(bRef, mainRoot, meta)
	}

	// Create a branch with a modified working root (new table).
	tSchema := createTestSchema(t)
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, ddb.vrw, ddb.ns, tSchema)
	require.NoError(t, err)
	tbl, err := CreateTestTable(ddb.vrw, ddb.ns, tSchema, rowData)
	require.NoError(t, err)

	modifiedRoot, err := mainRoot.PutTable(ctx, TableName{Name: "t1"}, tbl)
	require.NoError(t, err)
	modifiedRoot, modifiedRootHash, err := ddb.WriteRootValue(ctx, modifiedRoot)
	require.NoError(t, err)

	modBranch := ref.NewBranchRef("modified")
	require.NoError(t, ddb.NewBranchAtCommit(ctx, modBranch, mainCommit, nil))
	modWSRef := updateBranchWS(modBranch, modifiedRoot, TodoWorkingSetMeta())

	// Create a remote ref pointing to a third distinct root.
	remoteRoot, err := mainRoot.PutTable(ctx, TableName{Name: "t_remote"}, tbl)
	require.NoError(t, err)
	remoteRoot, remoteRootHash, err := ddb.WriteRootValue(ctx, remoteRoot)
	require.NoError(t, err)

	meta, err := datas.NewCommitMeta(committerName, committerEmail, "remote commit")
	require.NoError(t, err)
	remoteCommit, err := ddb.Commit(ctx, remoteRootHash, ref.NewRemoteRef("origin", "feat"), meta)
	require.NoError(t, err)
	require.NotNil(t, remoteCommit)

	collectHashes := func(roots []RootValue) map[hash.Hash]struct{} {
		res := make(map[hash.Hash]struct{}, len(roots))
		for _, r := range roots {
			h, err := r.HashOf()
			require.NoError(t, err)
			res[h] = struct{}{}
		}

		return res
	}

	// Including remotes: 8 refs total, only 3 unique roots.
	roots, err := ddb.ResolveUniqueBranchRootValues(ctx, nil, true)
	require.NoError(t, err)
	require.Len(t, roots, 3)
	hashes := collectHashes(roots)
	assert.Contains(t, hashes, mainRootHash)
	assert.Contains(t, hashes, modifiedRootHash)
	assert.Contains(t, hashes, remoteRootHash)

	// Excluding remotes: only 2 unique roots.
	roots, err = ddb.ResolveUniqueBranchRootValues(ctx, nil, false)
	require.NoError(t, err)
	require.Len(t, roots, 2)
	hashes = collectHashes(roots)
	assert.Contains(t, hashes, mainRootHash)
	assert.Contains(t, hashes, modifiedRootHash)

	// Excluding the modified working set and remotes: only mainRootHash remains.
	roots, err = ddb.ResolveUniqueBranchRootValues(ctx, &modWSRef, false)
	require.NoError(t, err)
	require.Len(t, roots, 1)
	hashes = collectHashes(roots)
	assert.Contains(t, hashes, mainRootHash)

	// Excluding mainWSRef still sees mainRootHash via the shared branches.
	roots, err = ddb.ResolveUniqueBranchRootValues(ctx, &mainWSRef, false)
	require.NoError(t, err)
	require.Len(t, roots, 2)
}
