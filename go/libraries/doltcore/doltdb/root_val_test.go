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

package doltdb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

func TestForeignKeyLegacyTableNames(t *testing.T) {
	ctx := context.Background()
	fk := ForeignKey{
		Name:                   "child_parent_fk",
		TableIndex:             "parent_id",
		TableColumns:           []uint64{1},
		ReferencedTableIndex:   "id",
		ReferencedTableColumns: []uint64{2},
	}
	// Legacy foreign keys stored table names as Noms strings. Reading those
	// strings must populate the receiver before writing the new flatbuffer format.
	require.NoError(t, fk.TableName.UnmarshalNoms(ctx, types.Format_DOLT, types.String("child")))
	require.NoError(t, fk.ReferencedTableName.UnmarshalNoms(ctx, types.Format_DOLT, types.String("parent")))
	require.Equal(t, TableName{Name: "child"}, fk.TableName)
	require.Equal(t, TableName{Name: "parent"}, fk.ReferencedTableName)

	legacy, err := fk.TableName.MarshalNoms(nil)
	require.NoError(t, err)
	require.Equal(t, types.String("child"), legacy)

	collection, err := NewForeignKeyCollection(fk)
	require.NoError(t, err)
	decoded, err := deserializeFlatbufferForeignKeys(serializeFlatbufferForeignKeys(collection))
	require.NoError(t, err)
	require.Equal(t, []ForeignKey{fk}, decoded.AllKeys())
}

func TestTableNameUnmarshalNomsRejectsNonString(t *testing.T) {
	name := TableName{Name: "original"}
	err := name.UnmarshalNoms(context.Background(), types.Format_DOLT, types.Uint(1))
	require.ErrorContains(t, err, "expected only a string")
	require.Equal(t, TableName{Name: "original"}, name)
}

// TestFoldString verifies that foldString maps two strings to the same value exactly when strings.EqualFold treats them
// as equal: every rune that a rune folds to has the same representative, and that representative is one of them.
func TestFoldString(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		folded := foldString(string(r))
		require.True(t, strings.EqualFold(string(r), folded), "rune %U folds to %q", r, folded)
		for c := unicode.SimpleFold(r); c != r; c = unicode.SimpleFold(c) {
			require.Equal(t, folded, foldString(string(c)), "runes %U and %U", r, c)
		}
	}

	require.Equal(t, "child_1", foldString("child_1"))
	require.Equal(t, "child_1", foldString("CHILD_1"))
	require.Equal(t, foldString("σ"), foldString("ς"))
	require.NotEqual(t, foldString("İ"), foldString("i"))
}

func TestFbTableMapIter(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	empty, err := prolly.NewEmptyAddressMap(ns)
	require.NoError(t, err)

	editor := empty.Editor()
	entries := []TableName{
		{Name: "bare1"},
		{Name: "bare2"},
		{Schema: "r", Name: "t0"},
		{Schema: "r1", Name: "events"},
		{Schema: "r1", Name: "state"},
		{Schema: "r10", Name: "events"},
		{Schema: "r10", Name: "state"},
		{Schema: "r100", Name: "events"},
	}
	for _, tn := range entries {
		require.NoError(t, editor.Add(ctx, encodeTableNameForSerialization(tn), addr))
	}

	am, err := editor.Flush(ctx)
	require.NoError(t, err)

	collect := func(schemaName string) []string {
		tm := fbTableMap{AddressMap: am, schemaName: schemaName}
		var names []string
		err := tm.Iter(ctx, func(name string, h hash.Hash) (bool, error) {
			require.Equal(t, addr, h)
			names = append(names, name)
			return false, nil
		})
		require.NoError(t, err)
		return names
	}

	assert.Equal(t, []string{"bare1", "bare2"}, collect(""))
	assert.Equal(t, []string{"t0"}, collect("r"))
	assert.Equal(t, []string{"events", "state"}, collect("r1"))
	assert.Equal(t, []string{"events", "state"}, collect("r10"))
	assert.Equal(t, []string{"events"}, collect("r100"))
	assert.Empty(t, collect("r2"))

	// Early stop terminates iteration immediately.
	tm := fbTableMap{AddressMap: am, schemaName: "r1"}
	var stopped []string
	err = tm.Iter(ctx, func(name string, _ hash.Hash) (bool, error) {
		stopped = append(stopped, name)
		return true, nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"events"}, stopped)

	// Errors propagate from callback.
	sentinel := errors.New("stop err")
	err = tm.Iter(ctx, func(_ string, _ hash.Hash) (bool, error) {
		return false, sentinel
	})
	assert.ErrorIs(t, err, sentinel)

	// Prefix-overlapping schema names must not match in decodeTableNameForAddressMap.
	_, ok := decodeTableNameForAddressMap([]byte("\x00r10\x00events"), "r1")
	assert.False(t, ok)

	_, ok = decodeTableNameForAddressMap(nil, "")
	assert.False(t, ok)

	name, ok := decodeTableNameForAddressMap([]byte("\x00r1\x00events"), "r1")
	assert.True(t, ok)
	assert.Equal(t, "events", name)
}

type trackingTableMap struct {
	entries []string
	visited int
	iterErr error
}

func (m *trackingTableMap) Get(_ context.Context, name string) (hash.Hash, error) {
	return hash.Hash{}, nil
}

func (m *trackingTableMap) Iter(_ context.Context, cb func(name string, addr hash.Hash) (bool, error)) error {
	if m.iterErr != nil {
		return m.iterErr
	}

	for _, name := range m.entries {
		m.visited++
		stop, err := cb(name, hash.Hash{})
		if err != nil {
			return err
		}

		if stop {
			return nil
		}
	}

	return nil
}

type stubTableMapStorage struct {
	rootValueStorage
	tm tableMap
}

func (s stubTableMapStorage) GetTablesMap(_ context.Context, _ types.ValueReadWriter, _ tree.NodeStore, _ string) (tableMap, error) {
	return s.tm, nil
}

func TestResolveTableNameEarlyStopAndErrorPropagation(t *testing.T) {
	ctx := context.Background()

	t.Run("StopsEarlyOnCaseInsensitiveMatch", func(t *testing.T) {
		tm := &trackingTableMap{
			entries: []string{"Alpha", "Beta", "Gamma", "Delta"},
		}
		rv := &rootValue{
			st: stubTableMapStorage{tm: tm},
		}

		resolved, found, err := rv.ResolveTableName(ctx, TableName{Name: "beta"})
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, "Beta", resolved)
		require.Equal(t, 2, tm.visited, "ResolveTableName must stop iterating immediately once a match is found")
	})

	t.Run("PropagatesIterationError", func(t *testing.T) {
		sentinel := errors.New("table map read error")
		tm := &trackingTableMap{
			iterErr: sentinel,
		}
		rv := &rootValue{
			st: stubTableMapStorage{tm: tm},
		}

		_, found, err := rv.ResolveTableName(ctx, TableName{Name: "beta"})
		require.ErrorIs(t, err, sentinel)
		require.False(t, found)
	})
}
