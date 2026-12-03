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

package diff

import (
	"bytes"
	"context"
	"io"
	"iter"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
)

type byteOrder struct{}

var _ tree.Ordering[[]byte] = byteOrder{}

func (byteOrder) Compare(_ context.Context, left, right []byte) (int, error) {
	return bytes.Compare(left, right), nil
}

// AddressMapDiff represents a single changed entry between two prolly.AddressMaps.
type AddressMapDiff struct {
	Key  string
	From hash.Hash
	To   hash.Hash
	Type tree.DiffType
}

// DiffAddressMaps returns a sequence of every key whose address differs between |from| and |to|,
// skipping identical subtrees in O(Δ log N).
func DiffAddressMaps(ctx context.Context, from, to prolly.AddressMap) iter.Seq2[AddressMapDiff, error] {
	return func(yield func(AddressMapDiff, error) bool) {
		if from.HashOf() == to.HashOf() {
			return
		}

		differ, err := tree.DifferFromRoots[[]byte](ctx, from.NodeStore(), to.NodeStore(), from.Node(), to.Node(), byteOrder{}, false)
		if err != nil {
			yield(AddressMapDiff{}, err)
			return
		}

		for {
			d, err := differ.Next(ctx)
			if err == io.EOF {
				return
			}

			if err != nil {
				yield(AddressMapDiff{}, err)
				return
			}

			var fromHash, toHash hash.Hash
			if len(d.From) > 0 {
				fromHash = hash.New(d.From)
			}

			if len(d.To) > 0 {
				toHash = hash.New(d.To)
			}

			if !yield(AddressMapDiff{
				Key:  string(d.Key),
				From: fromHash,
				To:   toHash,
				Type: d.Type,
			}, nil) {
				return
			}
		}
	}
}

// TableAddrDiff represents a single table whose address changed between two doltdb.RootValues.
type TableAddrDiff struct {
	Name doltdb.TableName
	From hash.Hash
	To   hash.Hash
	Type tree.DiffType
}

// DiffTableAddresses returns a sequence of every regular table whose address differs between |from| and |to|,
// using a Prolly AddressMap diff in O(Δ log T). Either |from| or |to| may be nil.
func DiffTableAddresses(ctx context.Context, from, to doltdb.RootValue) iter.Seq2[TableAddrDiff, error] {
	return func(yield func(TableAddrDiff, error) bool) {
		if from == nil && to == nil {
			return
		}

		if from == nil {
			toAM, err := to.TableAddressMap(ctx)
			if err != nil {
				yield(TableAddrDiff{}, err)
				return
			}

			err = toAM.IterKeyRange(ctx, "", "", func(key string, addr hash.Hash) (bool, error) {
				name, ok := doltdb.DecodeTableNameFromSerialization(key)
				if !ok {
					return false, nil
				}

				if !yield(TableAddrDiff{
					Name: name,
					To:   addr,
					Type: tree.AddedDiff,
				}, nil) {
					return true, nil
				}

				return false, nil
			})
			if err != nil {
				yield(TableAddrDiff{}, err)
			}

			return
		}

		if to == nil {
			fromAM, err := from.TableAddressMap(ctx)
			if err != nil {
				yield(TableAddrDiff{}, err)
				return
			}

			err = fromAM.IterKeyRange(ctx, "", "", func(key string, addr hash.Hash) (bool, error) {
				name, ok := doltdb.DecodeTableNameFromSerialization(key)
				if !ok {
					return false, nil
				}

				if !yield(TableAddrDiff{
					Name: name,
					From: addr,
					Type: tree.RemovedDiff,
				}, nil) {
					return true, nil
				}

				return false, nil
			})
			if err != nil {
				yield(TableAddrDiff{}, err)
			}

			return
		}

		fromAM, err := from.TableAddressMap(ctx)
		if err != nil {
			yield(TableAddrDiff{}, err)
			return
		}

		toAM, err := to.TableAddressMap(ctx)
		if err != nil {
			yield(TableAddrDiff{}, err)
			return
		}

		for d, err := range DiffAddressMaps(ctx, fromAM, toAM) {
			if err != nil {
				yield(TableAddrDiff{}, err)
				return
			}

			name, ok := doltdb.DecodeTableNameFromSerialization(d.Key)
			if !ok {
				continue
			}

			if !yield(TableAddrDiff{
				Name: name,
				From: d.From,
				To:   d.To,
				Type: d.Type,
			}, nil) {
				return
			}
		}
	}
}

// TablesWithIntroducedConflictsAndViolations inspects only tables added or modified between |from| and |to|
// (in O(Δ log T) via AddressMap diff) and returns tables that introduced new data conflicts or constraint
// violations relative to |from|. Pre-existing conflicts or constraint violations on unchanged tables, or
// unchanged/reduced artifacts on modified tables, are not reported.
func TablesWithIntroducedConflictsAndViolations(ctx context.Context, from, to doltdb.RootValue) (conflictTables, cvTables []doltdb.TableName, err error) {
	if to == nil {
		return nil, nil, nil
	}

	for d, err := range DiffTableAddresses(ctx, from, to) {
		if err != nil {
			return nil, nil, err
		}

		if d.Type == tree.RemovedDiff {
			continue
		}

		toTbl, ok, err := doltdb.GetTable(ctx, to, d.To)
		if err != nil {
			return nil, nil, err
		}

		if !ok {
			continue
		}

		toArt, err := toTbl.GetArtifacts(ctx)
		if err != nil {
			return nil, nil, err
		}

		hasConflicts, err := toArt.HasConflicts(ctx)
		if err != nil {
			return nil, nil, err
		}

		cvCount, err := toArt.ConstraintViolationCount(ctx)
		if err != nil {
			return nil, nil, err
		}

		if !hasConflicts && cvCount == 0 {
			continue
		}

		if d.Type == tree.AddedDiff || from == nil || d.From.IsEmpty() {
			if hasConflicts {
				conflictTables = append(conflictTables, d.Name)
			}

			if cvCount > 0 {
				cvTables = append(cvTables, d.Name)
			}

			continue
		}

		fromTbl, ok, err := doltdb.GetTable(ctx, from, d.From)
		if err != nil {
			return nil, nil, err
		}

		if !ok {
			if hasConflicts {
				conflictTables = append(conflictTables, d.Name)
			}

			if cvCount > 0 {
				cvTables = append(cvTables, d.Name)
			}

			continue
		}

		fromArt, err := fromTbl.GetArtifacts(ctx)
		if err != nil {
			return nil, nil, err
		}

		fromArtHash, err := fromArt.HashOf()
		if err != nil {
			return nil, nil, err
		}

		toArtHash, err := toArt.HashOf()
		if err != nil {
			return nil, nil, err
		}

		if fromArtHash == toArtHash {
			continue
		}

		fromMap := durable.ProllyMapFromArtifactIndex(fromArt)
		toMap := durable.ProllyMapFromArtifactIndex(toArt)
		newConflicts, newCVs, err := toMap.HasIntroducedArtifacts(ctx, fromMap)
		if err != nil {
			return nil, nil, err
		}

		if newConflicts {
			conflictTables = append(conflictTables, d.Name)
		}

		if newCVs {
			cvTables = append(cvTables, d.Name)
		}
	}

	return conflictTables, cvTables, nil
}
