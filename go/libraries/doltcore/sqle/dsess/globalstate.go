// Copyright 2023 Dolthub, Inc.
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

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/globalstate"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/globalstate/sequences"
)

// TrackerKey is a type used as a key into the GlobalStateImpl's map of SequenceTrackers
type TrackerKey[TrackerType globalstate.SequenceTrackerBase] struct{}

func NewSequenceTracker[
	RelationType sequences.SequencedRelation[RelationType, ValueType, StateType],
	StateType sequences.SequenceState[StateType, ValueType],
	ValueType comparable,
](ctx context.Context, dbName string, db *doltdb.DoltDB, relationSource doltdb.RelationSource[RelationType]) (*SequenceTracker[RelationType, StateType, ValueType], error) {
	ait := newSequenceTracker[RelationType, StateType, ValueType](ctx, dbName, relationSource)
	ait.startAsyncInit(ctx, func(initCtx context.Context) {
		ait.initFromDB(initCtx, ait.init, db)
	})

	return ait, nil
}

func NewGlobalStateStoreForDb(ctx context.Context, dbName string, db *doltdb.DoltDB) (GlobalStateImpl, error) {
	autoIncrementTracker, err := NewSequenceTracker(ctx, dbName, db, doltdb.TableSource{})
	if err != nil {
		return GlobalStateImpl{}, err
	}
	return GlobalStateImpl{
		sequenceTrackers: map[interface{}]globalstate.SequenceTrackerBase{autoIncrementTrackerKey: autoIncrementTracker},
	}, nil
}

type GlobalStateImpl struct {
	sequenceTrackers map[interface{}]globalstate.SequenceTrackerBase
}

var _ globalstate.GlobalState = GlobalStateImpl{}

func (g GlobalStateImpl) GetSequenceTracker(ctx context.Context, key interface{}) (globalstate.SequenceTrackerBase, error) {
	return g.sequenceTrackers[key], nil
}

func (g GlobalStateImpl) AddSequenceTracker(ctx context.Context, key interface{}, tracker globalstate.SequenceTrackerBase) error {
	g.sequenceTrackers[key] = tracker
	return nil
}

func (g GlobalStateImpl) Close() {
	for _, tracker := range g.sequenceTrackers {
		tracker.Close()
	}
}

func (g GlobalStateImpl) MergeRoots(ctx context.Context, roots ...doltdb.Rootish) error {
	for _, tracker := range g.sequenceTrackers {
		err := tracker.MergeRoots(ctx, roots...)
		if err != nil {
			return err
		}
	}
	return nil
}

func (g GlobalStateImpl) MergeRootDiff(ctx context.Context, from, to doltdb.RootValue) error {
	for _, tracker := range g.sequenceTrackers {
		err := tracker.MergeRootDiff(ctx, from, to)
		if err != nil {
			return err
		}
	}

	return nil
}

// GetSequenceTracker returns a SequenceTracker held by the globalstate.GlobalState, keyed by the provided key.
// This function performs the necessary cast so that the caller doesn't have to cast the result.
func GetSequenceTracker[T globalstate.SequenceTrackerBase](ctx context.Context, gs globalstate.GlobalState, key TrackerKey[T]) (result T, err error) {
	aiti, err := gs.GetSequenceTracker(ctx, key)
	if err != nil {
		return result, err
	}
	return aiti.(T), nil
}
