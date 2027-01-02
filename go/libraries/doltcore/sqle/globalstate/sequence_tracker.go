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

package globalstate

import (
	"context"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/globalstate/sequences"
)

// SequenceTrackerBase is the non-generic base interface for SequenceTracker
// It is useful for establishing an upper bound on type parameters in some circumstances.
type SequenceTrackerBase interface {
	// AcquireLock acquires the lock on the global state for a specific relation, and returns a callback function to release the lock.
	// Depending on the value of the `innodb_autoinc_lock_mode` system variable, the engine may need to acquire and hold
	// the lock for the duration of an insert statement.
	AcquireLock(ctx *sql.Context, tableName doltdb.TableName) (func(), error)
	// DropRelation removes a relation from the tracker.
	DropRelation(ctx *sql.Context, tableName doltdb.TableName, wses ...*doltdb.WorkingSet) error
	// MergeRoots raises the tracked state of every relation in |roots| to the value that
	// root records. It is not initialization: it runs synchronously and reports failure
	// only to its caller.
	MergeRoots(ctx context.Context, roots ...doltdb.Rootish) error
	// MergeRootDiff raises the tracked state of every relation added or modified between
	// |from| and |to| to the value that |to| records.
	MergeRootDiff(ctx context.Context, from, to doltdb.RootValue) error
	// Close releases any resources that might be held by the tracker.
	Close()
}

// SequenceTracker knows how to get and set the current sequence state for a relation (a table or a root object).
// It's defined as an interface here because implementations need to reach into session state, requiring a dependency on this package.
type SequenceTracker[
	RelationType sequences.SequencedRelation[RelationType, ValueType, StateType],
	StateType sequences.SequenceState[StateType, ValueType],
	ValueType comparable,
] interface {
	SequenceTrackerBase
	// Current returns the current sequence state for the given relation.
	Current(ctx context.Context, tableName doltdb.TableName) (StateType, error)
	// Next returns the next SQL value produced by the given relation, and advances that relation's state.
	Next(ctx *sql.Context, tableName doltdb.TableName, insertVal interface{}) (ValueType, error)
	// AddNewRelation adds a new table to the tracker, initializing the sequence state to the provided |initialState|.
	AddNewRelation(ctx context.Context, tableName doltdb.TableName, initialState StateType) error
	// Set sets the sequence state for the given relation. This operation may silently do nothing if this value is
	// below the current value for this relation. The relation in the provided working set is assumed to already have the value
	// given, so the new global maximum is computed without regard for its value in that working set.
	Set(ctx *sql.Context, tableName doltdb.TableName, table RelationType, ws ref.WorkingSetRef, newSequenceState StateType) (RelationType, error)
}
