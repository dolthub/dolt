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

	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
)

// HeadUpdate is an update to a single head to commit as part of an atomic batch.
type HeadUpdate interface {
	// BuildDatasetUpdate returns the datas.DatasetUpdate update corresponding to this head update
	BuildDatasetUpdate(ctx context.Context, ddb *DoltDB) (datas.DatasetUpdate, error)
}

// WorkingSetUpdate replaces a working set, provided its current hash equals PrevHash.
type WorkingSetUpdate struct {
	WorkingSet *WorkingSet
	PrevHash   hash.Hash
	Meta       *datas.WorkingSetMeta
}

var _ HeadUpdate = WorkingSetUpdate{}

func (u WorkingSetUpdate) BuildDatasetUpdate(ctx context.Context, ddb *DoltDB) (datas.DatasetUpdate, error) {
	spec, err := u.WorkingSet.writeValues(ctx, ddb, u.Meta, false)
	if err != nil {
		return nil, err
	}
	update := datas.WorkingSetUpdate{
		WorkingSetDS: u.WorkingSet.Ref().String(),
		WorkingSet:   *spec,
		PrevWsHash:   u.PrevHash,
	}
	// A branch's working set can only be written while the branch exists, so that writing it can't resurrect the working
	// set of a branch that was deleted.
	if headRef, err := u.WorkingSet.Ref().ToHeadRef(); err == nil && headRef.GetType() == ref.BranchRefType {
		update.HeadDS = headRef.String()
	}
	return update, nil
}

// BranchHeadUpdate creates a commit and updates its branch head.
type BranchHeadUpdate struct {
	HeadRef       ref.DoltRef
	Root          RootValue
	CommitOptions datas.CommitOptions
	// ExpectedHead is the head used to prepare the commit. When nonzero, it must match
	// the dataset snapshot used to build the commit, which must remain current until publication.
	ExpectedHead hash.Hash
	// WorkingSetRef optionally locks an associated working set at PrevWsHash.
	// A zero reference omits this additional lock; the branch head is always checked.
	WorkingSetRef ref.WorkingSetRef
	PrevWsHash    hash.Hash
}

var _ HeadUpdate = BranchHeadUpdate{}

func (u BranchHeadUpdate) BuildDatasetUpdate(ctx context.Context, ddb *DoltDB) (datas.DatasetUpdate, error) {
	ds, err := ddb.db.GetDataset(ctx, u.HeadRef.String())
	if err != nil {
		return nil, err
	}
	var wsID string
	if u.WorkingSetRef.GetPath() != "" {
		wsID = u.WorkingSetRef.String()
	}
	return datas.CommitUpdate{
		CommitDS:     ds,
		ExpectedHead: u.ExpectedHead,
		CommitOpts:   u.CommitOptions,
		WorkingSetDS: wsID,
		PrevWsHash:   u.PrevWsHash,
		RootVal:      u.Root.NomsValue(),
	}, nil
}

// HeadDeletion deletes a branch head or a working set.
type HeadDeletion struct {
	// Ref is the ref to delete, a ref.DoltRef or a ref.WorkingSetRef.
	Ref interface{ String() string }
	// ExpectedHead, when nonzero, must be the head's current hash. When zero, the head is deleted whatever it is, and a
	// head which doesn't exist is not an error.
	ExpectedHead hash.Hash
	// Preconditions see the heads as they are before any update of the batch.
	Preconditions []datas.Precondition
}

var _ HeadUpdate = HeadDeletion{}

func (d HeadDeletion) BuildDatasetUpdate(context.Context, *DoltDB) (datas.DatasetUpdate, error) {
	return datas.DeleteUpdate{DS: d.Ref.String(), ExpectedHead: d.ExpectedHead, Preconditions: d.Preconditions}, nil
}
