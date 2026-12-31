// Copyright 2021 Dolthub, Inc.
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

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/concurrentmap"
)

// SessionStateAdapter adapts a base database's RepoStateReadWriter for SQL sessions.
// Session-scoped methods (HEAD ref, roots, temp table dir) read from the session, while
// database-scoped repo_state.json reads and writes delegate directly to the base database's
// authoritative RepoState reader and writer.
type SessionStateAdapter struct {
	session *DoltSession
	rsr     env.RepoStateReader[*sql.Context]
	rsw     env.RepoStateWriter
	dbName  string
}

func (s SessionStateAdapter) SetCWBHeadRef(ctx context.Context, newRef ref.MarshalableRef) error {
	return fmt.Errorf("Cannot set cwb head ref with a SessionStateAdapter")
}

var _ env.RepoStateReader[*sql.Context] = SessionStateAdapter{}
var _ env.RepoStateWriter = SessionStateAdapter{}
var _ env.RootsProvider[*sql.Context] = SessionStateAdapter{}

func NewSessionStateAdapter(session *DoltSession, dbName string, rsr env.RepoStateReader[*sql.Context], rsw env.RepoStateWriter) SessionStateAdapter {
	return SessionStateAdapter{session: session, dbName: dbName, rsr: rsr, rsw: rsw}
}

func (s SessionStateAdapter) GetRoots(ctx *sql.Context) (doltdb.Roots, error) {
	state, _, err := s.session.lookupDbState(ctx, s.dbName)
	if err != nil {
		return doltdb.Roots{}, err
	}

	return state.roots(ctx)
}

func (s SessionStateAdapter) CWBHeadRef(ctx *sql.Context) (ref.DoltRef, error) {
	workingSet, err := s.session.WorkingSet(ctx, s.dbName)
	if err != nil {
		return nil, err
	}

	headRef, err := workingSet.Ref().ToHeadRef()
	if err != nil {
		return nil, err
	}
	return headRef, nil
}

func (s SessionStateAdapter) CWBHeadSpec(ctx *sql.Context) (*doltdb.CommitSpec, error) {
	// TODO: get rid of this
	ref, err := s.CWBHeadRef(ctx)
	if err != nil {
		return nil, err
	}
	spec, err := doltdb.NewCommitSpec(ref.GetPath())
	if err != nil {
		panic(err)
	}
	return spec, nil
}

func (s SessionStateAdapter) GetRemotes() (*concurrentmap.Map[string, env.Remote], error) {
	if s.rsr == nil {
		return concurrentmap.New[string, env.Remote](), nil
	}
	return s.rsr.GetRemotes()
}

func (s SessionStateAdapter) GetBackups() (*concurrentmap.Map[string, env.Remote], error) {
	if s.rsr == nil {
		return concurrentmap.New[string, env.Remote](), nil
	}
	return s.rsr.GetBackups()
}

func (s SessionStateAdapter) GetBranches() (*concurrentmap.Map[string, env.BranchConfig], error) {
	if s.rsr == nil {
		return concurrentmap.New[string, env.BranchConfig](), nil
	}
	return s.rsr.GetBranches()
}

func (s SessionStateAdapter) UpdateBranch(name string, new env.BranchConfig) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.UpdateBranch(name, new)
}

func (s SessionStateAdapter) RenameBranch(ctx context.Context, oldName, newName string, force bool) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.RenameBranch(ctx, oldName, newName, force)
}

func (s SessionStateAdapter) DeleteBranch(ctx context.Context, branchName string) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.DeleteBranch(ctx, branchName)
}

func (s SessionStateAdapter) AddRemote(remote env.Remote) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.AddRemote(remote)
}

func (s SessionStateAdapter) AddBackup(backup env.Remote) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.AddBackup(backup)
}

func (s SessionStateAdapter) RemoveRemote(ctx context.Context, name string) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.RemoveRemote(ctx, name)
}

func (s SessionStateAdapter) RemoveBackup(ctx context.Context, name string) error {
	if s.rsw == nil {
		return env.ErrStateUpdate
	}
	return s.rsw.RemoveBackup(ctx, name)
}

func (s SessionStateAdapter) TempTableFilesDir() (string, error) {
	// The directory is session-wide, so don't load a branch state for it.
	s.session.mu.Lock()
	dbState, ok := s.session.dbStates[doltdb.NewDbKey(s.dbName)]
	s.session.mu.Unlock()
	if ok {
		return dbState.tmpFileDir, nil
	}

	ctx := sql.NewContextWithVariables(context.Background(), s.session.EngineVariables(), sql.WithSession(s.session))
	branchState, _, err := s.session.lookupDbState(ctx, s.dbName)
	if err != nil {
		return "", err
	}

	return branchState.dbState.tmpFileDir, nil
}
