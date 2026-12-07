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
	"errors"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
)

// branchControlSession is a session of a user with a branch control controller.
type branchControlSession struct {
	*sql.BaseSession
	controller *branch_control.Controller
	user       string
}

var _ branch_control.Context = branchControlSession{}

func (s branchControlSession) GetBranch() (string, error)                  { return "main", nil }
func (s branchControlSession) GetUser() string                             { return s.user }
func (s branchControlSession) GetHost() string                             { return "localhost" }
func (s branchControlSession) GetPrivilegeSet() (sql.PrivilegeSet, uint64) { return nil, 0 }
func (s branchControlSession) GetController() *branch_control.Controller   { return s.controller }
func (s branchControlSession) GetFileSystem() filesys.Filesys              { return nil }

// sqlRepoStateReader adapts an environment's repo state reader to *sql.Context.
type sqlRepoStateReader struct {
	env.RepoStateReader[context.Context]
}

func (r sqlRepoStateReader) CWBHeadRef(ctx *sql.Context) (ref.DoltRef, error) {
	return r.RepoStateReader.CWBHeadRef(ctx)
}

func (r sqlRepoStateReader) CWBHeadSpec(ctx *sql.Context) (*doltdb.CommitSpec, error) {
	return r.RepoStateReader.CWBHeadSpec(ctx)
}

type branchOpsTest struct {
	ops        *BranchOps
	controller *branch_control.Controller
	dbData     env.DbData[*sql.Context]
	head       *doltdb.Commit
}

func newBranchOpsTest(t *testing.T) *branchOpsTest {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() { dEnv.Close() })
	dbData := env.DbData[*sql.Context]{
		Ddb: dEnv.DoltDB(ctx),
		Rsw: dEnv.RepoStateWriter(),
		Rsr: sqlRepoStateReader{dEnv.RepoStateReader()},
	}
	head, err := dbData.Ddb.ResolveCommitRef(ctx, ref.NewBranchRef(env.DefaultInitBranch))
	require.NoError(t, err)
	return &branchOpsTest{
		ops:        NewBranchOps(),
		controller: branch_control.CreateDefaultController(ctx),
		dbData:     dbData,
		head:       head,
	}
}

// ctx returns a context for |user| with "mydb" as the current database.
func (b *branchOpsTest) ctx(user string) *sql.Context {
	sess := branchControlSession{BaseSession: sql.NewBaseSession(), controller: b.controller, user: user}
	sess.SetCurrentDatabase("mydb")
	return sql.NewContext(context.Background(), sql.WithSession(sess))
}

func (b *branchOpsTest) create(ctx *sql.Context, branch string, opts CreateBranchOptions) error {
	return b.ops.CreateBranch(ctx, "mydb", b.dbData.Ddb, branch, b.head, opts, nil)
}

func (b *branchOpsTest) delete(ctx *sql.Context, branch string) error {
	return b.ops.DeleteBranch(ctx, "mydb", b.dbData, branch, actions.DeleteOptions{Force: true}, nil)
}

func (b *branchOpsTest) insert(database, branch, user string, perms branch_control.Permissions) {
	b.controller.Access.RWMutex.Lock()
	defer b.controller.Access.RWMutex.Unlock()
	b.controller.Access.Insert(database, branch, user, "localhost", perms)
}

// users returns the users of the access entries scoped to exactly |database| and |branch|.
func (b *branchOpsTest) users(database, branch string) []string {
	b.controller.Access.RWMutex.RLock()
	defer b.controller.Access.RWMutex.RUnlock()
	var users []string
	for iter := b.controller.Access.Iter(); ; {
		row, ok := iter.Next()
		if !ok {
			return users
		}
		if row.Database == database && row.Branch == branch {
			users = append(users, row.User)
		}
	}
}

func TestBranchOps(t *testing.T) {
	admin := CreateBranchOptions{GrantAdmin: true}

	t.Run("creating a branch removes the admin entries left for its name", func(t *testing.T) {
		b := newBranchOpsTest(t)
		b.insert("mydb", "feat", "alice", branch_control.Permissions_Admin)
		b.insert("mydb", "feat", "carol", branch_control.Permissions_Write)
		b.insert("%", "feat", "dave", branch_control.Permissions_Admin)
		require.NoError(t, b.create(b.ctx("bob"), "FEAT", admin))
		assert.ElementsMatch(t, []string{"bob", "carol"}, b.users("mydb", "feat"))
		assert.Equal(t, []string{"dave"}, b.users("%", "feat"))
	})

	t.Run("creating an existing branch fails and keeps its entries", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		err := b.create(b.ctx("bob"), "feat", admin)
		var existing *doltdb.ExistingRefError
		require.ErrorAs(t, err, &existing)
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("overwriting an existing branch keeps its entries and grants nothing", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		require.NoError(t, b.create(b.ctx("bob"), "feat", CreateBranchOptions{Force: true, GrantAdmin: true}))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("forcing the creation of a new branch grants admin", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("bob"), "feat", CreateBranchOptions{Force: true, GrantAdmin: true}))
		assert.Equal(t, []string{"bob"}, b.users("mydb", "feat"))
	})

	t.Run("deleting a branch removes its admin entries", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		b.insert("mydb", "feat", "carol", branch_control.Permissions_Write)
		require.NoError(t, b.delete(b.ctx("alice"), "feat"))
		assert.Equal(t, []string{"carol"}, b.users("mydb", "feat"))
	})

	t.Run("deleting a case variant keeps the entries of the remaining branch", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		require.NoError(t, b.create(b.ctx("bob"), "FEAT", CreateBranchOptions{AllowCaseConflict: true}))
		require.NoError(t, b.ops.DeleteReplicatedBranch(b.ctx("bob"), "mydb", b.dbData.Ddb, "FEAT"))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("renaming a branch moves its admin entries to the new name", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		b.insert("mydb", "feat", "dave", branch_control.Permissions_Write)
		b.insert("mydb", "feat2", "carol", branch_control.Permissions_Admin)
		require.NoError(t, b.ops.RenameBranch(b.ctx("bob"), "mydb", b.dbData, "feat", "feat2", false, nil))
		assert.Equal(t, []string{"dave"}, b.users("mydb", "feat"))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat2"))
	})

	t.Run("force renaming over an existing branch adds the admin entries to those of the new name", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		require.NoError(t, b.create(b.ctx("carol"), "feat2", admin))
		b.insert("mydb", "feat2", "alice", branch_control.Permissions_Write)
		require.NoError(t, b.ops.RenameBranch(b.ctx("bob"), "mydb", b.dbData, "feat", "feat2", true, nil))
		assert.Empty(t, b.users("mydb", "feat"))
		assert.ElementsMatch(t, []string{"alice", "carol"}, b.users("mydb", "feat2"))
		b.controller.Access.RWMutex.RLock()
		_, perms := b.controller.Access.MatchNames("mydb", "feat2", "alice", "localhost")
		b.controller.Access.RWMutex.RUnlock()
		assert.Equal(t, branch_control.Permissions_Admin, perms&branch_control.Permissions_Admin)
	})

	t.Run("renaming a branch to a case variant keeps its admin entries", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		require.NoError(t, b.ops.RenameBranch(b.ctx("bob"), "mydb", b.dbData, "feat", "FEAT", false, nil))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("copying a branch removes the admin entries left for its name", func(t *testing.T) {
		b := newBranchOpsTest(t)
		b.insert("mydb", "feat", "alice", branch_control.Permissions_Admin)
		require.NoError(t, b.ops.CopyBranch(b.ctx("bob"), "mydb", b.dbData.Ddb, env.DefaultInitBranch, "feat", false, true, nil))
		assert.Equal(t, []string{"bob"}, b.users("mydb", "feat"))
	})

	t.Run("force copying onto a new branch grants admin", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.ops.CopyBranch(b.ctx("bob"), "mydb", b.dbData.Ddb, env.DefaultInitBranch, "feat", true, true, nil))
		assert.Equal(t, []string{"bob"}, b.users("mydb", "feat"))
	})

	t.Run("force copying onto an existing branch keeps its entries and grants nothing", func(t *testing.T) {
		b := newBranchOpsTest(t)
		require.NoError(t, b.create(b.ctx("alice"), "feat", admin))
		require.NoError(t, b.ops.CopyBranch(b.ctx("bob"), "mydb", b.dbData.Ddb, env.DefaultInitBranch, "feat", true, true, nil))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("a replicated branch removes the admin entries left for its name", func(t *testing.T) {
		b := newBranchOpsTest(t)
		b.insert("mydb", "feat", "alice", branch_control.Permissions_Admin)
		require.NoError(t, b.create(b.ctx("bob"), "feat", CreateBranchOptions{Force: true, AllowCaseConflict: true}))
		assert.Empty(t, b.users("mydb", "feat"))
	})

	t.Run("revision database names use the base database", func(t *testing.T) {
		b := newBranchOpsTest(t)
		ctx := b.ctx("alice")
		require.NoError(t, b.ops.CreateBranch(ctx, "mydb/main", b.dbData.Ddb, "feat", b.head, admin, nil))
		assert.Equal(t, []string{"alice"}, b.users("mydb", "feat"))
	})

	t.Run("concurrent creations and deletions succeed and leave only the entry of the existing branch", func(t *testing.T) {
		b := newBranchOpsTest(t)
		var eg errgroup.Group
		for _, user := range []string{"alice", "bob", "carol"} {
			ctx := b.ctx(user)
			eg.Go(func() error {
				for range 50 {
					err := b.create(ctx, "feat", admin)
					var existing *doltdb.ExistingRefError
					if err != nil && !errors.As(err, &existing) {
						return err
					}
					err = b.delete(ctx, "feat")
					if err != nil && !errors.Is(err, doltdb.ErrBranchNotFound) {
						return err
					}
				}
				return nil
			})
		}
		require.NoError(t, eg.Wait())
		_, exists, err := b.dbData.Ddb.HasBranch(context.Background(), "feat")
		require.NoError(t, err)
		if exists {
			assert.Len(t, b.users("mydb", "feat"), 1)
		} else {
			assert.Empty(t, b.users("mydb", "feat"))
		}
	})
}

// TestBranchOpsLocks checks that each operation waits for the names it changes, ignoring case, so that it cannot
// interleave with another operation on the same name.
func TestBranchOpsLocks(t *testing.T) {
	type op struct {
		name   string
		locked []string
		run    func(b *branchOpsTest, ctx *sql.Context) error
	}
	ops := []op{
		{"CreateBranch", []string{"FEAT"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.create(ctx, "feat", CreateBranchOptions{GrantAdmin: true})
		}},
		{"CopyBranch", []string{"FEAT"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.ops.CopyBranch(ctx, "mydb", b.dbData.Ddb, "src", "feat", false, true, nil)
		}},
		{"RenameBranch from", []string{"SRC"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.ops.RenameBranch(ctx, "mydb", b.dbData, "src", "feat", false, nil)
		}},
		{"RenameBranch to", []string{"FEAT"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.ops.RenameBranch(ctx, "mydb", b.dbData, "src", "feat", false, nil)
		}},
		{"DeleteBranch", []string{"SRC"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.delete(ctx, "src")
		}},
		{"DeleteReplicatedBranch", []string{"SRC"}, func(b *branchOpsTest, ctx *sql.Context) error {
			return b.ops.DeleteReplicatedBranch(ctx, "mydb", b.dbData.Ddb, "src")
		}},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			b := newBranchOpsTest(t)
			ctx := b.ctx("alice")
			require.NoError(t, b.create(ctx, "src", CreateBranchOptions{}))

			unlock, err := b.ops.lock(ctx, "MyDB", op.locked...)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				done <- op.run(b, ctx)
			}()
			select {
			case err := <-done:
				unlock()
				t.Fatalf("%s did not wait for the lock: %v", op.name, err)
			case <-time.After(50 * time.Millisecond):
			}
			unlock()
			require.NoError(t, <-done)
		})
	}
}
