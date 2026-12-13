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

package branch_control

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/utils/filesys"
)

type testContext struct {
	context.Context
	controller *Controller
	user       string
	host       string
}

var _ Context = testContext{}

func (c testContext) GetBranch() (string, error) { return "main", nil }
func (c testContext) GetCurrentDatabase() string { return "mydb" }
func (c testContext) GetUser() string            { return c.user }
func (c testContext) GetHost() string {
	if c.host == "" {
		return "localhost"
	}
	return c.host
}
func (c testContext) GetPrivilegeSet() (sql.PrivilegeSet, uint64) { return nil, 0 }
func (c testContext) GetController() *Controller                  { return c.controller }
func (c testContext) GetFileSystem() filesys.Filesys              { return nil }

func branchUsers(controller *Controller, database, branch string) []string {
	controller.Access.RWMutex.RLock()
	defer controller.Access.RWMutex.RUnlock()
	var users []string
	for iter := controller.Access.Iter(); ; {
		row, ok := iter.Next()
		if !ok {
			return users
		}
		if row.Database == database && row.Branch == branch {
			users = append(users, row.User)
		}
	}
}

func TestBranchAdmins(t *testing.T) {
	newTest := func() (*Controller, testContext) {
		controller := CreateDefaultController(context.Background())
		return controller, testContext{Context: context.Background(), controller: controller, user: "alice"}
	}

	t.Run("AddBranchAdmin uses the given database", func(t *testing.T) {
		controller, alice := newTest()
		require.NoError(t, AddBranchAdmin(alice, "otherdb/feat", "feat"))
		assert.Equal(t, []string{"alice"}, branchUsers(controller, "otherdb", "feat"))
		assert.Empty(t, branchUsers(controller, "mydb", "feat"))
	})

	t.Run("RemoveBranchEntries removes every entry for exactly the branch", func(t *testing.T) {
		controller, alice := newTest()
		require.NoError(t, AddBranchAdmin(alice, "mydb", "feat"))
		controller.Access.RWMutex.Lock()
		controller.Access.Insert("mydb", "FEAT", "bob", "%", Permissions_Admin)
		controller.Access.Insert("mydb", "feat", "carol", "localhost", Permissions_Write)
		controller.Access.Insert("mydb", `fe\at`, "dave", "localhost", Permissions_Read)
		controller.Access.RWMutex.Unlock()
		require.NoError(t, RemoveBranchEntries(alice, "MyDB", "Feat"))
		assert.Empty(t, branchUsers(controller, "mydb", "feat"))
		assert.Empty(t, branchUsers(controller, "mydb", `fe\at`))
	})

	t.Run("RemoveBranchEntries removes escaped and unescaped entries for names with wildcard characters", func(t *testing.T) {
		controller, alice := newTest()
		require.NoError(t, AddBranchAdmin(alice, "my_db", "feat_1"))
		controller.Access.RWMutex.Lock()
		controller.Access.Insert("my_db", "feat_1", "bob", "%", Permissions_Admin)
		controller.Access.Insert(`my\_db`, "feat-1", "carol", "%", Permissions_Admin)
		controller.Access.Insert("my_db", "feat_%", "dave", "%", Permissions_Admin)
		controller.Access.Insert(`my\_db`, `feat\_1`, "erin", "%", Permissions_Write)
		controller.Access.Insert("my_db", "feat_1", "frank", "%", Permissions_Write)
		controller.Access.RWMutex.Unlock()
		require.NoError(t, RemoveBranchEntries(alice, "my_db", "feat_1"))
		assert.Empty(t, branchUsers(controller, `my\_db`, `feat\_1`))
		// An admin entry for the names themselves is how AddBranchAdmin added them before it escaped names, but other
		// entries for them are patterns.
		assert.Equal(t, []string{"frank"}, branchUsers(controller, "my_db", "feat_1"))
		assert.Equal(t, []string{"carol"}, branchUsers(controller, `my\_db`, "feat-1"))
		assert.Equal(t, []string{"dave"}, branchUsers(controller, "my_db", "feat_%"))
	})

	t.Run("RemoveBranchEntries keeps other entries", func(t *testing.T) {
		controller, alice := newTest()
		controller.Access.RWMutex.Lock()
		controller.Access.Insert("%", "feat", "carol", "localhost", Permissions_Admin)
		controller.Access.Insert("mydb", "feat%", "dave", "localhost", Permissions_Admin)
		controller.Access.Insert("otherdb", "feat", "erin", "localhost", Permissions_Admin)
		controller.Access.Insert("mydb", "feat2", "frank", "localhost", Permissions_Admin)
		controller.Access.RWMutex.Unlock()
		require.NoError(t, RemoveBranchEntries(alice, "mydb", "feat"))
		assert.Empty(t, branchUsers(controller, "mydb", "feat"))
		assert.Equal(t, []string{"carol"}, branchUsers(controller, "%", "feat"))
		assert.Equal(t, []string{"dave"}, branchUsers(controller, "mydb", "feat%"))
		assert.Equal(t, []string{"erin"}, branchUsers(controller, "otherdb", "feat"))
		assert.Equal(t, []string{"frank"}, branchUsers(controller, "mydb", "feat2"))
	})
	t.Run("RemoveDatabaseEntries removes every entry for exactly the database", func(t *testing.T) {
		controller, alice := newTest()
		require.NoError(t, AddBranchAdmin(alice, "mydb", "feat"))
		require.NoError(t, AddBranchAdmin(alice, "my_db", "feat"))
		controller.Access.RWMutex.Lock()
		controller.Access.Insert("mydb", "%", "bob", "localhost", Permissions_Write)
		controller.Access.Insert(`my\db`, "main", "carol", "localhost", Permissions_Read)
		controller.Access.Insert("my_db", "%", "dave", "localhost", Permissions_Admin)
		controller.Access.Insert("my_db", "main", "erin", "localhost", Permissions_Write)
		controller.Access.Insert("mydb%", "main", "frank", "localhost", Permissions_Admin)
		controller.Access.Insert("otherdb", "feat", "grace", "localhost", Permissions_Admin)
		controller.Access.RWMutex.Unlock()
		assert.True(t, RemoveDatabaseEntries(alice, "MyDB"))
		assert.False(t, RemoveDatabaseEntries(alice, "MyDB"))
		assert.Empty(t, branchUsers(controller, "mydb", "feat"))
		assert.Empty(t, branchUsers(controller, "mydb", "%"))
		assert.Empty(t, branchUsers(controller, `my\db`, "main"))
		assert.Equal(t, []string{"frank"}, branchUsers(controller, "mydb%", "main"))
		assert.Equal(t, []string{"grace"}, branchUsers(controller, "otherdb", "feat"))

		// Escaped entries go, as do admin entries for the name itself as from before names were escaped, but other
		// entries for the name itself are patterns.
		assert.True(t, RemoveDatabaseEntries(alice, "my_db"))
		assert.Empty(t, branchUsers(controller, `my\_db`, "feat"))
		assert.Empty(t, branchUsers(controller, "my_db", "%"))
		assert.Equal(t, []string{"erin"}, branchUsers(controller, "my_db", "main"))
	})
}

func TestIsExactExpression(t *testing.T) {
	for _, expr := range []string{"", "main", `feat\_1`, `50\%\\off`, `fe\at`} {
		assert.True(t, IsExactExpression(expr), expr)
	}
	for _, expr := range []string{"%", "feat_1", `feat\\_1`, `50%`, `feat\_%`} {
		assert.False(t, IsExactExpression(expr), expr)
	}
	assert.Equal(t, "feat_1", UnescapeExpression(`feat\_1`))
	assert.Equal(t, `50%\off`, UnescapeExpression(`50\%\\off`))
	assert.Equal(t, "feat", UnescapeExpression(`fe\at`))
	for _, name := range []string{"main", "feat_1", `50%\off`} {
		assert.Equal(t, name, UnescapeExpression(EscapeExpression(name)))
	}
}

func TestEscapeExpression(t *testing.T) {
	assert.Equal(t, "main", EscapeExpression("main"))
	assert.Equal(t, `feat\_1`, EscapeExpression("feat_1"))
	assert.Equal(t, `50\%\\off`, EscapeExpression(`50%\off`))
}

// TestAddBranchAdminMatchesExactly checks that the entry for the creator of a branch matches only that branch,
// database and user, and not every name that their wildcard characters would match. The host is the host of the
// user's account, which is already an expression.
func TestAddBranchAdminMatchesExactly(t *testing.T) {
	controller := CreateDefaultController(context.Background())
	controller.Access.RWMutex.Lock()
	controller.Access.Delete("%", "%", "%", "%")
	controller.Access.RWMutex.Unlock()
	ctx := testContext{
		Context:    context.Background(),
		controller: controller,
		user:       "al_ice",
		host:       "192.168.%",
	}
	require.NoError(t, AddBranchAdmin(ctx, "my_db", `feat_1%\`))

	isAdmin := func(database, branch, user, host string) bool {
		controller.Access.RWMutex.RLock()
		defer controller.Access.RWMutex.RUnlock()
		_, perms := controller.Access.MatchNames(database, branch, user, host)
		return perms&Permissions_Admin == Permissions_Admin
	}
	assert.True(t, isAdmin("my_db", `feat_1%\`, "al_ice", "192.168.%"))
	assert.True(t, isAdmin("MY_DB", `FEAT_1%\`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my-db", `feat_1%\`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat-1%\`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat_1x\`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat_1%`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat_1%\x`, "al_ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat_1%\`, "al-ice", "192.168.%"))
	assert.False(t, isAdmin("my_db", `feat_1%\`, "al_ice", "%"))

	// A second call finds the existing entry rather than adding another
	require.NoError(t, AddBranchAdmin(ctx, "my_db", `feat_1%\`))
	controller.Access.RWMutex.RLock()
	defer controller.Access.RWMutex.RUnlock()
	var rows []AccessRow
	for iter := controller.Access.Iter(); ; {
		row, ok := iter.Next()
		if !ok {
			break
		}
		rows = append(rows, row)
	}
	require.Len(t, rows, 1)
	assert.Equal(t, AccessRow{
		Database:    `my\_db`,
		Branch:      `feat\_1\%\\`,
		User:        `al\_ice`,
		Host:        "192.168.%",
		Permissions: Permissions_Admin,
	}, rows[0])
}

// TestMatchNamesKeepsPatterns checks that entries written without escapes keep matching as patterns.
func TestMatchNamesKeepsPatterns(t *testing.T) {
	controller := CreateDefaultController(context.Background())
	controller.Access.RWMutex.Lock()
	defer controller.Access.RWMutex.Unlock()
	controller.Access.Delete("%", "%", "%", "%")
	controller.Access.Insert("my_db", "feat_1", "al_ice", "%", Permissions_Write)
	controller.Access.Insert("my_db", "rel%", "al_ice", "%", Permissions_Admin)
	for _, names := range [][2]string{{"my_db", "feat_1"}, {"my-db", "feat-1"}} {
		_, perms := controller.Access.MatchNames(names[0], names[1], "al_ice", "localhost")
		assert.Equal(t, Permissions_Write, perms&Permissions_Write, "%v", names)
		assert.Zero(t, perms&Permissions_Admin, "%v", names)
	}
	for _, branch := range []string{"rel", "release_1", "rel%"} {
		_, perms := controller.Access.MatchNames("my_db", branch, "al_ice", "localhost")
		assert.Equal(t, Permissions_Admin, perms&Permissions_Admin, branch)
	}
	_, perms := controller.Access.MatchNames("my_db", "feat_1", "al-ice", "localhost")
	assert.Equal(t, Permissions_Write, perms&Permissions_Write)
}
