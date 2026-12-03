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
	database   string
	user       string
	host       string
}

var _ Context = testContext{}

func (c testContext) GetBranch() (string, error)                  { return "main", nil }
func (c testContext) GetCurrentDatabase() string                  { return c.database }
func (c testContext) GetUser() string                             { return c.user }
func (c testContext) GetHost() string                             { return c.host }
func (c testContext) GetPrivilegeSet() (sql.PrivilegeSet, uint64) { return nil, 0 }
func (c testContext) GetController() *Controller                  { return c.controller }
func (c testContext) GetFileSystem() filesys.Filesys              { return nil }

func TestEscapeExpression(t *testing.T) {
	assert.Equal(t, "main", EscapeExpression("main"))
	assert.Equal(t, `feat\_1`, EscapeExpression("feat_1"))
	assert.Equal(t, `50\%\\off`, EscapeExpression(`50%\off`))
}

// TestAddAdminForContextMatchesExactly checks that the entry for the creator of a branch matches only that branch,
// database and user, and not every name that their wildcard characters would match. The host is the host of the
// user's account, which is already an expression.
func TestAddAdminForContextMatchesExactly(t *testing.T) {
	controller := CreateDefaultController(context.Background())
	controller.Access.RWMutex.Lock()
	controller.Access.Delete("%", "%", "%", "%")
	controller.Access.RWMutex.Unlock()
	ctx := testContext{
		Context:    context.Background(),
		controller: controller,
		database:   "my_db/feat_1",
		user:       "al_ice",
		host:       "192.168.%",
	}
	require.NoError(t, AddAdminForContext(ctx, `feat_1%\`))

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
	require.NoError(t, AddAdminForContext(ctx, `feat_1%\`))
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
