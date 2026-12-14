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

package sqle

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"

	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
)

var writePrivileges = []sql.PrivilegeType{
	sql.PrivilegeType_Insert,
	sql.PrivilegeType_Update,
	sql.PrivilegeType_Delete,
}

// NewWritePrivilegeChecker returns a dsess.WritePrivilegeChecker backed by the MySQLDb that |mysqlDb| returns at the
// time of each check. A nil MySQLDb allows every caller.
func NewWritePrivilegeChecker(mysqlDb func() *mysql_db.MySQLDb) dsess.WritePrivilegeChecker {
	return mysqlDbWritePrivilegeChecker{mysqlDb: mysqlDb}
}

type mysqlDbWritePrivilegeChecker struct {
	mysqlDb func() *mysql_db.MySQLDb
}

// HasWritePrivilege returns true when privileges are disabled, or the user's active privileges, including granted
// roles, contain SUPER, or INSERT, UPDATE or DELETE globally, on |database|, or on any table in |database|.
func (c mysqlDbWritePrivilegeChecker) HasWritePrivilege(ctx *sql.Context, database string) bool {
	mysqlDb := c.mysqlDb()
	if mysqlDb == nil || !mysqlDb.Enabled() {
		return true
	}
	privs := mysqlDb.UserActivePrivilegeSet(ctx)
	if privs.Has(sql.PrivilegeType_Super) || hasAnyPrivilege(privs, writePrivileges) {
		return true
	}
	dbPrivs := privs.Database(database)
	if hasAnyPrivilege(dbPrivs, writePrivileges) {
		return true
	}
	for _, tblPrivs := range dbPrivs.GetTables() {
		if hasAnyPrivilege(tblPrivs, writePrivileges) {
			return true
		}
	}
	return false
}

// privilegeHaver is implemented by the global, database and table levels of a sql.PrivilegeSet.
type privilegeHaver interface {
	Has(privileges ...sql.PrivilegeType) bool
}

func hasAnyPrivilege(set privilegeHaver, privs []sql.PrivilegeType) bool {
	for _, p := range privs {
		if set.Has(p) {
			return true
		}
	}
	return false
}
