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

package enginetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBranchInUseDuringRoutine checks that while a routine of another branch runs, neither the caller's branch nor the
// routine's can be deleted by another session.
func TestBranchInUseDuringRoutine(t *testing.T) {
	const inUse = "unsafe to delete or rename branches in use in other sessions"
	for _, test := range []struct{ name, call string }{
		{"procedure", "call `dolt/other`.p()"},
		{"nested procedure", "call `dolt/third`.outer_p()"},
		{"function", "select `dolt/other`.f()"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, sc, serverConfig := startServer(t, true, "", "")
			require.NoError(t, sc.WaitForStart())
			defer func() {
				sc.Stop()
				require.NoError(t, sc.WaitForStop())
			}()
			connA, a := newConnection(t, serverConfig)
			defer connA.Close()
			connB, b := newConnection(t, serverConfig)
			defer connB.Close()
			connA.SetMaxOpenConns(1)
			connB.SetMaxOpenConns(1)

			for _, q := range []string{
				"create table t (i int)",
				"create procedure p() select sleep(3)",
				"create function f() returns int reads sql data return sleep(3)",
				"create procedure outer_p() call `dolt/other`.p()",
				"call dolt_commit('-Am', 'setup')",
				"call dolt_branch('feature')",
				"call dolt_branch('other')",
				"call dolt_branch('third')",
				"use `dolt/feature`",
				"insert into t values (777)",
			} {
				_, err := a.Exec(q)
				require.NoError(t, err, q)
			}

			done := make(chan error, 1)
			go func() {
				_, err := a.Exec(test.call)
				done <- err
			}()
			time.Sleep(time.Second)
			branches := []string{"feature", "other"}
			if test.name == "nested procedure" {
				branches = append(branches, "third")
			}
			for _, branch := range branches {
				_, err := b.Exec("call dolt_branch('-d', '" + branch + "')")
				assert.ErrorContains(t, err, inUse, branch)
			}
			select {
			case err := <-done:
				t.Fatalf("the routine ended before the deletes: %v", err)
			default:
			}
			require.NoError(t, <-done)

			var i int
			require.NoError(t, a.QueryRow("select i from t").Scan(&i))
			assert.Equal(t, 777, i)
			_, err := b.Exec("call dolt_branch('-df', 'other')")
			assert.NoError(t, err)
		})
	}
}

// TestRoutineCannotDeleteCallersBranch checks that a procedure of another branch can't delete the branch its caller is
// on, and that the caller's session still works.
func TestRoutineCannotDeleteCallersBranch(t *testing.T) {
	_, sc, serverConfig := startServer(t, true, "", "")
	require.NoError(t, sc.WaitForStart())
	defer func() {
		sc.Stop()
		require.NoError(t, sc.WaitForStop())
	}()
	conn, a := newConnection(t, serverConfig)
	defer conn.Close()
	conn.SetMaxOpenConns(1)
	for _, q := range []string{
		"create table t (i int)",
		"create procedure p() call dolt_branch('-df', 'feature')",
		"call dolt_commit('-Am', 'setup')",
		"call dolt_branch('feature')",
		"use `dolt/feature`",
	} {
		_, err := a.Exec(q)
		require.NoError(t, err, q)
	}
	_, err := a.Exec("call `dolt/main`.p()")
	require.ErrorContains(t, err, "whose caller is using it")
	var db string
	require.NoError(t, a.QueryRow("select database()").Scan(&db))
	assert.Equal(t, "dolt/feature", db)
	var n int
	require.NoError(t, a.QueryRow("select count(*) from t").Scan(&n))
}
