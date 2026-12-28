// Copyright 2020 Dolthub, Inc.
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

package commands

import (
	"io"
	"strings"

	"github.com/dolthub/ishell"
)

// newBatchScanner returns a scanner for the SQL statements and backslash commands in |input|.
func newBatchScanner(input io.Reader) *ishell.ReaderScanner {
	return ishell.NewReaderScanner(input, ishell.ScannerConfig{CommandPrefixes: []string{`\`}})
}

// scanStatements feeds each backslash command in |input| to |onCmd| and each SQL statement to |onStmt|.
func scanStatements(input io.Reader, onCmd func(cmd string) error, onStmt func(query string, line int) error) error {
	scanner := newBatchScanner(input)
	for scanner.Scan() {
		stmt := scanner.Statement()
		if fileReadProg != nil {
			updateFileReadProgressOutput()
			fileReadProg.setReadBytes(int64(len(stmt.Text)))
		}
		if stmt.IsCommand {
			if err := onCmd(strings.TrimSpace(stmt.Text)); err != nil {
				return err
			}
			continue
		}
		if strings.TrimSpace(stmt.Text) == "" {
			continue
		}
		if err := onStmt(stmt.Text, stmt.Line); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return buildBatchSqlErr(scanner.Line(), "", err)
	}
	return nil
}
