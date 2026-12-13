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

package dtables

import "slices"

// statementEdits records how to undo the edits that a statement makes to dolt_branch_control or
// dolt_branch_namespace_control, so that a statement that fails leaves the table as it was. The inserter, updater
// and deleter of a table share its statementEdits, as one statement may use several of them. It is only used while
// holding the lock of the branch control tables.
type statementEdits struct {
	undos []func()
}

// record adds |undo|, which undoes an edit that was just made.
func (e *statementEdits) record(undo func()) {
	e.undos = append(e.undos, undo)
}

// clear forgets the recorded edits, as at the start and end of a statement.
func (e *statementEdits) clear() {
	e.undos = nil
}

// undo undoes the recorded edits, newest first. Edits made while undoing are not recorded.
func (e *statementEdits) undo() {
	undos := e.undos
	e.undos = nil
	for _, undo := range slices.Backward(undos) {
		undo()
	}
	e.undos = nil
}
