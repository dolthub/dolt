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

package commands

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestShowInvalidFlagReturnsError verifies that an unknown flag makes Exec
// return a non-zero status instead of exiting the process. In the SQL shell,
// \show runs in-process, so exiting would kill the whole shell session
// (dolthub/dolt#12837).
func TestShowInvalidFlagReturnsError(t *testing.T) {
	cmd := ShowCmd{}
	status := cmd.Exec(context.Background(), "show", []string{"--nosuchflag"}, nil, nil)
	require.Equal(t, 1, status)
}

// TestShowHelpReturnsSuccess verifies that --help returns a zero status
// instead of exiting the process.
func TestShowHelpReturnsSuccess(t *testing.T) {
	cmd := ShowCmd{}
	status := cmd.Exec(context.Background(), "show", []string{"--help"}, nil, nil)
	require.Equal(t, 0, status)
}
