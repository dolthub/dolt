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

package admin

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
)

func TestSetRef(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.DoltDB(ctx).Close()

	head, err := dEnv.DoltDB(ctx).ResolveCommitRef(ctx, ref.NewBranchRef(env.DefaultInitBranch))
	require.NoError(t, err)
	h, err := head.HashOf()
	require.NoError(t, err)

	feature := ref.NewBranchRef("feature")
	remoteRef := ref.NewRemoteRef("origin", "main")

	tests := []struct {
		name string
		args []string
	}{
		{"branch and remote ref", []string{"--branch", "feature", "--remote-name", "origin", "--remote-branch", "main", "--to", h.String()}},
		{"remote name without remote branch", []string{"--remote-name", "origin", "--to", h.String()}},
		{"remote branch without remote name", []string{"--remote-branch", "main", "--to", h.String()}},
		{"no ref", []string{"--to", h.String()}},
		{"missing hash", []string{"--branch", "feature"}},
		{"invalid hash", []string{"--branch", "feature", "--to", "not-a-hash"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res := SetRefCmd{}.Exec(ctx, "dolt admin set-ref", test.args, dEnv, nil)
			assert.Equal(t, 1, res)

			for _, r := range []ref.DoltRef{feature, remoteRef} {
				exists, err := dEnv.DoltDB(ctx).HasRef(ctx, r)
				require.NoError(t, err)
				assert.False(t, exists, "%s should not have been set", r.String())
			}
		})
	}

	t.Run("sets branch", func(t *testing.T) {
		res := SetRefCmd{}.Exec(ctx, "dolt admin set-ref", []string{"--branch", "feature", "--to", h.String()}, dEnv, nil)
		require.Equal(t, 0, res)

		cm, err := dEnv.DoltDB(ctx).ResolveCommitRef(ctx, feature)
		require.NoError(t, err)
		got, err := cm.HashOf()
		require.NoError(t, err)
		assert.Equal(t, h, got)
	})
}
