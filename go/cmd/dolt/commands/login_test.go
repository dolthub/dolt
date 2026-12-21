// Copyright 2019 Dolthub, Inc.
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
	"time"

	"github.com/stretchr/testify/require"

	remotesapi "github.com/dolthub/dolt/go/gen/proto/dolt/services/remotesapi/v1alpha1"
	"github.com/dolthub/dolt/go/libraries/doltcore/creds"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/utils/config"
)

func TestLoginUpdateConfig(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		// Without a local config, login updates the global identity with nonempty response fields.
		for _, tt := range []struct {
			name, displayName, email, wantName, wantEmail string
		}{
			{"nonempty identity", "New Name", "new@example.com", "New Name", "new@example.com"},
			{"empty display name", "", "new@example.com", "Existing Global Name", "new@example.com"},
			{"empty email", "New Name", "", "New Name", "global@example.com"},
			{"empty identity", "", "", "Existing Global Name", "global@example.com"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				global := config.NewMapConfig(map[string]string{config.UserNameKey: "Existing Global Name", config.UserEmailKey: "global@example.com"})
				dEnv := &env.DoltEnv{Config: env.NewTestDoltCliConfig(global, nil, nil)}
				dc := creds.DoltCreds{}

				updateConfig(dEnv, &remotesapi.WhoAmIResponse{DisplayName: tt.displayName, EmailAddress: tt.email}, dc)

				require.Equal(t, tt.wantName, global.GetStringOrDefault(config.UserNameKey, ""))
				require.Equal(t, tt.wantEmail, global.GetStringOrDefault(config.UserEmailKey, ""))
				require.Equal(t, dc.KeyIDBase32Str(), global.GetStringOrDefault(config.UserCreds, "missing"))
			})
		}
	})

	t.Run("local", func(t *testing.T) {
		// With a local config, login updates the local identity and preserves the global identity.
		for _, tt := range []struct {
			name, displayName, email, wantName, wantEmail string
		}{
			{"nonempty identity", "New Name", "new@example.com", "New Name", "new@example.com"},
			{"empty display name", "", "new@example.com", "Existing Local Name", "new@example.com"},
			{"empty email", "New Name", "", "New Name", "local@example.com"},
			{"empty identity", "", "", "Existing Local Name", "local@example.com"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				global := config.NewMapConfig(map[string]string{config.UserNameKey: "Existing Global Name", config.UserEmailKey: "global@example.com"})
				local := config.NewMapConfig(map[string]string{config.UserNameKey: "Existing Local Name", config.UserEmailKey: "local@example.com"})
				dEnv := &env.DoltEnv{Config: env.NewTestDoltCliConfig(global, local, nil)}
				dc := creds.DoltCreds{}

				updateConfig(dEnv, &remotesapi.WhoAmIResponse{DisplayName: tt.displayName, EmailAddress: tt.email}, dc)

				require.Equal(t, tt.wantName, local.GetStringOrDefault(config.UserNameKey, ""))
				require.Equal(t, tt.wantEmail, local.GetStringOrDefault(config.UserEmailKey, ""))
				require.Equal(t, "Existing Global Name", global.GetStringOrDefault(config.UserNameKey, ""))
				require.Equal(t, "global@example.com", global.GetStringOrDefault(config.UserEmailKey, ""))
				require.Equal(t, dc.KeyIDBase32Str(), global.GetStringOrDefault(config.UserCreds, "missing"))
			})
		}
	})
}

// TestLoginInvalidInputStopsBeforeCreatingCreds checks that |dolt login| exits with an error, instead of creating
// credentials and contacting the auth endpoint, when the auth endpoint or the doltlab.insecure config value is invalid.
func TestLoginInvalidInputStopsBeforeCreatingCreds(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		insecure string
	}{
		{name: "auth endpoint without a port", args: []string{"--auth-endpoint", "localhost"}},
		{name: "invalid doltlab.insecure value", insecure: "maybe"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			dEnv := dtestutils.CreateTestEnv()
			defer dEnv.DoltDB(ctx).Close()
			if tt.insecure != "" {
				gcfg, ok := dEnv.Config.GetConfig(env.GlobalConfig)
				require.True(t, ok)
				require.NoError(t, gcfg.SetStrings(map[string]string{config.DoltLabInsecureKey: tt.insecure}))
			}

			// Without the early exit, login goes on to create credentials and then polls the (unreachable) auth
			// endpoint indefinitely, so run it in the background and fail the test instead of hanging.
			done := make(chan int, 1)
			go func() {
				done <- LoginCmd{}.Exec(ctx, "dolt login", tt.args, dEnv, nil)
			}()
			select {
			case res := <-done:
				require.Equal(t, 1, res)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "dolt login did not stop after reporting the invalid input")
			}

			credsDir, err := dEnv.CredsDir()
			require.NoError(t, err)
			exists, _ := dEnv.FS.Exists(credsDir)
			require.False(t, exists, "no credentials should have been created")
		})
	}
}
