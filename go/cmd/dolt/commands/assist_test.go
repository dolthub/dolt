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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
)

func TestResolveAssistProvider(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		env      map[string]string
		expected assistProvider
		errMsg   string
	}{
		{
			name:     "default is openai",
			args:     nil,
			env:      map[string]string{dconfig.EnvOpenAiKey: "sk-openai"},
			expected: assistProvider{name: "OpenAI", apiBaseUrl: openAiApiBase, apiKey: "sk-openai", model: openAiDefaultModel},
		},
		{
			name:   "openai without key",
			args:   []string{"--provider", "openai"},
			errMsg: dconfig.EnvOpenAiKey,
		},
		{
			name:     "orcarouter",
			args:     []string{"--provider", "orcarouter"},
			env:      map[string]string{dconfig.EnvOrcaRouterKey: "sk-orca"},
			expected: assistProvider{name: "OrcaRouter", apiBaseUrl: orcaRouterApiBase, apiKey: "sk-orca", model: orcaRouterModel},
		},
		{
			name:     "model override",
			args:     []string{"--model", "gpt-other"},
			env:      map[string]string{dconfig.EnvOpenAiKey: "sk-openai"},
			expected: assistProvider{name: "OpenAI", apiBaseUrl: openAiApiBase, apiKey: "sk-openai", model: "gpt-other"},
		},
		{
			name:     "api-base overrides a built-in provider's URL",
			args:     []string{"--api-base", "https://proxy.example.com/v1/"},
			env:      map[string]string{dconfig.EnvOpenAiKey: "sk-openai"},
			expected: assistProvider{name: "OpenAI", apiBaseUrl: "https://proxy.example.com/v1", apiKey: "sk-openai", model: openAiDefaultModel},
		},
		{
			name: "custom with key",
			args: []string{"--provider", "custom", "--api-base", "https://api.example.com/v1", "--model", "llama-3"},
			env:  map[string]string{dconfig.EnvDoltAssistApiKey: "sk-custom", dconfig.EnvOpenAiKey: "sk-openai"},
			expected: assistProvider{name: "https://api.example.com/v1", apiBaseUrl: "https://api.example.com/v1",
				apiKey: "sk-custom", model: "llama-3"},
		},
		{
			name: "custom without key",
			args: []string{"--provider", "custom", "--api-base", "http://localhost:11434/v1", "--model", "llama3"},
			expected: assistProvider{name: "http://localhost:11434/v1", apiBaseUrl: "http://localhost:11434/v1",
				apiKey: "", model: "llama3"},
		},
		{
			name:   "custom requires api-base",
			args:   []string{"--provider", "custom", "--model", "llama3"},
			errMsg: "requires --api-base",
		},
		{
			name:   "custom requires model",
			args:   []string{"--provider", "custom", "--api-base", "http://localhost:11434/v1"},
			errMsg: "requires --model",
		},
		{
			name:   "empty api-base",
			args:   []string{"--provider", "custom", "--api-base", " / ", "--model", "llama3"},
			errMsg: "must not be empty",
		},
		{
			name:   "unknown provider",
			args:   []string{"--provider", "cheaperinference"},
			errMsg: `unknown provider "cheaperinference"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apr, err := Assist{}.ArgParser().Parse(tt.args)
			require.NoError(t, err)

			lookupEnv := func(key string) (string, bool) {
				v, ok := tt.env[key]
				return v, ok
			}

			p, err := resolveAssistProvider(apr, lookupEnv)
			if tt.errMsg != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expected, p)
		})
	}
}

func TestAssistQueryCustomEndpoint(t *testing.T) {
	const completion = `{"choices":[{"message":{"role":"assistant","content":"{\"action\":\"ANSWER\",\"content\":\"hi\"}"}}]}`

	tests := []struct {
		name       string
		apiKey     string
		authHeader string
	}{
		{name: "with api key", apiKey: "sk-test", authHeader: "Bearer sk-test"},
		{name: "without api key", apiKey: "", authHeader: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/v1/chat/completions", r.URL.Path)
				assert.Equal(t, tt.authHeader, r.Header.Get("Authorization"))

				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				var req struct {
					Model    string `json:"model"`
					Messages []struct {
						Role    string `json:"role"`
						Content string `json:"content"`
					} `json:"messages"`
				}
				require.NoError(t, json.Unmarshal(body, &req), "request body must be valid JSON: %s", body)
				assert.Equal(t, "test-model", req.Model)
				require.Len(t, req.Messages, 1)
				assert.Equal(t, "user", req.Messages[0].Role)
				assert.Equal(t, "hello", req.Messages[0].Content)

				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(completion))
			}))
			defer server.Close()

			a := &Assist{}
			resp, err := a.queryGpt(context.Background(), tt.apiKey, server.URL+"/v1", "test-model", "hello", false)
			require.NoError(t, err)
			assert.Equal(t, completion, resp)
		})
	}
}

func TestAssistQueryErrorStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"invalid api key"}}`))
	}))
	defer server.Close()

	a := &Assist{}
	_, err := a.queryGpt(context.Background(), "bad-key", server.URL, "test-model", "hello", false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), "invalid api key")
}
