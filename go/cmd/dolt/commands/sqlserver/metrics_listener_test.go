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

package sqlserver

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetricsListenerDiskUsage(t *testing.T) {
	dir := t.TempDir()

	ml, err := newMetricsListener(nil, "0.0.0", dir, nil, false)
	require.NoError(t, err)
	defer ml.Close()

	ml.pollSysMetrics()

	expected, err := disk.Usage(dir)
	require.NoError(t, err)

	got := testutil.ToFloat64(ml.diskUsage)
	assert.Greater(t, got, 0.0)
	assert.LessOrEqual(t, got, 100.0)
	assert.InDelta(t, expected.UsedPercent, got, 1.0)
}

func TestMetricsListenerEmptyStoragePath(t *testing.T) {
	ml, err := newMetricsListener(nil, "0.0.0", "", nil, false)
	require.NoError(t, err)
	defer ml.Close()

	ml.pollSysMetrics()

	assert.Equal(t, 0.0, testutil.ToFloat64(ml.diskUsage))
}

func TestMetricsListenerPollWithNilClusterStatus(t *testing.T) {
	dir := t.TempDir()

	ml, err := newMetricsListener(nil, "0.0.0", dir, nil, false)
	require.NoError(t, err)
	defer ml.Close()

	assert.True(t, ml.pollMetrics())
	assert.Greater(t, testutil.ToFloat64(ml.diskUsage), 0.0)
}
