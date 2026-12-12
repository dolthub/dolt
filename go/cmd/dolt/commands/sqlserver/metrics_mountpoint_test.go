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
	"runtime"
	"strings"
	"testing"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLongestMountPointPrefix(t *testing.T) {
	partitions := []disk.PartitionStat{
		{Mountpoint: "/"},
		{Mountpoint: ""},
		{Mountpoint: "/var"},
		{Mountpoint: "/var/lib/dolt"},
		{Mountpoint: "/home"},
	}

	assert.Equal(t, "/var/lib/dolt", longestMountPointPrefix("/var/lib/dolt/db", partitions))
	assert.Equal(t, "/var", longestMountPointPrefix("/var/log", partitions))
	assert.Equal(t, "/", longestMountPointPrefix("/tmp/x", partitions))
	assert.Equal(t, "", longestMountPointPrefix("relative/path", partitions))
	assert.Equal(t, "", longestMountPointPrefix("/var", nil))
}

func TestFindMountPoint(t *testing.T) {
	dir := t.TempDir()
	mp := findMountPoint(dir)
	require.NotEmpty(t, mp)

	if runtime.GOOS == "windows" {
		// GetVolumePathNameW returns the volume root with a trailing
		// backslash, for example `C:\`.
		assert.True(t, strings.HasSuffix(mp, `\`), "mount point %q should end in a backslash", mp)
		assert.True(t, strings.HasPrefix(strings.ToLower(dir), strings.ToLower(mp)),
			"mount point %q should be a prefix of %q", mp, dir)
	} else {
		assert.True(t, strings.HasPrefix(dir, mp), "mount point %q should be a prefix of %q", mp, dir)
	}

	_, err := disk.Usage(mp)
	assert.NoError(t, err)
}
