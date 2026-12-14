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

//go:build windows

package sqlserver

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/libraries/utils/svcs"
)

var (
	// kernel32DLL loads Windows kernel32 procedures used by test helpers.
	kernel32DLL = windows.NewLazySystemDLL("kernel32.dll")
	// procDefineDosDevW resolves DefineDosDeviceW in kernel32.dll.
	procDefineDosDevW = kernel32DLL.NewProc("DefineDosDeviceW")
	// offlineDriveSeqNum varies RFC 5737 test targets across calls.
	offlineDriveSeqNum atomic.Uint32
)

const (
	// dddRawTargetPath passes the raw NT device path to DefineDosDeviceW.
	dddRawTargetPath = 0x00000001
	// dddRemoveDefinition removes an existing DOS device mapping.
	dddRemoveDefinition = 0x00000002
	// dddExactMatchOnRemove removes only the matching target mapping.
	dddExactMatchOnRemove = 0x00000004
)

func TestDiskUsagePath(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12920
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{name: "empty", input: "", expected: ""},
		{name: "local directory", input: `C:\Users\dolt`, expected: `C:\Users\dolt`},
		{name: "lowercase drive", input: `c:\Users\dolt`, expected: `c:\Users\dolt`},
		{name: "drive root", input: `C:\`, expected: `C:\`},
		{name: "unc root without trailing slash", input: `\\server\share`, expected: `\\server\share\`},
		{name: "unc root with trailing slash", input: `\\server\share\`, expected: `\\server\share\`},
		{name: "unc subdir without trailing slash", input: `\\server\share\data`, expected: `\\server\share\data\`},
		{name: "unc forward slashes", input: `//server/share`, expected: `\\server\share\`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, diskUsagePath(tt.input))
		})
	}
}

func TestNewMetricsListenerWindows(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12920
	t.Run("offline mapped drive", func(t *testing.T) {
		dir := t.TempDir()
		setupOfflineNetworkDrive(t)

		start := time.Now()
		ml, err := newMetricsListener(nil, "0.0.0", dir, nil, false)
		require.NoError(t, err)
		defer ml.Close()

		ml.pollSysMetrics()
		assert.Less(t, time.Since(start), 5*time.Second)
		assertDiskUsage(t, ml, dir)
	})

	t.Run("lowercase drive letter", func(t *testing.T) {
		dir := t.TempDir()
		require.GreaterOrEqual(t, len(dir), 2)
		lowerDir := strings.ToLower(dir[:1]) + dir[1:]

		ml, err := newMetricsListener(nil, "0.0.0", lowerDir, nil, false)
		require.NoError(t, err)
		defer ml.Close()

		ml.pollSysMetrics()
		assertDiskUsage(t, ml, dir)
	})
}

func TestStartServerWindows(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12920
	t.Run("offline mapped drive", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		fs, err := filesys.LocalFS.WithWorkingDir(root)
		require.NoError(t, err)

		hdp := func() (string, error) { return root, nil }
		dEnv := env.LoadWithoutDB(ctx, hdp, fs, doltdb.LocalDirDoltDB, "test")
		defer func() {
			assert.NoError(t, dEnv.Close())
		}()

		setupOfflineNetworkDrive(t)
		port := newLocalPort(t)

		controller := svcs.NewController()
		startErr := make(chan error, 1)
		start := time.Now()
		go func() {
			startErr <- StartServer(
				ctx,
				"0.0.0",
				"dolt sql-server",
				[]string{"-H", "127.0.0.1", "-P", strconv.Itoa(port)},
				dEnv,
				fs,
				controller,
			)
		}()

		require.NoError(t, controller.WaitForStart())
		assert.Less(t, time.Since(start), 5*time.Second)

		controller.Stop()
		require.NoError(t, controller.WaitForStop())
		require.NoError(t, <-startErr)
	})
}

// setupOfflineNetworkDrive maps an unused drive letter to a non-routable
// TEST-NET-2 SMB target via [DefineDosDeviceW] and removes it in |t| cleanup.
//
// [DefineDosDeviceW]: https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-definedosdevicew
func setupOfflineNetworkDrive(t *testing.T) {
	t.Helper()

	drive := newUnusedDriveLetter(t)
	seq := int(offlineDriveSeqNum.Add(1))
	octet := 1 + ((os.Getpid() + seq) % 250)
	target := fmt.Sprintf(`\Device\Mup\198.51.100.%d\offline`, octet)

	drivePtr, err := windows.UTF16PtrFromString(drive)
	require.NoError(t, err)
	targetPtr, err := windows.UTF16PtrFromString(target)
	require.NoError(t, err)

	r, _, callErr := procDefineDosDevW.Call(
		dddRawTargetPath,
		uintptr(unsafe.Pointer(drivePtr)),
		uintptr(unsafe.Pointer(targetPtr)),
	)
	require.NotZero(t, r, "DefineDosDeviceW failed for %s -> %s: %v", drive, target, callErr)

	t.Cleanup(func() {
		_, _, _ = procDefineDosDevW.Call(
			dddRawTargetPath|dddRemoveDefinition|dddExactMatchOnRemove,
			uintptr(unsafe.Pointer(drivePtr)),
			uintptr(unsafe.Pointer(targetPtr)),
		)
	})

	require.Equal(t, uint32(windows.DRIVE_REMOTE), windows.GetDriveType(drivePtr))
}

// newUnusedDriveLetter returns an unallocated Windows drive letter or skips
// |t| if all drive letters from Z down to D are in use.
func newUnusedDriveLetter(t *testing.T) string {
	t.Helper()

	mask, err := windows.GetLogicalDrives()
	require.NoError(t, err)
	for ch := byte('Z'); ch >= 'D'; ch-- {
		if mask&(1<<(ch-'A')) == 0 {
			return fmt.Sprintf("%c:", ch)
		}
	}
	t.Skip("no unused Windows drive letters available")
	return ""
}

// newLocalPort reserves and releases an ephemeral loopback TCP port for |t|.
func newLocalPort(t *testing.T) int {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	require.NoError(t, lis.Close())
	return port
}
