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
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/libraries/utils/svcs"
)

var (
	kernel32DLL        = windows.NewLazySystemDLL("kernel32.dll")
	procDefineDosDevW  = kernel32DLL.NewProc("DefineDosDeviceW")
	offlineDriveSeqNum atomic.Uint32
)

const (
	dddRawTargetPath      = 0x00000001
	dddRemoveDefinition   = 0x00000002
	dddExactMatchOnRemove = 0x00000004
)

func findUnusedDriveLetter(t *testing.T) string {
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

// mapOfflineNetworkDrive maps an unused drive letter to a non-routable RFC 5737
// TEST-NET-2 SMB target via DefineDosDeviceW so Windows reports it as DRIVE_REMOTE.
func mapOfflineNetworkDrive(t *testing.T) string {
	t.Helper()

	drive := findUnusedDriveLetter(t)
	// Vary the last octet by PID and call sequence so repeated runs avoid Windows'
	// short-lived negative SMB cache for previously probed offline hosts.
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
	return drive
}

func freeLocalPort(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	require.NoError(t, lis.Close())
	return port
}

func TestMetricsListenerIgnoresOfflineMappedDrive(t *testing.T) {
	dir := t.TempDir()
	_ = mapOfflineNetworkDrive(t)

	start := time.Now()
	ml, err := newMetricsListener(nil, "0.0.0", dir, nil, false)
	require.NoError(t, err)
	defer ml.Close()

	ml.pollSysMetrics()
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 5*time.Second, "newMetricsListener or pollSysMetrics stalled probing an unrelated offline mapped drive")

	expected, err := disk.Usage(dir)
	require.NoError(t, err)

	got := testutil.ToFloat64(ml.diskUsage)
	assert.Greater(t, got, 0.0)
	assert.LessOrEqual(t, got, 100.0)
	assert.InDelta(t, expected.UsedPercent, got, 1.0)
}

func TestServerStartupIgnoresOfflineMappedDrive(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	home := t.TempDir()
	hdp := func() (string, error) { return home, nil }

	fs, err := filesys.LocalFS.WithWorkingDir(root)
	require.NoError(t, err)
	dEnv := env.LoadWithoutDB(ctx, hdp, fs, doltdb.LocalDirDoltDB, "test")
	dEnv.Config.WriteableConfig().SetStrings(map[string]string{
		config.UserNameKey:  "test",
		config.UserEmailKey: "test@example.com",
	})
	defer func() {
		assert.NoError(t, dEnv.Close())
	}()

	_ = mapOfflineNetworkDrive(t)
	port := freeLocalPort(t)

	controller := svcs.NewController()
	startErr := make(chan error, 1)
	start := time.Now()
	go func() {
		startErr <- StartServer(ctx, "0.0.0", "dolt sql-server", []string{
			"-H", "127.0.0.1",
			"-P", strconv.Itoa(port),
		}, dEnv, fs, controller)
	}()

	require.NoError(t, controller.WaitForStart())
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 5*time.Second, "sql-server startup stalled probing an unrelated offline mapped drive")

	controller.Stop()
	require.NoError(t, controller.WaitForStop())
	require.NoError(t, <-startErr)
}

func TestMetricsListenerLowercaseDriveLetter(t *testing.T) {
	dir := t.TempDir()
	require.GreaterOrEqual(t, len(dir), 2)
	lowerDir := strings.ToLower(dir[:1]) + dir[1:]

	ml, err := newMetricsListener(nil, "0.0.0", lowerDir, nil, false)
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

func TestDiskUsagePathWindows(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "local dir", in: `C:\Users\dolt`, want: `C:\Users\dolt`},
		{name: "lowercase drive", in: `c:\Users\dolt`, want: `c:\Users\dolt`},
		{name: "drive root", in: `C:\`, want: `C:\`},
		{name: "unc root without trailing slash", in: `\\server\share`, want: `\\server\share\`},
		{name: "unc root with trailing slash", in: `\\server\share\`, want: `\\server\share\`},
		{name: "unc subdir without trailing slash", in: `\\server\share\data`, want: `\\server\share\data\`},
		{name: "unc forward slashes", in: `//server/share`, want: `\\server\share\`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, diskUsagePath(tc.in))
		})
	}
}
