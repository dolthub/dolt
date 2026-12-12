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
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/windows"
)

// findMountPoint returns the root of the volume holding storagePath (for
// example `C:\`, a mounted-folder path, or `\\server\share\`), for the
// disk-usage gauge. It returns "" if the volume cannot be determined.
//
// It asks Windows about storagePath's own volume only. Listing every
// partition with disk.Partitions queries each drive letter, and a mapped
// network drive whose server is offline can block that query for 20 s or
// more (https://github.com/dolthub/dolt/issues/12920).
func findMountPoint(storagePath string) string {
	path, err := windows.UTF16FromString(storagePath)
	if err != nil {
		logrus.Infof("Could not find mount point for storage path '%s': %v", storagePath, err)
		return ""
	}

	// The volume root is never longer than the path itself plus a trailing
	// backslash; len(path) already counts the terminating NUL.
	bufLen := len(path) + 1
	if bufLen < windows.MAX_PATH {
		bufLen = windows.MAX_PATH
	}
	buf := make([]uint16, bufLen)
	if err := windows.GetVolumePathName(&path[0], &buf[0], uint32(len(buf))); err != nil {
		logrus.Infof("Could not find mount point for storage path '%s': %v", storagePath, err)
		return ""
	}
	return windows.UTF16ToString(buf)
}
