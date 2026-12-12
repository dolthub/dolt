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

//go:build !windows

package sqlserver

import (
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/sirupsen/logrus"
)

// findMountPoint returns the mount point of the filesystem holding
// storagePath, for the disk-usage gauge. It returns "" if none is found.
func findMountPoint(storagePath string) string {
	// Use all=true to include virtual filesystems like overlay in Docker containers.
	partitions, err := disk.Partitions(true)
	if err != nil {
		logrus.Infof("Error getting disk partitions: %v", err)
		return ""
	}

	mountPoint := longestMountPointPrefix(storagePath, partitions)
	if mountPoint == "" {
		logrus.Infof("Could not find mount point for storage path '%s'", storagePath)
	}
	return mountPoint
}
