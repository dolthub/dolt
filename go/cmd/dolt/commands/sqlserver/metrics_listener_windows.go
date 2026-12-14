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
	"path/filepath"
	"strings"
)

// diskUsagePath normalizes |storagePath| for Windows disk usage queries.
//
// [GetDiskFreeSpaceExW] accepts any directory on a disk, and requires UNC names
// to end with a trailing backslash.
//
// [GetDiskFreeSpaceExW]: https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-getdiskfreespaceexw
func diskUsagePath(storagePath string) string {
	if storagePath == "" {
		return ""
	}
	p := filepath.FromSlash(storagePath)
	if strings.HasPrefix(p, `\\`) && !strings.HasSuffix(p, `\`) {
		return p + `\`
	}
	return p
}
