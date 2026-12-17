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

package events

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	filelocks "github.com/dolthub/file-locks"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	eventsapi "github.com/dolthub/eventsapi_schema/dolt/services/eventsapi/v1alpha1"
)

const (
	defaultMaxEventsDirSize = 10 * 1024 * 1024
	defaultMaxEventFiles    = 64
	defaultMaxEventFileAge  = 7 * 24 * time.Hour
	defaultStaleTempFileAge = time.Hour
)

var (
	// ErrEventsDataDir occurs when events are trying to be  flushed, but the events data directory
	// does not yet exist
	ErrEventsDataDir = errors.New("unable to flush, events data directory does not exist")

	// ErrFileLocked occurs if the current file or dir is locked for processing
	ErrFileLocked = errors.New("file is currently locked")

	// errInvalidFile occurs if the filename fails the CheckingFunc
	errInvalidFile = errors.New("unable to flush, invalid file")
)

// Flusher flushes events to a destination
type Flusher interface {
	Flush(ctx context.Context) error
}

type FileFlusher struct {
	emitter      Emitter
	fbp          *FileBackedProc
	maxDirSize   int64
	maxFiles     int
	maxFileAge   time.Duration
	staleTempAge time.Duration
}

func (f FileFlusher) getMaxDirSize() int64 {
	if f.maxDirSize > 0 {
		return f.maxDirSize
	}
	return defaultMaxEventsDirSize
}

func (f FileFlusher) getMaxFiles() int {
	if f.maxFiles > 0 {
		return f.maxFiles
	}
	return defaultMaxEventFiles
}

func (f FileFlusher) getMaxFileAge() time.Duration {
	if f.maxFileAge > 0 {
		return f.maxFileAge
	}
	return defaultMaxEventFileAge
}

func (f FileFlusher) getStaleTempAge() time.Duration {
	if f.staleTempAge > 0 {
		return f.staleTempAge
	}
	return defaultStaleTempFileAge
}

func NewFileFlusher(fs filesys.Filesys, userHomeDir string, doltDir string, emitter Emitter) *FileFlusher {
	fbp := NewFileBackedProc(fs, userHomeDir, doltDir, MD5FileNamer, CheckFilenameMD5)

	if exists := fbp.EventsDirExists(); !exists {
		panic(ErrEventsDataDir)
	}

	return &FileFlusher{emitter: emitter, fbp: fbp}
}

func withLock(fsys filesys.Filesys, lockPath string, fn func() error) error {
	fsLock := filesys.CreateFilesysLock(fsys, lockPath)
	isUnlocked, err := fsLock.TryLock()
	if err != nil {
		if errors.Is(err, filelocks.ErrLocked) {
			return ErrFileLocked
		}
		return err
	}
	if !isUnlocked {
		return nil
	}
	defer func() {
		_ = fsLock.Unlock()
	}()

	return fn()
}

// ClearEventsDir deletes all pending event files and stale temp files under lock
// without sending them. It is a no-op if the events directory does not exist.
func ClearEventsDir(fsys filesys.Filesys, userHomeDir string, doltDir string) error {
	ed := newEventsDataDir(fsys, userHomeDir, doltDir)
	if exists, _ := fsys.Exists(ed.getPath()); !exists {
		return nil
	}

	return NewFileFlusher(fsys, userHomeDir, doltDir, NullEmitter{}).Clear()
}

// PruneEventsDir enforces size, count, and age limits on the events directory under
// lock without sending events. It is a no-op if the events directory does not exist.
func PruneEventsDir(fsys filesys.Filesys, userHomeDir string, doltDir string) error {
	ed := newEventsDataDir(fsys, userHomeDir, doltDir)
	if exists, _ := fsys.Exists(ed.getPath()); !exists {
		return nil
	}

	return NewFileFlusher(fsys, userHomeDir, doltDir, NullEmitter{}).Prune()
}

// Clear deletes all pending event files and stale temp files under lock without sending them.
func (f FileFlusher) Clear() error {
	fsys := f.fbp.GetFileSys()
	dirPath := f.fbp.GetEventsDirPath()

	return withLock(fsys, f.fbp.LockPath, func() error {
		files, iterErr := f.collectAndPruneEventFiles(fsys, dirPath, false)
		for _, info := range files {
			_ = fsys.DeleteFile(info.path)
		}
		if errors.Is(iterErr, fs.ErrNotExist) {
			return nil
		}
		return iterErr
	})
}

// Prune enforces size, count, and age limits under lock without sending events.
func (f FileFlusher) Prune() error {
	fsys := f.fbp.GetFileSys()
	dirPath := f.fbp.GetEventsDirPath()

	return withLock(fsys, f.fbp.LockPath, func() error {
		_, iterErr := f.collectAndPruneEventFiles(fsys, dirPath, true)
		if errors.Is(iterErr, fs.ErrNotExist) {
			return nil
		}
		return iterErr
	})
}

func (f FileFlusher) Flush(ctx context.Context) error {
	fs := f.fbp.GetFileSys()

	evtsDir := f.fbp.GetEventsDirPath()

	err := f.lockAndFlush(ctx, fs, evtsDir, f.fbp.LockPath)
	if err != nil {
		return err
	}

	return nil
}

func (f FileFlusher) flush(ctx context.Context, path string) error {
	fs := f.fbp.GetFileSys()

	data, err := fs.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	isFileValid, err := f.fbp.CheckingFunc(data, path)
	if !isFileValid || err != nil {
		_ = fs.DeleteFile(path)
		return errInvalidFile
	}

	req := &eventsapi.LogEventsRequest{}
	if err := proto.Unmarshal(data, req); err != nil {
		_ = fs.DeleteFile(path)
		return errInvalidFile
	}

	if err := f.emitter.LogEventsRequest(ctx, req); err != nil {
		return err
	}

	if err := fs.DeleteFile(path); err != nil && !os.IsNotExist(err) {
		return err
	}

	return nil
}

var _ Flusher = &FileFlusher{}

type eventFileInfo struct {
	path    string
	size    int64
	modTime time.Time
}

func isEventDataFile(path string) bool {
	return filepath.Ext(filepath.Base(path)) == evtDataExt
}

func isTempEventFile(path string) bool {
	base := filepath.Base(path)
	return base == localPath || strings.HasPrefix(base, localPath+"-")
}

func isPermanentEmitterError(err error) bool {
	return status.Code(err) == codes.InvalidArgument
}

// collectAndPruneEventFiles scans dirPath, removes oversized and stale temp files, and
// when pruneRetention is true also removes files older than maxFileAge and trims the
// oldest files exceeding maxFiles or maxDirSize.
func (f FileFlusher) collectAndPruneEventFiles(fsys filesys.Filesys, dirPath string, pruneRetention bool) ([]eventFileInfo, error) {
	now := EventNowFunc()
	maxFileSize := f.fbp.getMaxFileSize()
	maxFileAge := f.getMaxFileAge()
	staleTempAge := f.getStaleTempAge()

	var files []eventFileInfo
	iterErr := fsys.Iter(dirPath, false, func(path string, size int64, isDir bool) (stop bool) {
		if isDir || filepath.Base(path) == doltLockFile {
			return false
		}

		if isTempEventFile(path) {
			if modTime, exists := fsys.LastModified(path); exists && now.Sub(modTime) > staleTempAge {
				_ = fsys.DeleteFile(path)
			}
			return false
		}

		if !isEventDataFile(path) {
			return false
		}

		if size > maxFileSize {
			_ = fsys.DeleteFile(path)
			return false
		}

		modTime, exists := fsys.LastModified(path)
		if !exists {
			return false
		}

		if pruneRetention && now.Sub(modTime) > maxFileAge {
			_ = fsys.DeleteFile(path)
			return false
		}

		files = append(files, eventFileInfo{
			path:    path,
			size:    size,
			modTime: modTime,
		})
		return false
	})

	sort.Slice(files, func(i, j int) bool {
		if !files[i].modTime.Equal(files[j].modTime) {
			return files[i].modTime.After(files[j].modTime)
		}
		return files[i].path < files[j].path
	})

	if !pruneRetention {
		return files, iterErr
	}

	var kept []eventFileInfo
	var totalSize int64
	maxFiles := f.getMaxFiles()
	maxDirSize := f.getMaxDirSize()
	overBudget := false
	for _, info := range files {
		if overBudget || len(kept) >= maxFiles || totalSize+info.size > maxDirSize {
			overBudget = true
			_ = fsys.DeleteFile(info.path)
			continue
		}
		kept = append(kept, info)
		totalSize += info.size
	}

	return kept, iterErr
}

// lockAndFlush locks lockPath, prunes oversized and stale temp files, flushes pending
// event files to the emitter, and enforces retention limits if flushing fails.
func (f FileFlusher) lockAndFlush(ctx context.Context, fsys filesys.Filesys, dirPath string, lockPath string) error {
	return withLock(fsys, lockPath, func() error {
		files, iterErr := f.collectAndPruneEventFiles(fsys, dirPath, false)

		var returnErr error
		for _, info := range files {
			if err := f.flush(ctx, info.path); err != nil {
				if errors.Is(err, errInvalidFile) {
					continue
				} else if _, isPathError := err.(*fs.PathError); isPathError {
					// The lock file on windows has this issue, skip this file
					// We can't use errors.Is because fs.PathError doesn't implement Is
					continue
				} else if isPermanentEmitterError(err) {
					_ = fsys.DeleteFile(info.path)
					continue
				}
				returnErr = err
				break
			}
		}

		if returnErr != nil {
			_, _ = f.collectAndPruneEventFiles(fsys, dirPath, true)
			return returnErr
		}

		if errors.Is(iterErr, fs.ErrNotExist) {
			return nil
		}

		return iterErr
	})
}
