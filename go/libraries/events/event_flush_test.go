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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	testLib "github.com/dolthub/dolt/go/libraries/utils/test"
	eventsapi "github.com/dolthub/eventsapi_schema/dolt/services/eventsapi/v1alpha1"
)

var (
	testVersion = "1.0.0"
	homeDir     = "/home/"
	dPath       = ".dolt"
	evtPath     = eventsDir
	doltTestDir = filepath.Join(homeDir, dPath)
	tempEvtsDir = filepath.Join(doltTestDir, evtPath)
)

type TestClient struct {
	CES []*eventsapi.ClientEvent
}

func (tc *TestClient) LogEvents(ctx context.Context, in *eventsapi.LogEventsRequest, opts ...grpc.CallOption) (*eventsapi.LogEventsResponse, error) {
	tc.CES = append(tc.CES, in.Events...)
	return &eventsapi.LogEventsResponse{}, nil
}

func NewTestClient() *TestClient {
	return &TestClient{}
}

type flushTester struct {
	Client  *TestClient
	Fbp     *FileBackedProc
	Flusher *FileFlusher
}

func createFlushTester(fs filesys.Filesys, hdir string, ddir string) *flushTester {
	client := NewTestClient()

	sn := NewSequentialNamer()

	fbp := NewFileBackedProc(fs, hdir, ddir, sn.Name, sn.Check)

	gef := &FileFlusher{emitter: &GrpcEmitter{
		client:      client,
		application: Application,
	}, fbp: fbp}

	return &flushTester{Client: client, Fbp: fbp, Flusher: gef}
}

func TestEventFlushing(t *testing.T) {
	tests := []struct {
		name      string
		numEvents int
	}{
		{
			name:      "Flush 0 events",
			numEvents: 0,
		},
		{
			name:      "Flush 100 events",
			numEvents: 100,
		},
		{
			name:      "Flush 1000 events",
			numEvents: 1000,
		},
	}

	filesystems := []string{"inMemFS", "local"}

	for _, fsName := range filesystems {
		t.Run(fsName, func(t *testing.T) {
			for _, test := range tests {

				t.Run(test.name, func(t *testing.T) {
					ctx := context.Background()

					var ft *flushTester

					if fsName == "inMemFS" {
						fs := filesys.NewInMemFS([]string{tempEvtsDir}, nil, tempEvtsDir)

						ft = createFlushTester(fs, homeDir, doltTestDir)
					} else {
						fs := filesys.LocalFS

						path := filepath.Join(dPath, evtPath)
						dDir := testLib.TestDir(path)

						ft = createFlushTester(fs, "", dDir)
					}

					ces := make([]*eventsapi.ClientEvent, 0)

					for i := 0; i < test.numEvents; i++ {
						ce := &eventsapi.ClientEvent{}
						ces = append(ces, ce)
					}

					assert.Equal(t, len(ces), test.numEvents)

					err := ft.Fbp.WriteEvents(testVersion, ces)
					assert.Equal(t, err, nil)

					err = ft.Flusher.Flush(ctx)

					assert.NoError(t, err)
					assert.Equal(t, len(ft.Client.CES), len(ces))
				})
			}
		})
	}
}

func listEventFiles(t *testing.T, fsys filesys.Filesys, dir string) []string {
	t.Helper()
	var paths []string
	err := fsys.Iter(dir, false, func(path string, size int64, isDir bool) (stop bool) {
		if !isDir && isEventDataFile(path) {
			paths = append(paths, filepath.Base(path))
		}
		return false
	})
	require.NoError(t, err)
	return paths
}

func TestFlushDeletesOversizedFiles(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	fbp.maxFileSize = 1024
	evtsDir := fbp.GetEventsDirPath()

	oversizedPath := filepath.Join(evtsDir, "oversized"+evtDataExt)
	require.NoError(t, filesys.LocalFS.WriteFile(oversizedPath, make([]byte, 2048), 0644))
	require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "valid-1"}}))

	client := NewTestClient()
	flusher := &FileFlusher{
		emitter: &GrpcEmitter{client: client, application: Application},
		fbp:     fbp,
	}

	require.NoError(t, flusher.Flush(context.Background()))
	assert.Len(t, client.CES, 1)
	assert.Equal(t, "valid-1", client.CES[0].Id)
	assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
}

func TestFlushDeletesCorruptFiles(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	badChecksumPath := filepath.Join(evtsDir, "wrong-md5-name"+evtDataExt)
	require.NoError(t, filesys.LocalFS.WriteFile(badChecksumPath, []byte("not matching checksum"), 0644))

	badProtoBytes := []byte{0xff, 0xff, 0xff, 0xff, 0xff}
	badProtoPath := filepath.Join(evtsDir, MD5FileNamer(badProtoBytes))
	require.NoError(t, filesys.LocalFS.WriteFile(badProtoPath, badProtoBytes, 0644))

	require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "good-evt"}}))

	client := NewTestClient()
	flusher := &FileFlusher{
		emitter: &GrpcEmitter{client: client, application: Application},
		fbp:     fbp,
	}

	require.NoError(t, flusher.Flush(context.Background()))
	assert.Len(t, client.CES, 1)
	assert.Equal(t, "good-evt", client.CES[0].Id)
	assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
}

func TestFlushEnforcesMaxFilesAndDirSizeOnFailure(t *testing.T) {
	t.Run("maxFiles", func(t *testing.T) {
		tmpDir := t.TempDir()
		fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		unrelatedPath := filepath.Join(evtsDir, "keep-me.txt")
		require.NoError(t, filesys.LocalFS.WriteFile(unrelatedPath, []byte("hello"), 0644))

		baseTime := time.Now().Add(-10 * time.Minute)
		var written []string
		for i := 0; i < 8; i++ {
			require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: fmt.Sprintf("evt-%d", i)}}))
			all := listEventFiles(t, filesys.LocalFS, evtsDir)
			for _, name := range all {
				full := filepath.Join(evtsDir, name)
				found := false
				for _, prev := range written {
					if prev == full {
						found = true
						break
					}
				}
				if !found {
					ts := baseTime.Add(time.Duration(i) * time.Minute)
					require.NoError(t, os.Chtimes(full, ts, ts))
					written = append(written, full)
				}
			}
		}
		require.Len(t, written, 8)

		flusher := &FileFlusher{
			emitter:  failingEmitter{},
			fbp:      fbp,
			maxFiles: 3,
		}

		err := flusher.Flush(context.Background())
		require.Error(t, err)

		remaining := listEventFiles(t, filesys.LocalFS, evtsDir)
		assert.Len(t, remaining, 3)
		for i := 0; i < 5; i++ {
			exists, _ := filesys.LocalFS.Exists(written[i])
			assert.False(t, exists, "expected older file %d to be deleted", i)
		}
		for i := 5; i < 8; i++ {
			exists, _ := filesys.LocalFS.Exists(written[i])
			assert.True(t, exists, "expected newer file %d to be kept", i)
		}

		lockExists, _ := filesys.LocalFS.Exists(fbp.LockPath)
		assert.True(t, lockExists)
		unrelatedExists, _ := filesys.LocalFS.Exists(unrelatedPath)
		assert.True(t, unrelatedExists)
	})

	t.Run("maxDirSize", func(t *testing.T) {
		tmpDir := t.TempDir()
		fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		baseTime := time.Now().Add(-10 * time.Minute)
		var written []string
		var singleSize int64
		for i := 0; i < 6; i++ {
			require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: fmt.Sprintf("size-evt-%02d", i)}}))
			for _, name := range listEventFiles(t, filesys.LocalFS, evtsDir) {
				full := filepath.Join(evtsDir, name)
				found := false
				for _, prev := range written {
					if prev == full {
						found = true
						break
					}
				}
				if !found {
					ts := baseTime.Add(time.Duration(i) * time.Minute)
					require.NoError(t, os.Chtimes(full, ts, ts))
					info, statErr := os.Stat(full)
					require.NoError(t, statErr)
					singleSize = info.Size()
					written = append(written, full)
				}
			}
		}
		require.Len(t, written, 6)

		flusher := &FileFlusher{
			emitter:    failingEmitter{},
			fbp:        fbp,
			maxDirSize: singleSize*2 + 10,
		}

		err := flusher.Flush(context.Background())
		require.Error(t, err)

		remaining := listEventFiles(t, filesys.LocalFS, evtsDir)
		assert.Len(t, remaining, 2)
		for i := 0; i < 4; i++ {
			exists, _ := filesys.LocalFS.Exists(written[i])
			assert.False(t, exists, "expected older file %d to be deleted", i)
		}
		for i := 4; i < 6; i++ {
			exists, _ := filesys.LocalFS.Exists(written[i])
			assert.True(t, exists, "expected newer file %d to be kept", i)
		}
	})
}

func TestFlushPrunesExpiredFilesOnFailure(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	origEventNow := EventNowFunc
	origInMemNow := filesys.InMemNowFunc
	t.Cleanup(func() {
		EventNowFunc = origEventNow
		filesys.InMemNowFunc = origInMemNow
	})
	EventNowFunc = func() time.Time { return now }

	t.Run("inMemFS", func(t *testing.T) {
		fs := filesys.NewInMemFS([]string{tempEvtsDir}, nil, tempEvtsDir)
		fbp := NewFileBackedProc(fs, homeDir, dPath, MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		filesys.InMemNowFunc = func() time.Time { return now.Add(-10 * 24 * time.Hour) }
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "old-1"}}))
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "old-2"}}))

		filesys.InMemNowFunc = func() time.Time { return now.Add(-time.Hour) }
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "fresh-1"}}))

		flusher := &FileFlusher{
			emitter:    failingEmitter{},
			fbp:        fbp,
			maxFileAge: 7 * 24 * time.Hour,
		}

		err := flusher.Flush(context.Background())
		require.Error(t, err)

		remaining := listEventFiles(t, fs, evtsDir)
		assert.Len(t, remaining, 1)
	})

	t.Run("localFS", func(t *testing.T) {
		tmpDir := t.TempDir()
		fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "old-local"}}))
		oldFiles := listEventFiles(t, filesys.LocalFS, evtsDir)
		require.Len(t, oldFiles, 1)
		oldPath := filepath.Join(evtsDir, oldFiles[0])
		oldTime := now.Add(-10 * 24 * time.Hour)
		require.NoError(t, os.Chtimes(oldPath, oldTime, oldTime))

		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "fresh-local"}}))
		for _, name := range listEventFiles(t, filesys.LocalFS, evtsDir) {
			p := filepath.Join(evtsDir, name)
			if p != oldPath {
				freshTime := now.Add(-time.Hour)
				require.NoError(t, os.Chtimes(p, freshTime, freshTime))
			}
		}

		flusher := &FileFlusher{
			emitter:    failingEmitter{},
			fbp:        fbp,
			maxFileAge: 7 * 24 * time.Hour,
		}

		err := flusher.Flush(context.Background())
		require.Error(t, err)

		exists, _ := filesys.LocalFS.Exists(oldPath)
		assert.False(t, exists)
		assert.Len(t, listEventFiles(t, filesys.LocalFS, evtsDir), 1)
	})
}

func TestFlushDeletesStaleTempFiles(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	origEventNow := EventNowFunc
	t.Cleanup(func() {
		EventNowFunc = origEventNow
	})
	EventNowFunc = func() time.Time { return now }

	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	staleLegacy := filepath.Join(evtsDir, localPath)
	staleUUID := filepath.Join(evtsDir, localPath+"-stale-id")
	freshUUID := filepath.Join(evtsDir, localPath+"-fresh-id")

	require.NoError(t, filesys.LocalFS.WriteFile(staleLegacy, []byte("stale"), 0644))
	require.NoError(t, filesys.LocalFS.WriteFile(staleUUID, []byte("stale"), 0644))
	require.NoError(t, filesys.LocalFS.WriteFile(freshUUID, []byte("fresh"), 0644))

	staleTime := now.Add(-2 * time.Hour)
	freshTime := now.Add(-5 * time.Minute)
	require.NoError(t, os.Chtimes(staleLegacy, staleTime, staleTime))
	require.NoError(t, os.Chtimes(staleUUID, staleTime, staleTime))
	require.NoError(t, os.Chtimes(freshUUID, freshTime, freshTime))

	flusher := &FileFlusher{
		emitter:      NullEmitter{},
		fbp:          fbp,
		staleTempAge: time.Hour,
	}

	require.NoError(t, flusher.Flush(context.Background()))

	exists, _ := filesys.LocalFS.Exists(staleLegacy)
	assert.False(t, exists)
	exists, _ = filesys.LocalFS.Exists(staleUUID)
	assert.False(t, exists)
	exists, _ = filesys.LocalFS.Exists(freshUUID)
	assert.True(t, exists)
}

type selectiveErrorEmitter struct {
	sent    []string
	failID  string
	failErr error
}

func (e *selectiveErrorEmitter) LogEvents(ctx context.Context, version string, evts []*eventsapi.ClientEvent) error {
	return nil
}

func (e *selectiveErrorEmitter) LogEventsRequest(ctx context.Context, req *eventsapi.LogEventsRequest) error {
	for _, evt := range req.Events {
		if evt.Id == e.failID {
			return fmt.Errorf("error sending events to test: %w", e.failErr)
		}
		e.sent = append(e.sent, evt.Id)
	}
	return nil
}

func TestFlushDeletesFileOnPermanentGrpcError(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "bad-req"}}))
	require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "good-req"}}))

	em := &selectiveErrorEmitter{
		failID:  "bad-req",
		failErr: status.Error(codes.InvalidArgument, "invalid request"),
	}
	flusher := &FileFlusher{
		emitter: em,
		fbp:     fbp,
	}

	require.NoError(t, flusher.Flush(context.Background()))
	assert.Equal(t, []string{"good-req"}, em.sent)
	assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
}

type countingErrorEmitter struct {
	attempts int
	err      error
}

func (e *countingErrorEmitter) LogEvents(ctx context.Context, version string, evts []*eventsapi.ClientEvent) error {
	e.attempts++
	return e.err
}

func (e *countingErrorEmitter) LogEventsRequest(ctx context.Context, req *eventsapi.LogEventsRequest) error {
	e.attempts++
	return e.err
}

func TestFlushStopsOnResourceExhausted(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	for i := 0; i < 10; i++ {
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: fmt.Sprintf("evt-%d", i)}}))
	}

	em := &countingErrorEmitter{
		err: fmt.Errorf("error sending events to test: %w", status.Error(codes.ResourceExhausted, "rate limited")),
	}
	flusher := &FileFlusher{
		emitter:  em,
		fbp:      fbp,
		maxFiles: 10,
	}

	err := flusher.Flush(context.Background())
	require.Error(t, err)
	assert.Equal(t, 1, em.attempts)
	assert.Len(t, listEventFiles(t, filesys.LocalFS, evtsDir), 10)
}

func TestFlushSendsAllFilesOverMaxFilesWhenEmitterSucceeds(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	const totalFiles = 20
	for i := 0; i < totalFiles; i++ {
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: fmt.Sprintf("evt-%d", i)}}))
	}

	client := NewTestClient()
	flusher := &FileFlusher{
		emitter:  &GrpcEmitter{client: client, application: Application},
		fbp:      fbp,
		maxFiles: 5,
	}

	require.NoError(t, flusher.Flush(context.Background()))
	assert.Len(t, client.CES, totalFiles)
	assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
}

func TestClearEventsDir(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	origEventNow := EventNowFunc
	t.Cleanup(func() {
		EventNowFunc = origEventNow
	})
	EventNowFunc = func() time.Time { return now }

	t.Run("missingDirIsNoOp", func(t *testing.T) {
		tmpDir := t.TempDir()
		require.NoError(t, ClearEventsDir(filesys.LocalFS, tmpDir, ".dolt"))
		exists, _ := filesys.LocalFS.Exists(filepath.Join(tmpDir, ".dolt", eventsDir))
		assert.False(t, exists)
	})

	t.Run("deletesEventFilesAndStaleTemps", func(t *testing.T) {
		tmpDir := t.TempDir()
		fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "evt-1"}}))
		oversizedPath := filepath.Join(evtsDir, "huge"+evtDataExt)
		require.NoError(t, filesys.LocalFS.WriteFile(oversizedPath, make([]byte, 2048), 0644))

		staleTemp := filepath.Join(evtsDir, localPath+"-stale")
		freshTemp := filepath.Join(evtsDir, localPath+"-fresh")
		unrelated := filepath.Join(evtsDir, "keep.txt")
		require.NoError(t, filesys.LocalFS.WriteFile(staleTemp, []byte("stale"), 0644))
		require.NoError(t, filesys.LocalFS.WriteFile(freshTemp, []byte("fresh"), 0644))
		require.NoError(t, filesys.LocalFS.WriteFile(unrelated, []byte("keep"), 0644))

		staleTime := now.Add(-2 * time.Hour)
		freshTime := now.Add(-5 * time.Minute)
		require.NoError(t, os.Chtimes(staleTemp, staleTime, staleTime))
		require.NoError(t, os.Chtimes(freshTemp, freshTime, freshTime))

		require.NoError(t, ClearEventsDir(filesys.LocalFS, tmpDir, ".dolt"))

		assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
		exists, _ := filesys.LocalFS.Exists(staleTemp)
		assert.False(t, exists)
		exists, _ = filesys.LocalFS.Exists(freshTemp)
		assert.True(t, exists)
		exists, _ = filesys.LocalFS.Exists(unrelated)
		assert.True(t, exists)
		exists, _ = filesys.LocalFS.Exists(fbp.LockPath)
		assert.True(t, exists)
	})
}

func TestPruneEventsDir(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	origEventNow := EventNowFunc
	t.Cleanup(func() {
		EventNowFunc = origEventNow
	})
	EventNowFunc = func() time.Time { return now }

	t.Run("missingDirIsNoOp", func(t *testing.T) {
		tmpDir := t.TempDir()
		require.NoError(t, PruneEventsDir(filesys.LocalFS, tmpDir, ".dolt"))
		exists, _ := filesys.LocalFS.Exists(filepath.Join(tmpDir, ".dolt", eventsDir))
		assert.False(t, exists)
	})

	t.Run("prunesOversizedAndStaleKeepsFresh", func(t *testing.T) {
		tmpDir := t.TempDir()
		fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
		evtsDir := fbp.GetEventsDirPath()

		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "old-evt"}}))
		oldFiles := listEventFiles(t, filesys.LocalFS, evtsDir)
		require.Len(t, oldFiles, 1)
		oldPath := filepath.Join(evtsDir, oldFiles[0])
		oldTime := now.Add(-10 * 24 * time.Hour)
		require.NoError(t, os.Chtimes(oldPath, oldTime, oldTime))

		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: "fresh-evt"}}))
		var freshPath string
		for _, name := range listEventFiles(t, filesys.LocalFS, evtsDir) {
			p := filepath.Join(evtsDir, name)
			if p != oldPath {
				freshPath = p
				freshTime := now.Add(-time.Hour)
				require.NoError(t, os.Chtimes(p, freshTime, freshTime))
			}
		}
		require.NotEmpty(t, freshPath)

		oversizedPath := filepath.Join(evtsDir, "huge"+evtDataExt)
		require.NoError(t, filesys.LocalFS.WriteFile(oversizedPath, make([]byte, defaultMaxEventFileSize+1), 0644))

		require.NoError(t, PruneEventsDir(filesys.LocalFS, tmpDir, ".dolt"))

		exists, _ := filesys.LocalFS.Exists(oldPath)
		assert.False(t, exists)
		exists, _ = filesys.LocalFS.Exists(oversizedPath)
		assert.False(t, exists)
		exists, _ = filesys.LocalFS.Exists(freshPath)
		assert.True(t, exists)
		assert.Len(t, listEventFiles(t, filesys.LocalFS, evtsDir), 1)
	})
}

func TestFlushSucceedsWithOldFilesUnderLimits(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	origEventNow := EventNowFunc
	t.Cleanup(func() {
		EventNowFunc = origEventNow
	})
	EventNowFunc = func() time.Time { return now }

	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)
	evtsDir := fbp.GetEventsDirPath()

	for i := 0; i < 4; i++ {
		require.NoError(t, fbp.WriteEvents(testVersion, []*eventsapi.ClientEvent{{Id: fmt.Sprintf("old-%d", i)}}))
	}
	oldTime := now.Add(-30 * 24 * time.Hour)
	for _, name := range listEventFiles(t, filesys.LocalFS, evtsDir) {
		require.NoError(t, os.Chtimes(filepath.Join(evtsDir, name), oldTime, oldTime))
	}

	client := NewTestClient()
	flusher := &FileFlusher{
		emitter: &GrpcEmitter{client: client, application: Application},
		fbp:     fbp,
	}

	require.NoError(t, flusher.Flush(context.Background()))
	assert.Len(t, client.CES, 4)
	assert.Empty(t, listEventFiles(t, filesys.LocalFS, evtsDir))
}
