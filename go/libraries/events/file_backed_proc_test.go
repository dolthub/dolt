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
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	eventsapi "github.com/dolthub/eventsapi_schema/dolt/services/eventsapi/v1alpha1"
)

type SequentialNamer struct {
	idx int
}

func NewSequentialNamer() *SequentialNamer {
	return &SequentialNamer{}
}

func (namer *SequentialNamer) Name(bytes []byte) string {
	namer.idx += 1
	name := fmt.Sprintf("%04d%s", namer.idx, evtDataExt)

	return name
}

func (namer *SequentialNamer) Check(data []byte, path string) (bool, error) {
	filename := filepath.Base(path)
	ext := filepath.Ext(filename)

	return ext == evtDataExt, nil
}

func (namer *SequentialNamer) GetIdx() int {
	return namer.idx
}

func TestFBP(t *testing.T) {
	homeDir := "/home/"
	doltDir := filepath.Join(homeDir, ".tempDolt")
	eventsDataDir := filepath.Join(homeDir, doltDir, eventsDir)

	version := "1.0.0"

	tests := []struct {
		name      string
		numEvents int
	}{
		{
			name:      "Save 0 events",
			numEvents: 0,
		},
		{
			name:      "Save 100 events",
			numEvents: 100,
		},
		{
			name:      "Save 1000 events",
			numEvents: 1000,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// implementation should support dolt filesys api
			fs := filesys.NewInMemFS([]string{eventsDataDir}, nil, eventsDataDir)

			sn := NewSequentialNamer()

			fbp := NewFileBackedProc(fs, homeDir, doltDir, sn.Name, sn.Check)

			ces := make([]*eventsapi.ClientEvent, 0)

			for i := 0; i < test.numEvents; i++ {
				ce := &eventsapi.ClientEvent{}
				ces = append(ces, ce)
			}

			assert.Equal(t, len(ces), test.numEvents)

			err := fbp.WriteEvents(version, ces)
			assert.Equal(t, err, nil)

			filename := fmt.Sprintf("%04d%s", sn.GetIdx(), evtDataExt)
			path := filepath.Join(eventsDataDir, filename)

			data, err := fs.ReadFile(path)
			if test.numEvents == 0 {
				// we expect no file to be written if events length is less than 1
				assert.NotNil(t, err)

			} else {
				// otherwise we should find the file and be able to parse it into a pb Message
				assert.Equal(t, err, nil)

				req := &eventsapi.LogEventsRequest{}

				err = proto.Unmarshal(data, req)

				assert.Equal(t, err, nil)
				assert.Equal(t, len(ces), len(req.Events))
			}
		})
	}
}

func TestFBPDropsOversizedEvents(t *testing.T) {
	homeDir := "/home/"
	doltDir := ".tempDolt"
	eventsDataDir := filepath.Join(homeDir, doltDir, eventsDir)

	fs := filesys.NewInMemFS([]string{eventsDataDir}, nil, eventsDataDir)
	fbp := NewFileBackedProc(fs, homeDir, doltDir, MD5FileNamer, CheckFilenameMD5)
	fbp.maxFileSize = 100

	largeEvt := &eventsapi.ClientEvent{
		Id: strings.Repeat("a", 200),
	}
	require.NoError(t, fbp.WriteEvents("1.0.0", []*eventsapi.ClientEvent{largeEvt}))

	var devtsCount int
	err := fs.Iter(eventsDataDir, false, func(path string, size int64, isDir bool) (stop bool) {
		if filepath.Ext(path) == evtDataExt {
			devtsCount++
		}
		return false
	})
	require.NoError(t, err)
	assert.Equal(t, 0, devtsCount)
}

func TestFBPConcurrentWrites(t *testing.T) {
	tmpDir := t.TempDir()
	fbp := NewFileBackedProc(filesys.LocalFS, tmpDir, ".dolt", MD5FileNamer, CheckFilenameMD5)

	const numWriters = 20
	var wg sync.WaitGroup
	errs := make(chan error, numWriters)
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			evt := &eventsapi.ClientEvent{
				Id: fmt.Sprintf("event-%d", idx),
			}
			if err := fbp.WriteEvents("1.0.0", []*eventsapi.ClientEvent{evt}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	var devtsCount int
	var tempCount int
	err := filesys.LocalFS.Iter(fbp.GetEventsDirPath(), false, func(path string, size int64, isDir bool) (stop bool) {
		base := filepath.Base(path)
		if base == doltLockFile {
			return false
		}
		if isTempEventFile(path) {
			tempCount++
			return false
		}
		if filepath.Ext(base) == evtDataExt {
			devtsCount++
			data, readErr := filesys.LocalFS.ReadFile(path)
			require.NoError(t, readErr)
			valid, checkErr := CheckFilenameMD5(data, path)
			require.NoError(t, checkErr)
			assert.True(t, valid, "checksum mismatch for %s", base)
		}
		return false
	})
	require.NoError(t, err)
	assert.Equal(t, numWriters, devtsCount)
	assert.Equal(t, 0, tempCount)
}
