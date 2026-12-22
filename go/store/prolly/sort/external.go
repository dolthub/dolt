// Copyright 2024 Dolthub, Inc.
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

package sort

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/dolthub/dolt/go/store/util/tempfiles"
	"github.com/dolthub/dolt/go/store/val"
)

// Iter streams sorted elements from a flushed sorter.
type Iter[T any] interface {
	Next(ctx context.Context) (T, error)
	Close()
}

// KeyIter streams sorted single tuples from a flushed [NewTupleSorter].
type KeyIter = Iter[val.Tuple]

// Iterable opens an [Iter] over a flushed sorter's output.
type Iterable[T any] interface {
	IterAll(context.Context) (Iter[T], error)
	Close()
}

type itemCodec[T any] struct {
	size  func(T) int
	write func(*bufio.Writer, T) error
	read  func(*bufio.Reader) (T, error)
}

var tupleCodec = itemCodec[val.Tuple]{
	size:  func(k val.Tuple) int { return len(k) + keyLenSz },
	write: writeTuple,
	read:  readTuple,
}

func tupleRowCodec(cols int) itemCodec[[]val.Tuple] {
	return itemCodec[[]val.Tuple]{
		size: func(row []val.Tuple) int {
			n := len(row) * keyLenSz
			for _, t := range row {
				n += len(t)
			}
			return n
		},
		write: func(w *bufio.Writer, row []val.Tuple) error {
			for _, t := range row {
				if err := writeTuple(w, t); err != nil {
					return err
				}
			}
			return nil
		},
		read: func(r *bufio.Reader) ([]val.Tuple, error) {
			row := make([]val.Tuple, cols)
			for i := range row {
				t, err := readTuple(r)
				if err != nil {
					return nil, err
				}
				row[i] = t
			}
			return row, nil
		},
	}
}

// Sorter inputs a series of unsorted elements and outputs a sorted stream.
// Batches sorted in memory are spilled to disk and k-way merged. The |fileMax|
// parameter limits the number of files spilled at any given time, bounding peak
// memory to roughly |fileMax| * |batchSize|.
type Sorter[T any] struct {
	tmpProv   tempfiles.TempFileProvider
	less      func(T, T) bool
	codec     itemCodec[T]
	inProg    *itemMem[T]
	files     [][]Iterable[T]
	fileMax   int
	fileCnt   int
	batchSize int
}

// NewTupleSorter returns an external merge [Sorter] for single [val.Tuple] keys.
func NewTupleSorter(batchSize, fileMax int, keyCmp func(val.Tuple, val.Tuple) bool, tmpProv tempfiles.TempFileProvider) *Sorter[val.Tuple] {
	return newSorter(batchSize, fileMax, keyCmp, tupleCodec, tmpProv)
}

// NewTupleRowSorter returns an external merge [Sorter] for fixed-width
// [val.Tuple] rows (for example, key/value pairs), avoiding manual byte packing
// in callers and skipping serialization entirely when the input fits in memory.
func NewTupleRowSorter(batchSize, fileMax, cols int, less func([]val.Tuple, []val.Tuple) bool, tmpProv tempfiles.TempFileProvider) *Sorter[[]val.Tuple] {
	return newSorter(batchSize, fileMax, less, tupleRowCodec(cols), tmpProv)
}

func newSorter[T any](batchSize, fileMax int, less func(T, T) bool, codec itemCodec[T], tmpProv tempfiles.TempFileProvider) *Sorter[T] {
	if fileMax%2 == 1 {
		// round down to even
		// fileMax/2 will be compact parallelism
		fileMax -= 1
	}
	return &Sorter[T]{
		fileMax:   fileMax,
		batchSize: batchSize,
		less:      less,
		codec:     codec,
		tmpProv:   tmpProv,
		inProg:    newItemMem(batchSize, codec),
	}
}

func (a *Sorter[T]) Flush(ctx context.Context) (iter Iterable[T], err error) {
	// don't flush in-progress, just sort in memory
	a.inProg.sort(a.less)

	if len(a.files) == 0 {
		// don't go to disk if we didn't reach a mem flush
		return a.inProg, nil
	}

	var iterables []Iterable[T]
	iterables = append(iterables, a.inProg)
	for _, level := range a.files {
		for _, file := range level {
			iterables = append(iterables, file)
		}
	}

	newF, err := a.newFile()
	if err != nil {
		return nil, err
	}
	allKeys := newItemFile(newF, a.inProg.byteLim, a.codec)
	defer func() {
		if err != nil {
			allKeys.Close()
		}
	}()

	m, err := newItemMerger(ctx, a.less, allKeys, iterables...)
	if err != nil {
		return nil, err
	}
	defer m.Close()
	if err := m.run(ctx); err != nil {
		return nil, err
	}
	return allKeys, nil
}

func (a *Sorter[T]) Insert(ctx context.Context, item T) (err error) {
	if !a.inProg.insert(item) {
		if err := a.flushMem(ctx); err != nil {
			return err
		}
		a.inProg.insert(item)
	}
	return
}

func (a *Sorter[T]) Close() {
	for _, level := range a.files {
		for _, f := range level {
			f.Close()
		}
	}
}

func (a *Sorter[T]) flushMem(ctx context.Context) error {
	// flush and replace |inProg|
	if a.inProg.Len() > 0 {
		newF, err := a.newFile()
		if err != nil {
			return err
		}
		newFile, err := a.inProg.flush(newF, a.less)
		if err != nil {
			return err
		}
		a.inProg = newItemMem(a.batchSize, a.codec)
		if len(a.files) == 0 {
			a.files = append(a.files, []Iterable[T]{newFile})
		} else {
			a.files[0] = append(a.files[0], newFile)
		}
		a.fileCnt++
	}
	for level, ok := a.shouldCompact(); ok; level, ok = a.shouldCompact() {
		if err := a.compact(ctx, level); err != nil {
			return err
		}
	}
	return nil
}

func (a *Sorter[T]) newFile() (*os.File, error) {
	return a.tmpProv.NewFile("", "key_file_")
}

func (a *Sorter[T]) shouldCompact() (int, bool) {
	for i, level := range a.files {
		if len(level) >= a.fileMax {
			return i, true
		}
	}
	return -1, false
}

// compact merges the first `a.fileMax` files in `a.files[level]` into a single sorted file which is added to `a.files[level+1]`
func (a *Sorter[T]) compact(ctx context.Context, level int) error {
	newF, err := a.newFile()
	if err != nil {
		return err
	}
	outF := newItemFile(newF, a.batchSize, a.codec)
	func() {
		if err != nil {
			outF.Close()
		}
	}()

	fileLevel := a.files[level]
	m, err := newItemMerger(ctx, a.less, outF, fileLevel[:a.fileMax]...)
	if err != nil {
		return err
	}
	defer m.Close()
	if err := m.run(ctx); err != nil {
		return err
	}

	// zero out compacted level
	// add to next level
	a.files[level] = a.files[level][a.fileMax:]
	if len(a.files) <= level+1 {
		a.files = append(a.files, []Iterable[T]{outF})
	} else {
		a.files[level+1] = append(a.files[level+1], outF)
	}

	return nil
}

func newItemMem[T any](size int, codec itemCodec[T]) *itemMem[T] {
	return &itemMem[T]{byteLim: size, codec: codec}
}

type itemMem[T any] struct {
	keys    []T
	codec   itemCodec[T]
	byteCnt int
	byteLim int
}

func (k *itemMem[T]) insert(item T) bool {
	sz := k.codec.size(item)
	if sz+k.byteCnt > k.byteLim {
		return false
	}

	k.keys = append(k.keys, item)
	k.byteCnt += sz
	return true
}

func (k *itemMem[T]) flush(f *os.File, cmp func(T, T) bool) (*itemFile[T], error) {
	k.sort(cmp)
	kf := newItemFile(f, k.byteLim, k.codec)
	for _, item := range k.keys {
		if err := kf.append(item); err != nil {
			return nil, err
		}
	}
	if err := kf.finish(); err != nil {
		return nil, err
	}
	return kf, nil
}

func (f *itemMem[T]) IterAll(_ context.Context) (Iter[T], error) {
	return &itemMemIter[T]{items: f.keys}, nil
}

func (f *itemMem[T]) Close() {}

type itemMemIter[T any] struct {
	items []T
	i     int
}

func (i *itemMemIter[T]) Next(ctx context.Context) (T, error) {
	if i.i >= len(i.items) {
		var zero T
		return zero, io.EOF
	}
	ret := i.items[i.i]
	i.i++
	return ret, nil
}

func (i *itemMemIter[T]) Close() {}

func (k *itemMem[T]) Len() int {
	return len(k.keys)
}

// sort sorts the items in memory without flushing to disk
func (k *itemMem[T]) sort(cmp func(T, T) bool) {
	sort.Slice(k.keys, func(i, j int) bool {
		return cmp(k.keys[i], k.keys[j])
	})
}

const itemFileWriteBufSize = 64 * 1024

func newItemFile[T any](f *os.File, batchSize int, codec itemCodec[T]) *itemFile[T] {
	bufSize := min(batchSize, itemFileWriteBufSize)
	return &itemFile[T]{f: f, buf: bufio.NewWriterSize(f, bufSize), batchSize: batchSize, codec: codec}
}

type itemFile[T any] struct {
	f         *os.File
	buf       *bufio.Writer
	codec     itemCodec[T]
	batchSize int
}

// finish flushes buffered writes and releases the write buffer so spilled
// files retained until k-way merge do not pin memory.
func (f *itemFile[T]) finish() error {
	if f.buf == nil {
		return nil
	}
	err := f.buf.Flush()
	f.buf = nil
	return err
}

func (f *itemFile[T]) IterAll(ctx context.Context) (Iter[T], error) {
	if f.batchSize == 0 {
		return nil, fmt.Errorf("invalid zero batch size")
	}
	if _, err := f.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	file := f.f
	f.f = nil
	return &itemFileReader[T]{buf: bufio.NewReader(file), f: file, codec: f.codec}, nil
}

func (f *itemFile[T]) Close() {
	if f != nil {
		f.buf = nil
		if f.f != nil {
			f.f.Close()
			os.Remove(f.f.Name())
		}
	}
}

func (f *itemFile[T]) append(item T) error {
	return f.codec.write(f.buf, item)
}

type itemFileReader[T any] struct {
	buf   *bufio.Reader
	f     *os.File
	codec itemCodec[T]
}

const (
	keyLenSz = 4
)

func readUint32(buf []byte) uint32 {
	return binary.BigEndian.Uint32(buf)
}

func writeUint32(buf []byte, u uint32) {
	binary.BigEndian.PutUint32(buf, u)
}

func writeTuple(w *bufio.Writer, k val.Tuple) error {
	var sizeBuf [4]byte
	writeUint32(sizeBuf[:], uint32(len(k)))
	if _, err := w.Write(sizeBuf[:]); err != nil {
		return err
	}
	_, err := w.Write(k)
	return err
}

func readTuple(r *bufio.Reader) (val.Tuple, error) {
	var keySizeBuf [4]byte
	if _, err := io.ReadFull(r, keySizeBuf[:]); err != nil {
		return nil, err
	}
	key := make([]byte, readUint32(keySizeBuf[:]))
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, err
	}
	return key, nil
}

func (r *itemFileReader[T]) Next(ctx context.Context) (T, error) {
	return r.codec.read(r.buf)
}

func (r *itemFileReader[T]) Close() {
	if r != nil && r.f != nil {
		r.f.Close()
		os.Remove(r.f.Name())
	}
}

// mergeFileReader is the heap object for a k-way merge.
type mergeReader[T any] struct {
	// iter abstracts file or in-memory sorted items
	iter Iter[T]
	// head is the next item in the sorted list
	head T
}

func (r *mergeReader[T]) next(ctx context.Context) (bool, error) {
	var err error
	r.head, err = r.iter.Next(ctx)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func newMergeReader[T any](ctx context.Context, iter Iter[T]) (*mergeReader[T], error) {
	root, err := iter.Next(ctx)
	if err != nil {
		return nil, err
	}
	return &mergeReader[T]{iter: iter, head: root}, nil
}

type mergeQueue[T any] struct {
	less  func(T, T) bool
	files []*mergeReader[T]
}

func (mq mergeQueue[T]) Len() int { return len(mq.files) }

func (mq mergeQueue[T]) Less(i, j int) bool {
	// We want Pop to give us the lowest, not highest, priority so we use less than here.
	return mq.less(mq.files[i].head, mq.files[j].head)
}

func (mq mergeQueue[T]) Swap(i, j int) {
	mq.files[i], mq.files[j] = mq.files[j], mq.files[i]
}

func (mq *mergeQueue[T]) Push(x any) {
	mq.files = append(mq.files, x.(*mergeReader[T]))
}

func (mq *mergeQueue[T]) Pop() any {
	old := mq.files
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // avoid memory leak
	mq.files = old[0 : n-1]
	return item
}

type itemMerger[T any] struct {
	mq  *mergeQueue[T]
	out *itemFile[T]
}

func newItemMerger[T any](ctx context.Context, less func(T, T) bool, target *itemFile[T], files ...Iterable[T]) (m *itemMerger[T], err error) {
	var fileHeads []*mergeReader[T]
	defer func() {
		if err != nil {
			for _, fh := range fileHeads {
				fh.iter.Close()
			}
		}
	}()

	for _, f := range files {
		iter, err := f.IterAll(ctx)
		if err != nil {
			return nil, err
		}
		reader, err := newMergeReader(ctx, iter)
		if err != nil {
			iter.Close()
			if !errors.Is(err, io.EOF) {
				// empty file excluded from merge queue
				return nil, err
			}
		} else {
			fileHeads = append(fileHeads, reader)
		}
	}

	mq := &mergeQueue[T]{files: fileHeads, less: less}
	heap.Init(mq)

	return &itemMerger[T]{
		mq:  mq,
		out: target,
	}, nil
}

func (m *itemMerger[T]) run(ctx context.Context) error {
	for {
		if m.mq.Len() == 0 {
			return m.out.finish()
		}
		reader := heap.Pop(m.mq).(*mergeReader[T])
		if err := m.out.append(reader.head); err != nil {
			return err
		}
		if ok, err := reader.next(ctx); ok {
			heap.Push(m.mq, reader)
		} else {
			reader.iter.Close()
			if err != nil {
				return err
			}
		}
	}
}

func (m *itemMerger[T]) Close() {
	if m != nil && m.mq != nil {
		for _, f := range m.mq.files {
			f.iter.Close()
		}
	}
}

// Package-internal tuple helpers used by external_test.go.
type keyIterable = Iterable[val.Tuple]

func newKeyMem(size int) *itemMem[val.Tuple] {
	return newItemMem(size, tupleCodec)
}

func newKeyFile(f *os.File, batchSize int) *itemFile[val.Tuple] {
	return newItemFile(f, batchSize, tupleCodec)
}

func newFileMerger(ctx context.Context, keyCmp func(val.Tuple, val.Tuple) bool, target *itemFile[val.Tuple], files ...keyIterable) (*itemMerger[val.Tuple], error) {
	return newItemMerger(ctx, keyCmp, target, files...)
}
