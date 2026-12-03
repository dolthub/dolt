// Copyright 2021 Dolthub, Inc.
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

package prolly

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

type AddressMap struct {
	addresses tree.StaticMap[stringSlice, address, lexicographic]
}

func NewEmptyAddressMap(ns tree.NodeStore) (AddressMap, error) {
	// TODO: since this constant, we should make a constant for it
	serializer := message.NewAddressMapSerializer(ns.Pool())
	msg := serializer.Serialize(nil, nil, nil, 0)
	n, _, err := tree.NodeFromBytes(msg)
	if err != nil {
		return AddressMap{}, err
	}
	return NewAddressMap(n, ns)
}

func NewAddressMap(node *tree.Node, ns tree.NodeStore) (AddressMap, error) {
	return AddressMap{
		addresses: tree.StaticMap[stringSlice, address, lexicographic]{
			Root:      node,
			NodeStore: ns,
			Order:     lexicographic{},
		},
	}, nil
}

type stringSlice []byte

type address []byte

type lexicographic struct{}

var _ tree.Ordering[stringSlice] = lexicographic{}

func (l lexicographic) Compare(ctx context.Context, left, right stringSlice) (int, error) {
	return bytes.Compare(left, right), nil
}

func (c AddressMap) Count() (int, error) {
	return c.addresses.Count()
}

func (c AddressMap) Height() int {
	return c.addresses.Height()
}

func (c AddressMap) Node() *tree.Node {
	return c.addresses.Root
}

func (c AddressMap) HashOf() hash.Hash {
	return c.addresses.HashOf()
}

func (c AddressMap) Format() *types.NomsBinFormat {
	return c.addresses.NodeStore.Format()
}

func (c AddressMap) WalkAddresses(ctx context.Context, cb tree.AddressCb) error {
	return c.addresses.WalkAddresses(ctx, cb)
}

func (c AddressMap) WalkNodes(ctx context.Context, cb tree.NodeCb) error {
	return c.addresses.WalkNodes(ctx, cb)
}

func (c AddressMap) Get(ctx context.Context, name string) (addr hash.Hash, err error) {
	err = c.addresses.Get(ctx, stringSlice(name), func(n stringSlice, a address) error {
		if n != nil {
			addr = hash.New(a)
		}
		return nil
	})
	return
}

func (c AddressMap) Has(ctx context.Context, name string) (ok bool, err error) {
	return c.addresses.Has(ctx, stringSlice(name))
}

// IterAll calls |cb| with the name and address of every entry
// in the map, in key order. The name is a string copy that the
// caller may retain.
func (c AddressMap) IterAll(ctx context.Context, cb func(name string, address hash.Hash) error) error {
	return c.IterAllBytes(ctx, func(name []byte, addr hash.Hash) error {
		return cb(string(name), addr)
	})
}

// IterAllBytes is like IterAll but passes each name as raw
// bytes instead of a string, avoiding a copy per entry.
//
// The name passed to |cb| is only valid for the duration
// of the call, so a caller that needs to retain it must
// copy it first.
func (c AddressMap) IterAllBytes(ctx context.Context, cb func(name []byte, address hash.Hash) error) error {
	iter, err := c.addresses.IterAll(ctx)
	if err != nil {
		return err
	}

	var n stringSlice
	var a address
	for {
		n, a, err = iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		if err = cb(n, hash.New(a)); err != nil {
			return err
		}
	}
	return nil
}

// IterKeyRange calls |cb| with the name and address of every entry whose key is
// in the half-open range [start, stop), in key order. An empty |start| starts
// from the beginning of the map; an empty |stop| iterates through the end of
// the map. Iteration stops early if |cb| returns true or a non-nil error.
// The name is a string copy that the caller may retain.
func (c AddressMap) IterKeyRange(ctx context.Context, start, stop string, cb func(name string, address hash.Hash) (bool, error)) error {
	return c.IterKeyRangeBytes(ctx, []byte(start), []byte(stop), func(name []byte, addr hash.Hash) (bool, error) {
		return cb(string(name), addr)
	})
}

// IterKeyRangeBytes is like IterKeyRange but passes each name as raw bytes
// instead of a string, avoiding a copy per entry.
//
// The name passed to |cb| is only valid for the duration of the call, so a
// caller that needs to retain it must copy it first.
func (c AddressMap) IterKeyRangeBytes(ctx context.Context, start, stop []byte, cb func(name []byte, address hash.Hash) (bool, error)) error {
	iter, err := c.addresses.IterKeyRange(ctx, stringSlice(start), stringSlice(stop))
	if err != nil {
		return err
	}

	var n stringSlice
	var a address
	for {
		n, a, err = iter.Next(ctx)
		if err == io.EOF {
			break
		}

		if err != nil {
			return err
		}

		done, err := cb(n, hash.New(a))
		if err != nil {
			return err
		}

		if done {
			break
		}
	}

	return nil
}

// AddressMapDiff represents a single changed entry between two AddressMaps.
type AddressMapDiff struct {
	Key  string
	From hash.Hash
	To   hash.Hash
	Type tree.DiffType
}

// DiffAddressMaps calls |cb| for each key whose address differs between |from| and |to|,
// skipping identical subtrees in O(Δ log N). Iteration stops early if |cb| returns true
// or a non-nil error.
func DiffAddressMaps(ctx context.Context, from, to AddressMap, cb func(AddressMapDiff) (bool, error)) error {
	if from.HashOf() == to.HashOf() {
		return nil
	}

	differ, err := tree.DifferFromRoots[stringSlice](ctx, from.addresses.NodeStore, to.addresses.NodeStore, from.addresses.Root, to.addresses.Root, lexicographic{}, false)
	if err != nil {
		return err
	}

	for {
		d, err := differ.Next(ctx)
		if err == io.EOF {
			return nil
		}

		if err != nil {
			return err
		}

		var fromHash, toHash hash.Hash
		if len(d.From) > 0 {
			fromHash = hash.New(d.From)
		}

		if len(d.To) > 0 {
			toHash = hash.New(d.To)
		}

		stop, err := cb(AddressMapDiff{
			Key:  string(d.Key),
			From: fromHash,
			To:   toHash,
			Type: d.Type,
		})
		if err != nil {
			return err
		}

		if stop {
			return nil
		}
	}
}

func (c AddressMap) Editor() AddressMapEditor {
	return AddressMapEditor{
		addresses: c.addresses.Mutate(),
	}
}

// MaxAddressMapKeyLength is the longest name an AddressMap accepts. Node offsets are 16 bits wide and an
// internal node must hold at least two keys, so longer keys would panic or wrap when serialized.
const MaxAddressMapKeyLength = 16 * 1024

var ErrAddressMapKeyTooLong = fmt.Errorf("address map key exceeds %d bytes", MaxAddressMapKeyLength)

type AddressMapEditor struct {
	addresses tree.MutableMap[stringSlice, address, lexicographic, tree.StaticMap[stringSlice, address, lexicographic]]
}

func (wr AddressMapEditor) Add(ctx context.Context, name string, addr hash.Hash) error {
	return wr.put(ctx, name, addr)
}

func (wr AddressMapEditor) Update(ctx context.Context, name string, addr hash.Hash) error {
	return wr.put(ctx, name, addr)
}

func (wr AddressMapEditor) put(ctx context.Context, name string, addr hash.Hash) error {
	if len(name) > MaxAddressMapKeyLength {
		return ErrAddressMapKeyTooLong
	}
	return wr.addresses.Put(ctx, stringSlice(name), addr[:])
}

func (wr AddressMapEditor) Delete(ctx context.Context, name string) error {
	return wr.addresses.Delete(ctx, stringSlice(name))
}

func (wr AddressMapEditor) Flush(ctx context.Context) (AddressMap, error) {
	sm := wr.addresses.Static
	serializer := message.NewAddressMapSerializer(sm.NodeStore.Pool())
	fn := tree.ApplyMutations[stringSlice, lexicographic, message.AddressMapSerializer]

	root, err := fn(ctx, sm.NodeStore, sm.Root, lexicographic{}, serializer, wr.addresses.Mutations())
	if err != nil {
		return AddressMap{}, err
	}

	return AddressMap{
		addresses: tree.StaticMap[stringSlice, address, lexicographic]{
			Root:      root,
			NodeStore: sm.NodeStore,
			Order:     sm.Order,
		},
	}, nil
}
