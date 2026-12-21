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

package dtestutils

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/val"
)

// ExtendedArrayType mimics a Doltgres array type, which reports a text query type (defaulting to TEXT)
// and holds []interface{} values.
type ExtendedArrayType struct {
	sql.ExtendedType
	QueryType     query.Type
	OnDeserialize func()
}

var _ val.TupleTypeHandler = ExtendedArrayType{}

func (t ExtendedArrayType) Type() query.Type {
	if t.QueryType != 0 {
		return t.QueryType
	}
	return sqltypes.Text
}

func (ExtendedArrayType) String() string {
	return "array"
}

func (ExtendedArrayType) SerializationCompatible(val.TupleTypeHandler) bool {
	return false
}

func (ExtendedArrayType) ConvertSerialized(_ context.Context, _ val.TupleTypeHandler, _ []byte) ([]byte, error) {
	return nil, fmt.Errorf("unsupported")
}

func (ExtendedArrayType) MaxSerializedWidth() sql.ExtendedTypeSerializedWidth {
	return sql.ExtendedTypeSerializedWidth_Unbounded
}

func (t ExtendedArrayType) DeserializeValue(_ context.Context, b []byte) (any, error) {
	if t.OnDeserialize != nil {
		t.OnDeserialize()
	}
	var elements []interface{}
	for _, s := range strings.Split(string(b), ",") {
		elements = append(elements, s)
	}
	return elements, nil
}

func (ExtendedArrayType) format(ctx context.Context, v any) (string, error) {
	v, err := sql.UnwrapAny(ctx, v)
	if err != nil {
		return "", err
	}
	elements, ok := v.([]interface{})
	if !ok {
		return "", fmt.Errorf("unexpected array value %T", v)
	}
	strs := make([]string, len(elements))
	for i, e := range elements {
		strs[i] = e.(string)
	}
	return "{" + strings.Join(strs, ",") + "}", nil
}

func (t ExtendedArrayType) SQL(ctx *sql.Context, _ []byte, v any) (sqltypes.Value, error) {
	s, err := t.format(ctx, v)
	if err != nil {
		return sqltypes.Value{}, err
	}
	return sqltypes.MakeTrusted(t.Type(), []byte(s)), nil
}

func (t ExtendedArrayType) Compare(ctx context.Context, a, b any) (int, error) {
	aStr, err := t.format(ctx, a)
	if err != nil {
		return 0, err
	}
	bStr, err := t.format(ctx, b)
	if err != nil {
		return 0, err
	}
	return strings.Compare(aStr, bStr), nil
}

type mapValueStore struct {
	val.ValueStore
	values map[hash.Hash][]byte
}

func (s *mapValueStore) ReadBytes(_ context.Context, addr hash.Hash) ([]byte, error) {
	return s.values[addr], nil
}

// NewOutOfBandExtendedValue returns |data| wrapped as an out-of-band *val.ExtendedValueWrapper backed by |store|.
// If |store| is nil, an in-memory store holding |data| is used.
func NewOutOfBandExtendedValue(t *testing.T, store val.ValueStore, typ val.TupleTypeHandler, data []byte) *val.ExtendedValueWrapper {
	t.Helper()
	addr := hash.Of(data)
	if store == nil {
		store = &mapValueStore{values: map[hash.Hash][]byte{addr: data}}
	}
	adaptive := val.NewOutOfBandAdaptiveValueWithAddr(uint64(len(data)), addr)
	v, err := val.NewAdaptiveTypeHandler(store, typ).DeserializeValue(context.Background(), adaptive)
	require.NoError(t, err)
	wrapper, ok := v.(*val.ExtendedValueWrapper)
	require.True(t, ok, "expected *val.ExtendedValueWrapper, got %T", v)
	return wrapper
}
