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

package val

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/pool"
)

// outOfBandSize must match the length of the value convertToOutOfBand
// produces, including payloads whose length needs a multi-byte varint.
func TestAdaptiveValueOutOfBandSizeMatchesEncoding(t *testing.T) {
	ctx := context.Background()
	vs := &mockValueStore{}
	for _, n := range []int{1, 20, 240, 241, 1500, 2287, 2288, 10000} {
		inline := AdaptiveValue(AdaptiveValueInlineBytes(bytes.Repeat([]byte("a"), n)))
		oob, err := inline.convertToOutOfBand(ctx, vs, nil)
		require.NoError(t, err)
		require.Equal(t, int64(len(oob)), inline.outOfBandSize(), "payload length %d", n)
	}
}

// BuildPermissive must not produce a tuple above the length target because
// it underestimated the size of a spilled column.
func TestTupleBuilderBuildPermissiveSpillRespectsTarget(t *testing.T) {
	ctx := context.Background()
	vs := &mockValueStore{}
	bp := pool.NewBuffPool()
	desc := NewTupleDescriptor(
		Type{Enc: StringAdaptiveEnc, Nullable: false},
		Type{Enc: StringAdaptiveEnc, Nullable: false},
		Type{Enc: StringAdaptiveEnc, Nullable: false},
	)
	tb := NewTupleBuilder(desc, vs)
	require.NoError(t, tb.PutAdaptiveStringFromInline(ctx, 0, string(bytes.Repeat([]byte("a"), 1500))))
	require.NoError(t, tb.PutAdaptiveStringFromInline(ctx, 1, string(bytes.Repeat([]byte("b"), 1020))))
	require.NoError(t, tb.PutAdaptiveStringFromInline(ctx, 2, string(bytes.Repeat([]byte("c"), 1005))))

	tup, err := tb.BuildPermissive(ctx, bp)
	require.NoError(t, err)

	dataBytes := len(tup) - (desc.Count()-1)*2 - 2
	require.LessOrEqual(t, dataBytes, int(DefaultTupleLengthTarget))
}
