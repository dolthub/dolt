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

package schema

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/val"
)

func TestMemberMapIdentity(t *testing.T) {
	ci := sql.Collation_utf8mb4_0900_ai_ci
	bin := sql.Collation_utf8mb4_bin

	enumAB := gmstypes.MustCreateEnumType([]string{"a", "b"}, ci)
	enumABC := gmstypes.MustCreateEnumType([]string{"a", "b", "c"}, ci)
	enumBA := gmstypes.MustCreateEnumType([]string{"b", "a"}, ci)
	enumABBin := gmstypes.MustCreateEnumType([]string{"a", "b"}, bin)

	setAB := gmstypes.MustCreateSetType([]string{"a", "b"}, ci)
	setABC := gmstypes.MustCreateSetType([]string{"a", "b", "c"}, ci)
	setBA := gmstypes.MustCreateSetType([]string{"b", "a"}, ci)

	isIdentity := func(from, to sql.Type) bool {
		m, ok := NewMemberMap(from, to)
		return ok && m.IsIdentity()
	}

	require.True(t, isIdentity(enumAB, enumAB))
	require.True(t, isIdentity(enumAB, enumABC))
	require.True(t, isIdentity(enumAB, enumABBin))
	require.False(t, isIdentity(enumABC, enumAB))
	require.False(t, isIdentity(enumAB, enumBA))

	require.True(t, isIdentity(setAB, setAB))
	require.True(t, isIdentity(setAB, setABC))
	require.False(t, isIdentity(setABC, setAB))
	require.False(t, isIdentity(setAB, setBA))

	_, ok := NewMemberMap(enumAB, setAB)
	require.False(t, ok)
}

func TestMemberMapEnum(t *testing.T) {
	ci := sql.Collation_utf8mb4_0900_ai_ci
	bin := sql.Collation_utf8mb4_bin

	from := gmstypes.MustCreateEnumType([]string{"a", "b", "c"}, ci)
	to := gmstypes.MustCreateEnumType([]string{"c", "a"}, ci)

	m, ok := NewMemberMap(from, to)
	require.True(t, ok)
	require.False(t, m.IsIdentity())
	require.Equal(t, val.EnumEnc, m.Encoding())

	v, ok := m.RemapEnum(0)
	require.True(t, ok)
	require.Equal(t, uint16(0), v)

	v, ok = m.RemapEnum(1)
	require.True(t, ok)
	require.Equal(t, uint16(2), v)

	v, ok = m.RemapEnum(2)
	require.False(t, ok)
	require.Equal(t, uint16(0), v)

	v, ok = m.RemapEnum(3)
	require.True(t, ok)
	require.Equal(t, uint16(1), v)

	_, ok = m.RemapEnum(4)
	require.False(t, ok)

	fromBin := gmstypes.MustCreateEnumType([]string{"a", "B"}, bin)
	toBin := gmstypes.MustCreateEnumType([]string{"b", "A"}, bin)
	mBin, ok := NewMemberMap(fromBin, toBin)
	require.True(t, ok)
	_, ok = mBin.RemapEnum(1)
	require.False(t, ok)
}

func TestMemberMapSet(t *testing.T) {
	ci := sql.Collation_utf8mb4_0900_ai_ci
	from := gmstypes.MustCreateSetType([]string{"a", "b", "c"}, ci)
	to := gmstypes.MustCreateSetType([]string{"c", "a"}, ci)

	m, ok := NewMemberMap(from, to)
	require.True(t, ok)
	require.False(t, m.IsIdentity())
	require.Equal(t, val.SetEnc, m.Encoding())

	v, ok := m.RemapSet(0)
	require.True(t, ok)
	require.Equal(t, uint64(0), v)

	v, ok = m.RemapSet(0b101)
	require.True(t, ok)
	require.Equal(t, uint64(0b011), v)

	_, ok = m.RemapSet(0b010)
	require.False(t, ok)
	_, ok = m.RemapSet(0b111)
	require.False(t, ok)

	_, ok = m.RemapSet(0b1000)
	require.False(t, ok)
}
