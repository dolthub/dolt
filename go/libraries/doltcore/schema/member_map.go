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
	"math/bits"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/store/val"
)

// MemberMap remaps stored ENUM ordinals (uint16) or SET bitmasks (uint64) from
// one declaration to another by member name.
type MemberMap struct {
	enc        val.Encoding
	isIdentity bool
	enumTable  []uint16
	setTable   []uint64
}

// NewMemberMap returns a MemberMap from |from| to |to|, or false when |from|
// and |to| are not both ENUM or both SET.
func NewMemberMap(from, to sql.Type) (MemberMap, bool) {
	enc, fromVals, toVals, fromCollation, toCollation, ok := memberTypeInfo(from, to)
	if !ok {
		return MemberMap{}, false
	}
	if fromCollation.Equals(toCollation) && isLabelPrefix(fromVals, toVals) {
		return MemberMap{enc: enc, isIdentity: true}, true
	}

	toIndex := make(map[string]int, len(toVals))
	for j, label := range toVals {
		key := collationKey(toCollation, label)
		if _, exists := toIndex[key]; !exists {
			toIndex[key] = j
		}
	}

	if enc == val.EnumEnc {
		table := make([]uint16, len(fromVals)+1)
		allIdentity := true
		for i, label := range fromVals {
			if j, exists := toIndex[collationKey(toCollation, label)]; exists {
				table[i+1] = uint16(j + 1)
			}
			if table[i+1] != uint16(i+1) {
				allIdentity = false
			}
		}
		if allIdentity {
			return MemberMap{enc: enc, isIdentity: true}, true
		}
		return MemberMap{enc: enc, enumTable: table}, true
	}

	table := make([]uint64, len(fromVals))
	allIdentity := true
	for i, label := range fromVals {
		if j, exists := toIndex[collationKey(toCollation, label)]; exists {
			table[i] = uint64(1) << j
		}
		if table[i] != uint64(1)<<i {
			allIdentity = false
		}
	}
	if allIdentity {
		return MemberMap{enc: enc, isIdentity: true}, true
	}
	return MemberMap{enc: enc, setTable: table}, true
}

// IsIdentity reports whether every stored value of the source type keeps the
// same integer representation in the target type.
func (m MemberMap) IsIdentity() bool {
	return m.isIdentity
}

// Encoding returns [val.EnumEnc] or [val.SetEnc].
func (m MemberMap) Encoding() val.Encoding {
	return m.enc
}

// RemapEnum remaps a stored ENUM ordinal |v|. Ordinal 0 (the empty/error value)
// maps to 0. It returns false when |v| has no member in the target type.
func (m MemberMap) RemapEnum(v uint16) (uint16, bool) {
	if m.isIdentity || v == 0 {
		return v, true
	}
	if int(v) >= len(m.enumTable) {
		return 0, false
	}
	mapped := m.enumTable[v]
	return mapped, mapped != 0
}

// RemapSet remaps a stored SET bitmask |v|. Bitmask 0 maps to 0. It returns
// false when any set bit in |v| has no member in the target type.
func (m MemberMap) RemapSet(v uint64) (uint64, bool) {
	if m.isIdentity || v == 0 {
		return v, true
	}
	if len(m.setTable) < 64 && v>>uint(len(m.setTable)) != 0 {
		return 0, false
	}
	var out uint64
	for v != 0 {
		b := bits.TrailingZeros64(v)
		if b >= len(m.setTable) || m.setTable[b] == 0 {
			return 0, false
		}
		out |= m.setTable[b]
		v &= v - 1
	}
	return out, true
}

// memberTypeInfo extracts the encoding, ordered labels, and collations of
// |from| and |to| when both are ENUM or both are SET.
func memberTypeInfo(from, to sql.Type) (enc val.Encoding, fromVals, toVals []string, fromCollation, toCollation sql.CollationID, ok bool) {
	if fe, ok1 := from.(sql.EnumType); ok1 {
		if te, ok2 := to.(sql.EnumType); ok2 {
			return val.EnumEnc, fe.Values(), te.Values(), fe.Collation(), te.Collation(), true
		}
		return 0, nil, nil, 0, 0, false
	}
	if fs, ok1 := from.(sql.SetType); ok1 {
		if ts, ok2 := to.(sql.SetType); ok2 {
			return val.SetEnc, fs.Values(), ts.Values(), fs.Collation(), ts.Collation(), true
		}
		return 0, nil, nil, 0, 0, false
	}
	return 0, nil, nil, 0, 0, false
}

// isLabelPrefix reports whether |fromVals| is a prefix of |toVals|.
func isLabelPrefix(fromVals, toVals []string) bool {
	if len(fromVals) > len(toVals) {
		return false
	}
	for i, v := range fromVals {
		if v != toVals[i] {
			return false
		}
	}
	return true
}

// collationKey returns a normalized key for |label| under |collation|.
func collationKey(collation sql.CollationID, label string) string {
	b, err := collation.HashToBytes(label)
	if err != nil {
		return label
	}
	return string(b)
}
