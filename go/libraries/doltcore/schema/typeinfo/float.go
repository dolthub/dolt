// Copyright 2020 Dolthub, Inc.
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

package typeinfo

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

type FloatWidth int8

type floatType struct {
	sqlFloatType sql.NumberType
	enc          val.Encoding
}

var _ TypeInfo = (*floatType)(nil)
var (
	Float32Type = &floatType{sqlFloatType: gmstypes.Float32}
	Float64Type = &floatType{sqlFloatType: gmstypes.Float64}
)

// Equals implements TypeInfo interface.
func (ti *floatType) Equals(other TypeInfo) bool {
	if other == nil {
		return false
	}
	if ti2, ok := other.(*floatType); ok {
		return ti.sqlFloatType.Type() == ti2.sqlFloatType.Type() &&
			gmstypes.HasUnsignedAttribute(ti.sqlFloatType) == gmstypes.HasUnsignedAttribute(ti2.sqlFloatType) &&
			gmstypes.IsZerofill(ti.sqlFloatType) == gmstypes.IsZerofill(ti2.sqlFloatType) &&
			ti.Encoding() == ti2.Encoding()
	}
	return false
}

// NomsKind implements TypeInfo interface.
func (ti *floatType) NomsKind() types.NomsKind {
	return types.FloatKind
}

// String implements TypeInfo interface.
func (ti *floatType) String() string {
	switch ti.sqlFloatType.Type() {
	case sqltypes.Float32:
		return "Float32"
	case sqltypes.Float64:
		return "Float64"
	default:
		panic(fmt.Errorf(`unknown float type info sql type "%v"`, ti.sqlFloatType.Type().String()))
	}
}

// Encoding implements TypeInfo interface.
func (ti *floatType) Encoding() val.Encoding {
	if ti.enc != 0 {
		return ti.enc
	}
	switch ti.sqlFloatType.Type() {
	case sqltypes.Float32:
		return val.Float32Enc
	default:
		return val.Float64Enc
	}
}

// WithEncoding implements TypeInfo interface.
func (ti *floatType) WithEncoding(enc val.Encoding) TypeInfo {
	if enc != (&floatType{sqlFloatType: ti.sqlFloatType}).Encoding() {
		panic(fmt.Errorf("encoding %v is not valid for %T", enc, ti))
	}
	return &floatType{sqlFloatType: ti.sqlFloatType, enc: enc}
}

// ToSqlType implements TypeInfo interface.
func (ti *floatType) ToSqlType() sql.Type {
	return ti.sqlFloatType
}
