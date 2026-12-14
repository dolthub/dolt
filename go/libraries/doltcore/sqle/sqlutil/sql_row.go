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

package sqlutil

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"

	// Necessary for the empty context used by some functions to be initialized with system vars
	_ "github.com/dolthub/go-mysql-server/sql/variables"
)

// HexLiteral is an uppercase hex literal (0x1F) emitted verbatim by writers.
type HexLiteral string

// NewHexLiteral formats |b| as a HexLiteral.
func NewHexLiteral(b []byte) HexLiteral {
	return HexLiteral(fmt.Sprintf("0x%X", b))
}

// SqlColToStr is a utility function for converting a sql column of type interface{} to a string.
// NULL values are treated as empty strings. Handle nil separately if you require other behavior.
func SqlColToStr(ctx *sql.Context, sqlType sql.Type, col interface{}) (string, error) {
	if col != nil {
		switch typedCol := col.(type) {
		case HexLiteral:
			return string(typedCol), nil
		case bool:
			if typedCol {
				return "1", nil
			} else {
				return "0", nil
			}
		case sql.SpatialColumnType:
			res, err := sqlType.SQL(ctx, nil, col)
			if err != nil {
				return "", err
			}
			return string(NewHexLiteral(res.Raw())), nil
		default:
			res, err := sqlType.SQL(ctx, nil, col)
			if err != nil {
				return "", err
			}
			return res.ToString(), nil
		}
	}

	return "", nil
}
