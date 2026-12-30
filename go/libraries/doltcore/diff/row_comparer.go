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

package diff

import (
	"bytes"
	"context"
	"slices"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// rowComparer compares stored rows whose columns may be in different positions,
// or in the key on one side and the value on the other.
type rowComparer struct {
	ns             tree.NodeStore
	common         []commonColumn
	dropped, added []durable.FieldProjection
}

// commonColumn is a column that both sides store.
type commonColumn struct {
	from, to durable.FieldProjection
}

func newRowComparer(from, to *commonKeySorter) rowComparer {
	c := rowComparer{ns: from.m.NodeStore()}
	fromCols, toCols := from.sch.GetAllCols(), to.sch.GetAllCols()
	matched := make(map[uint64]bool)
	for _, col := range fromCols.GetColumns() {
		fromProj, ok := from.projection(col.Tag)
		if !ok {
			continue
		}
		if i, ok := diffRekeyOpts.SourceColumnIndex(toCols, fromCols, col); ok {
			toTag := toCols.GetByIndex(i).Tag
			if toProj, ok := to.projection(toTag); ok {
				matched[toTag] = true
				c.common = append(c.common, commonColumn{from: fromProj, to: toProj})
				continue
			}
		}
		c.dropped = append(c.dropped, fromProj)
	}
	for _, col := range toCols.GetColumns() {
		if proj, ok := to.projection(col.Tag); ok && !matched[col.Tag] {
			c.added = append(c.added, proj)
		}
	}
	return c
}

// compare reports whether two rows differ and how many cells changed. A dropped
// or added column is a change only when its value is not NULL.
func (c rowComparer) compare(ctx context.Context, from, to commonKeyRow) (changed bool, cells uint64, err error) {
	for _, col := range c.common {
		equal := false
		if enc := col.from.Encoding(); enc == col.to.Encoding() {
			equal, err = c.equal(ctx, enc, col.from.Field(from.srcKey, from.srcValue), col.to.Field(to.srcKey, to.srcValue))
			if err != nil {
				return false, 0, err
			}
		}
		if !equal {
			cells++
		}
	}
	changed = cells > 0 ||
		slices.ContainsFunc(c.dropped, func(p durable.FieldProjection) bool { return p.Field(from.srcKey, from.srcValue) != nil }) ||
		slices.ContainsFunc(c.added, func(p durable.FieldProjection) bool { return p.Field(to.srcKey, to.srcValue) != nil })
	return changed, cells + uint64(len(c.added)), nil
}

// equal reports whether two fields encoded as |enc| hold the same value. Values
// are compared as stored, without collations, so a case-only edit counts.
func (c rowComparer) equal(ctx context.Context, enc val.Encoding, l, r []byte) (bool, error) {
	if bytes.Equal(l, r) {
		return true, nil
	}
	if l == nil || r == nil || !val.IsAdaptiveEncoding(enc) {
		return false, nil
	}
	// The same value can be inline on one side and out-of-band on the other.
	order, err := c.ns.CompareAdaptive(ctx, l, r, enc)
	return order == 0, err
}
