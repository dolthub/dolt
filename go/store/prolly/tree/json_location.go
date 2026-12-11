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

package tree

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/mohae/uvarint"
)

// jsonLocationKey is the serialized version of a jsonLocation.
// It represents a path into a JSON document as sequence of bytes.
type jsonLocationKey []byte

func (key jsonLocationKey) emitAdded(value interface{}) JsonDiff {
	return JsonDiff{
		Key:  key,
		From: nil,
		To:   &types.JSONDocument{Val: value},
		Type: AddedDiff,
	}
}

func (key jsonLocationKey) emitRemoved(value interface{}) JsonDiff {
	return JsonDiff{
		Key:  key,
		From: &types.JSONDocument{Val: value},
		To:   nil,
		Type: RemovedDiff,
	}
}

func (key jsonLocationKey) emitModified(from interface{}, to interface{}) JsonDiff {
	return JsonDiff{
		Key:  key,
		From: &types.JSONDocument{Val: from},
		To:   &types.JSONDocument{Val: to},
		Type: ModifiedDiff,
	}
}

// appendKey creates a new key by adding an object key to a root.
// This is designed to potentially reuse memory, but is safe in
// this context because only a single derived key is used at a time.
func (root jsonLocationKey) appendObjectKey(key []byte) jsonLocationKey {
	return append(append(root, beginObjectKey), key...)
}

// appendObjectKeyString appends |key| in the form object keys take in indexed documents: escaped the way the document
// writer escapes it, except for quotes.
func (root jsonLocationKey) appendObjectKeyString(key string) jsonLocationKey {
	root = append(root, beginObjectKey)
	for i := 0; i < len(key); {
		c := key[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(key[i:])
			switch {
			case r == utf8.RuneError && size == 1:
				root = utf8.AppendRune(root, utf8.RuneError)
			case r == '\u2028' || r == '\u2029':
				root = append(root, `\u202`...)
				root = append(root, hexDigits[r&0xF])
			default:
				root = append(root, key[i:i+size]...)
			}
			i += size
			continue
		}
		switch c {
		case '\\':
			root = append(root, `\\`...)
		case '\b':
			root = append(root, `\b`...)
		case '\f':
			root = append(root, `\f`...)
		case '\n':
			root = append(root, `\n`...)
		case '\r':
			root = append(root, `\r`...)
		case '\t':
			root = append(root, `\t`...)
		default:
			if c < ' ' {
				root = append(root, `\u00`...)
				root = append(root, hexDigits[c>>4], hexDigits[c&0xF])
			} else {
				root = append(root, c)
			}
		}
		i++
	}
	return root
}

const hexDigits = "0123456789abcdef"

// appendIndex creates a new key by adding a array index key to a root.
// This is designed to potentially reuse memory, but is safe in
// this context because only a single derived key is used at a time.
func (root jsonLocationKey) appendArrayIndexU64(idx uint64) jsonLocationKey {
	return append(append(root, beginArrayKey), getVarInt(idx)...)
}

func (root jsonLocationKey) appendArrayIndex(idx int) jsonLocationKey {
	return root.appendArrayIndexU64(uint64(idx))
}

// jsonLocation is a representation of a path into a JSON document. It is designed for efficient in-place modification and fast
// comparisons. The |offsets| field is redundant and can be generated from the |key| field using the jsonPathFromKey function.
//
// Every jsonLocation references a specific named value within the document, and points to a specific byte offset. This allows for
// comparisons between paths that may refer to parent and child objects. For example:
//
// "start of $.a" < "start of $.a.b" < "end of $.a.b" < "end of $.a" < "start of $.c" < "end of $.c" < "end of $"
//
// |key| - The first byte is a jsonPathType which indicates what part of the named object is being represented.
//
//	        The possible values for this byte include:
//	             - 0 / startOfValue         - The location points to the first character of the value.
//	             - 1 / objectInitialElement - The location points to where a new value would be inserted at the start of an object.
//	                                          This is always one byte past the start of the object.
//	             - 2 / arrayInitialElement  - The location points to where a new value would be inserted at the start of an array.
//	                                          This is always one byte past the start of the array.
//	             - 3 / startOfValue         - The location points one byte past the end of the value.
//	        In the event this format changes, the upper bits can be used to indicate the version. Currently, if these bits are not
//	        all 0, the engine should emit a warning, and then fall back on a naive implementation of the current operation that
//	        does not require these keys.
//
//				The remainder of |key| is a sequence of encoded path elements, each of which is either an object key or array index:
//				    <path-element> ::= <object-key> | <array-index>
//			        <object-key>   ::= 0xFF <UTF-8 encoded key>
//			        <array-index>  ::= 0xFE <SQLite4 varint> (https://sqlite.org/src4/doc/trunk/www/varint.wiki)
//		     SQLite4 varint encoding was chosen for the array index because it has the property that a lexographic ordering of
//		     encoded values preserves order (if a < b, then encode(a) < encode(b)).
//		     The bytes 0xFF and 0xFE were chosen as separators because they are the only bytes which are not valid UTF-8,
//		     and thus there is no need to escape any characters in the encoded object key. While these bytes can appear in
//		     a SQLite4 varint, the length of the varint can be determined by its first byte, so there's no ambiguity.
//
// |offsets| - This field stores an offset to the start of each path element in |key|, plus an offset to the end of |key|
type jsonLocation struct {
	key     jsonLocationKey
	offsets []int
}

// Every
type jsonPathType byte

const (
	startOfValue jsonPathType = iota
	objectInitialElement
	arrayInitialElement
	endOfValue
	middleOfStringValue
	jsonPathTypeNumElements
)

func compareJsonPathTypes(left, right jsonPathType) (int, error) {
	if left >= jsonPathTypeNumElements || right >= jsonPathTypeNumElements {
		// These paths were written by a future version of Dolt. We can't assume anything about them.
		return 0, unknownLocationKeyError
	}
	if left == startOfValue && right != startOfValue {
		return -1, nil
	}
	if left == endOfValue && right != endOfValue {
		return 1, nil
	}
	if right == startOfValue && left != startOfValue {
		return 1, nil
	}
	if right == endOfValue && left != endOfValue {
		return -1, nil
	}
	return 0, nil
}

func (t jsonPathType) isInitialElement() bool {
	return t == objectInitialElement || t == arrayInitialElement
}

var unknownLocationKeyError = fmt.Errorf("A JSON document was written with a future version of Dolt, and the index metadata cannot be read. This will impact performance for large documents.")
var unsupportedPathError = fmt.Errorf("The supplied JSON path is not supported for optimized lookup, falling back on unoptimized implementation.")

const (
	beginObjectKey byte = 0xFF
	beginArrayKey  byte = 0xFE
)

const VarintCacheSize = 8

// Precompute and cache the first few varints, since these will be used the most.
var varInts = func() [][]byte {
	v := make([][]byte, VarintCacheSize)
	for i, _ := range v {
		v[i] = makeVarInt(uint64(i))
	}
	return v
}()

func makeVarInt(x uint64) (v []byte) {
	v = make([]byte, 9)
	length := uvarint.Encode(v, x)
	return v[:length]
}

func getVarInt(x uint64) []byte {
	if x < VarintCacheSize {
		return varInts[x]
	}
	return makeVarInt(x)
}

func newRootLocation() jsonLocation {
	return jsonLocation{
		key:     []byte{byte(startOfValue)},
		offsets: []int{1},
	}
}

// jsonPathFromKey creates a jsonLocation from a StaticJsonMap key.
func jsonPathFromKey(pathKey []byte) (path jsonLocation) {
	ret := jsonLocation{
		key:     bytes.Clone(pathKey),
		offsets: []int{},
	}
	for i := 1; i < len(pathKey); i = jsonPathElementEnd(pathKey, i) {
		ret.offsets = append(ret.offsets, i)
	}
	ret.offsets = append(ret.offsets, len(pathKey))
	return ret
}

// jsonPathElementEnd returns the offset just past the path element that starts at |key|[|start|].
func jsonPathElementEnd(key []byte, start int) int {
	if key[start] == beginArrayKey && start+1 < len(key) {
		return min(start+1+varIntLength(key[start+1]), len(key))
	}
	i := start + 1
	for i < len(key) && key[i] != beginObjectKey && key[i] != beginArrayKey {
		i++
	}
	return i
}

// toMysqlJsonPath generates the string used by MySQL JSON functions to refer to this JSON path.
func (p jsonLocation) toMysqlJsonPath() string {
	result := make([]byte, 0, len(p.key))
	result = append(result, '$')
	for i := 0; i < len(p.offsets)-1; i++ {
		pathElement := p.getPathElement(i)
		if pathElement.isArrayIndex {
			arrayIndex := pathElement.getArrayIndex()
			result = fmt.Appendf(result, "[%d]", arrayIndex)
		} else {
			result = append(result, '.')
			result = append(result, pathElement.key...)
		}
	}
	return string(result)
}

// MySqlJsonPathFromKey generates the string used by MySQL JSON functions corresponding to the provided path from an indexed JSON doc
func MySqlJsonPathFromKey(pathKey []byte) string {
	return jsonPathFromKey(pathKey).toMysqlJsonPath()
}

// varIntLength returns the length of a SQLite4 varint in bytes, given the contents of the first byte.
// (https://sqlite.org/src4/doc/trunk/www/varint.wiki)
func varIntLength(firstByte byte) int {
	if firstByte <= 240 {
		return 1
	}
	if firstByte <= 248 {
		return 2
	}
	return int(firstByte - 246)
}

func isUnsupportedJsonPathKey(key []byte) bool {
	if bytes.Equal(key, []byte("*")) {
		return true
	}
	if bytes.Equal(key, []byte("**")) {
		return true
	}
	return false
}

func isUnsupportedJsonArrayIndex(index []byte) bool {
	if bytes.Equal(index, []byte("*")) {
		return true
	}
	if bytes.Equal(index, []byte("last")) {
		return true
	}
	return false
}

func errorIfNotSupportedLocation(key []byte) error {
	if jsonPathType(key[0]) > jsonPathTypeNumElements {
		return unknownLocationKeyError
	}
	return nil
}

type lexState int

const (
	lexStatePath             lexState = 1
	lexStateIdx              lexState = 2
	lexStateKey              lexState = 3
	lexStateQuotedKey        lexState = 4
	lexStateEscapedQuotedKey lexState = 5
)

func escapeKey(key []byte) []byte {
	return bytes.Replace(key, []byte(`"`), []byte(`\"`), -1)
}

func unescapeKey(key []byte) []byte {
	return bytes.Replace(key, []byte(`\"`), []byte(`"`), -1)
}

// compareJsonObjectKeys orders object keys, in the form they take in indexed documents, by the text they encode. The
// document writer sorts keys by their text, so their escaped form can order differently: "a\n" precedes "a\"".
func compareJsonObjectKeys(left, right []byte) int {
	if bytes.IndexByte(left, '\\') < 0 && bytes.IndexByte(right, '\\') < 0 {
		return bytes.Compare(left, right)
	}
	l, r := jsonKeyDecoder{src: left}, jsonKeyDecoder{src: right}
	for {
		lb, lok := l.next()
		rb, rok := r.next()
		if !lok || !rok {
			return cmp.Compare(boolToInt(lok), boolToInt(rok))
		}
		if lb != rb {
			return cmp.Compare(lb, rb)
		}
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// jsonKeyDecoder yields the bytes of the text that an escaped object key encodes. A malformed escape yields its
// backslash as is.
type jsonKeyDecoder struct {
	src     []byte
	decoded [utf8.UTFMax]byte
	runeIdx int
	runeLen int
}

func (d *jsonKeyDecoder) next() (byte, bool) {
	if d.runeIdx < d.runeLen {
		d.runeIdx++
		return d.decoded[d.runeIdx-1], true
	}
	if len(d.src) == 0 {
		return 0, false
	}
	c := d.src[0]
	if c != '\\' || len(d.src) < 2 {
		d.src = d.src[1:]
		return c, true
	}
	switch d.src[1] {
	case '"', '\\', '/':
		c = d.src[1]
	case 'b':
		c = '\b'
	case 'f':
		c = '\f'
	case 'n':
		c = '\n'
	case 'r':
		c = '\r'
	case 't':
		c = '\t'
	case 'u':
		r, n := decodeJsonUnicodeEscape(d.src)
		if n == 0 {
			d.src = d.src[1:]
			return '\\', true
		}
		d.src = d.src[n:]
		d.runeLen = utf8.EncodeRune(d.decoded[:], r)
		d.runeIdx = 1
		return d.decoded[0], true
	default:
		d.src = d.src[1:]
		return '\\', true
	}
	d.src = d.src[2:]
	return c, true
}

// decodeJsonUnicodeEscape decodes the \uXXXX escape, or surrogate pair of them, at the start of |src|. It returns the
// number of bytes decoded, or 0 if the escape is malformed. A lone surrogate decodes to utf8.RuneError.
func decodeJsonUnicodeEscape(src []byte) (rune, int) {
	r, ok := parseJsonHex4(src)
	if !ok {
		return 0, 0
	}
	if utf16.IsSurrogate(r) {
		if low, ok := parseJsonHex4(src[6:]); ok {
			if pair := utf16.DecodeRune(r, low); pair != utf8.RuneError {
				return pair, 12
			}
		}
		return utf8.RuneError, 6
	}
	return r, 6
}

func parseJsonHex4(src []byte) (rune, bool) {
	if len(src) < 6 || src[0] != '\\' || src[1] != 'u' {
		return 0, false
	}
	var r rune
	for _, c := range src[2:6] {
		switch {
		case '0' <= c && c <= '9':
			c -= '0'
		case 'a' <= c && c <= 'f':
			c -= 'a' - 10
		case 'A' <= c && c <= 'F':
			c -= 'A' - 10
		default:
			return 0, false
		}
		r = r<<4 | rune(c)
	}
	return r, true
}

// IsJsonKeyPrefix computes whether one key encodes a json location that is a prefix of another.
// Example: $.a is a prefix of $.a.b, but not $.aa
func IsJsonKeyPrefix(path, prefix []byte) bool {
	return bytes.HasPrefix(path, prefix) && (path[len(prefix)] == beginArrayKey || path[len(prefix)] == beginObjectKey)
}

// CompareJsonDiffKeys compares two keys produced by JsonDiffer (a leading type byte followed by a sequence of path elements)
// in the order that JsonDiffer emits them: element by element, rather than byte by byte. A plain byte comparison
// disagrees with the emission order when one object key is a prefix of another, because the 0xFF separator that follows
// the shorter key sorts after any UTF-8 byte: "$.a.q" is emitted before "$.ab", but bytes.Compare orders it after.
// IndexedJsonDiffer walks documents in the order given by compareJsonLocations, so the two orders must agree.
func CompareJsonDiffKeys(left, right []byte) (int, error) {
	if err := checkJsonDiffKey(left); err != nil {
		return 0, err
	}
	if err := checkJsonDiffKey(right); err != nil {
		return 0, err
	}
	l, r := 0, 0
	for l < len(left) && r < len(right) {
		lEnd, rEnd := jsonPathElementEnd(left, l), jsonPathElementEnd(right, r)
		if c := compareJsonDiffKeyElements(left[l:lEnd], right[r:rEnd]); c != 0 {
			return c, nil
		}
		l, r = lEnd, rEnd
	}
	return cmp.Compare(len(left)-l, len(right)-r), nil
}

func compareJsonDiffKeyElements(left, right []byte) int {
	if left[0] == beginObjectKey && right[0] == beginObjectKey {
		return compareJsonObjectKeys(left[1:], right[1:])
	}
	return bytes.Compare(left, right)
}

var invalidJsonDiffKeyError = errors.New("invalid JSON diff key")

// checkJsonDiffKey returns an error unless |key| points to the start of a value, as every JsonDiffer key does.
func checkJsonDiffKey(key []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: the key is empty", invalidJsonDiffKeyError)
	}
	if jsonPathType(key[0]) != startOfValue {
		return fmt.Errorf("%w: %s does not point to the start of a value", invalidJsonDiffKeyError, MySqlJsonPathFromKey(key))
	}
	return nil
}

// JsonKeyParent returns a key describing the object or array that contains the value at |key|, and whether it is an
// array. The document root has no parent, so for it the result is nil.
func JsonKeyParent(key []byte) (parent []byte, parentIsArray bool) {
	lastElementStart := 0
	for i := 0; i < len(key); i = jsonPathElementEnd(key, i) {
		lastElementStart = i
	}
	if lastElementStart == 0 {
		return nil, false
	}
	return key[:lastElementStart], key[lastElementStart] == beginArrayKey
}

func JsonKeysModifySameArray(leftKey, rightKey []byte) bool {
	i := 0
	for i < len(leftKey) && i < len(rightKey) && leftKey[i] == rightKey[i] {
		if leftKey[i] == beginArrayKey {
			return true
		}
		i++
	}
	return false
}

func jsonPathElementsFromMySQLJsonPath(pathBytes []byte) (jsonLocation, error) {
	location := newRootLocation()
	state := lexStatePath
	// Start of the token.
	tok := 0
	// Current index into |pathBytes|.
	if len(pathBytes) == 0 || pathBytes[0] != '$' {
		return jsonLocation{}, fmt.Errorf("Invalid JSON path expression. Path must start with '$', but received: '%s'", pathBytes)
	}
	i := 1
	for i < len(pathBytes) {
		switch state {
		case lexStatePath:
			if pathBytes[i] == '[' {
				i += 1
				tok = i
				state = lexStateIdx
			} else if pathBytes[i] == '.' {
				i += 1
				tok = i
				state = lexStateKey
			} else {
				return jsonLocation{}, fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character %v of %s", i, string(pathBytes))
			}
		case lexStateIdx:
			if pathBytes[i] != byte(']') {
				i += 1
			} else {
				indexBytes := pathBytes[tok:i]
				if isUnsupportedJsonArrayIndex(indexBytes) {
					return jsonLocation{}, unsupportedPathError
				}
				conv, err := strconv.Atoi(string(pathBytes[tok:i]))
				if err != nil {
					return jsonLocation{}, fmt.Errorf("Invalid JSON path expression. Expected array index name after '[' at character %v of %s", i, string(pathBytes))
				}
				i++
				location.appendArrayIndex(uint64(conv))
				state = lexStatePath
			}
		case lexStateKey:
			if pathBytes[i] == '"' {
				tok = i // Point tok to the opening quote
				state = lexStateQuotedKey
				i += 1
			} else if pathBytes[i] == '.' || pathBytes[i] == '[' {
				if tok == i {
					// This could be a .[*] expression. Let the original implementation take a stab at it.
					return jsonLocation{}, unsupportedPathError
				}
				if isUnsupportedJsonPathKey(pathBytes[tok:i]) {
					return jsonLocation{}, unsupportedPathError
				}
				location.appendObjectKey(pathBytes[tok:i])
				state = lexStatePath
			} else {
				i += 1
			}
		case lexStateQuotedKey:
			if pathBytes[i] == '"' {
				if tok+1 == i {
					return jsonLocation{}, fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character %v of %s", i, string(pathBytes))
				}
				pathKey := unescapeKey(pathBytes[tok+1 : i])
				if isUnsupportedJsonPathKey(pathKey) {
					return jsonLocation{}, unsupportedPathError
				}
				location.appendObjectKey(pathKey)
				state = lexStatePath
				i += 1
			} else if pathBytes[i] == '\\' {
				state = lexStateEscapedQuotedKey
				i += 1
			} else {
				i += 1
			}
		case lexStateEscapedQuotedKey:
			state = lexStateQuotedKey
			i += 1
		}
	}
	if state == lexStateKey {
		if tok == i {
			return jsonLocation{}, fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character %v of %s", i, string(pathBytes))
		}
		if isUnsupportedJsonPathKey(pathBytes[tok:i]) {
			return jsonLocation{}, unsupportedPathError
		}
		location.appendObjectKey(pathBytes[tok:i])
		state = lexStatePath
	}
	if state != lexStatePath {
		return jsonLocation{}, fmt.Errorf("invalid JSON path expression %s", string(pathBytes))
	}
	return location, nil
}

func (p *jsonLocation) appendObjectKey(key []byte) {
	p.key = p.key.appendObjectKey(key)
	p.offsets = append(p.offsets, len(p.key))
}

func (p *jsonLocation) appendArrayIndex(idx uint64) {
	p.key = p.key.appendArrayIndexU64(idx)
	p.offsets = append(p.offsets, len(p.key))
}

func (p *jsonLocation) appendEncodedArrayIndex(idx []byte) {
	p.key = append(append(p.key, beginArrayKey), idx...)
	p.offsets = append(p.offsets, len(p.key))
}

func (p *jsonLocation) pop() {
	lastOffset := p.offsets[len(p.offsets)-2]
	p.offsets = p.offsets[:len(p.offsets)-1]
	p.key = p.key[:lastOffset]
}

func (p *jsonLocation) setScannerState(s jsonPathType) {
	p.key[0] = byte(s)
}

func (p *jsonLocation) getScannerState() jsonPathType {
	return jsonPathType(p.key[0])
}

func (p jsonLocation) IsMiddleOfString() bool {
	return p.getScannerState() == middleOfStringValue
}

type jsonPathElement struct {
	key          []byte
	isArrayIndex bool
}

func (e jsonPathElement) getArrayIndex() uint64 {
	arrayIndex, _ := uvarint.Uvarint(e.key)
	return arrayIndex
}

func (p *jsonLocation) getPathElement(i int) (result jsonPathElement) {
	start := p.offsets[i]
	end := p.offsets[i+1]
	result.key = p.key[start+1 : end]
	result.isArrayIndex = p.key[start] == beginArrayKey
	return result
}

func (p *jsonLocation) size() int {
	return len(p.offsets) - 1
}

func (p *jsonLocation) getLastPathElement() (result jsonPathElement) {
	state := p.getScannerState()
	if state == arrayInitialElement {
		return jsonPathElement{nil, true}
	}
	if state == objectInitialElement {
		return jsonPathElement{nil, false}
	}
	return p.getPathElement(p.size() - 1)
}

func (p *jsonLocation) Clone() jsonLocation {
	return jsonLocation{
		key:     bytes.Clone(p.key),
		offsets: slices.Clone(p.offsets),
	}
}

// compareJsonLocations creates an ordering on locations by determining which one would come first in a normalized JSON
// document where all keys are sorted lexographically.
func compareJsonLocations(left, right jsonLocation) (int, error) {
	minLength := min(left.size(), right.size())
	for i := 0; i < minLength; i++ {
		leftPathElement := left.getPathElement(i)
		rightPathElement := right.getPathElement(i)
		var c int
		if leftPathElement.isArrayIndex || rightPathElement.isArrayIndex {
			c = bytes.Compare(leftPathElement.key, rightPathElement.key)
		} else {
			c = compareJsonObjectKeys(leftPathElement.key, rightPathElement.key)
		}
		if c < 0 {
			return -1, nil
		}
		if c > 0 {
			return 1, nil
		}
	}
	if left.size() < right.size() {
		// left is a parent of right
		// there's a special case here: the user may be trying to treat a scalar or object as an array, which causes
		// it to get implicitly wrapped in an array. In order for the cursor to return the correct location for
		// reading/modification, for any object b, b[N] must compare less than the initial element location of b.
		if right.size() == left.size()+1 {
			if left.getScannerState() == objectInitialElement {
				rightIsArray := right.getLastPathElement().isArrayIndex
				if rightIsArray {
					return 1, nil
				}
			}
		}
		if left.getScannerState() != endOfValue {
			return -1, nil
		}
		return 1, nil
	}
	if left.size() > right.size() {
		// right is a parent of left
		// there's a special case here: the user may be trying to treat a scalar or object as an array, which causes
		// it to get implicitly wrapped in an array. In order for the cursor to return the correct location for
		// reading/modification, for any object b, b[N] must compare less than the initial element location of b.
		if left.size() == right.size()+1 {
			if right.getScannerState() == objectInitialElement {
				leftIsArray := left.getLastPathElement().isArrayIndex
				if leftIsArray {
					return -1, nil
				}
			}
		}

		if right.getScannerState() != endOfValue {
			return 1, nil
		}
		return -1, nil
	}
	// left and right have the exact same key elements
	return compareJsonPathTypes(left.getScannerState(), right.getScannerState())

}

type jsonLocationOrdering struct {
	err error // store errors created during comparisons
}

var _ Ordering[jsonLocationKey] = &jsonLocationOrdering{}

func (o *jsonLocationOrdering) Compare(ctx context.Context, left, right jsonLocationKey) (int, error) {
	// A JSON document that fits entirely in a single chunk has no keys,
	if len(left) == 0 && len(right) == 0 {
		return 0, nil
	} else if len(left) == 0 {
		return -1, nil
	} else if len(right) == 0 {
		return 1, nil
	}
	leftPath := jsonPathFromKey(left)
	rightPath := jsonPathFromKey(right)
	cmp, err := compareJsonLocations(leftPath, rightPath)
	if err != nil {
		o.err = err
	}
	return cmp, nil
}
