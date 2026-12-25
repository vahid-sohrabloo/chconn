package column

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

// The parameters of a Dynamic or JSON type that does not say them.
const (
	defaultMaxDynamicPaths = 1024
	defaultMaxDynamicTypes = 32
)

// typeForBinary returns the type of a member column of a Dynamic: the server's
// name for it, whose order the Variants and Enums in it have.
func typeForBinary(col ColumnCore) []byte {
	if t := col.Type(); len(t) > 0 {
		return helper.ServerType(t)
	}
	return helper.ServerType([]byte(col.FullType()))
}

// binaryTypeOf returns the binary encoding of the type of a member column.
func binaryTypeOf(col ColumnCore) ([]byte, error) {
	t := typeForBinary(col)
	if helper.VariantOrderVaries(t) {
		return nil, errVariantOrder(t)
	}
	return appendBinaryType(nil, t)
}

func appendBinaryString[S ~string | ~[]byte](b []byte, s S) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

// typeFits reports whether the server allows a type, given in its binary
// encoding, as the parameter of outer; for a Map, as its key.
func typeFits(outer helper.BinaryTypeIndex, inner []byte) bool {
	in := helper.BinaryTypeIndex(inner[0])
	nullable := in == helper.BinaryTypeIndexNullable ||
		in == helper.BinaryTypeIndexLowCardinality && helper.BinaryTypeIndex(inner[1]) == helper.BinaryTypeIndexNullable
	switch outer {
	case helper.BinaryTypeIndexMap:
		return !nullable
	case helper.BinaryTypeIndexVariant:
		return !nullable && in != helper.BinaryTypeIndexVariant && in != helper.BinaryTypeIndexDynamic
	case helper.BinaryTypeIndexNullable:
		switch in {
		case helper.BinaryTypeIndexArray, helper.BinaryTypeIndexNested, helper.BinaryTypeIndexMap,
			helper.BinaryTypeIndexNullable, helper.BinaryTypeIndexLowCardinality,
			helper.BinaryTypeIndexVariant, helper.BinaryTypeIndexDynamic:
			return false
		case helper.BinaryTypeIndexCustom:
			return helper.IsPoint(inner[2:]) // a Tuple; the others are Arrays
		}
	case helper.BinaryTypeIndexLowCardinality:
		switch in {
		case helper.BinaryTypeIndexNullable:
			return typeFits(outer, inner[1:])
		case helper.BinaryTypeIndexString, helper.BinaryTypeIndexFixedString, helper.BinaryTypeIndexUUID,
			helper.BinaryTypeIndexIPv4, helper.BinaryTypeIndexIPv6, helper.BinaryTypeIndexBool,
			helper.BinaryTypeIndexBFloat16, helper.BinaryTypeIndexTime:
			return true
		}
		return in >= helper.BinaryTypeIndexUInt8 && in <= helper.BinaryTypeIndexDateTimeWithTimezone
	}
	return true
}

func isTimeZone(name []byte) bool {
	if _, err := time.LoadLocation(string(name)); err == nil {
		return len(name) > 0 && string(name) != "Local"
	}
	// Without a time zone database there is nothing to check the name with.
	_, err := time.LoadLocation("Europe/London")
	return err != nil
}

// appendBinaryType appends the type in the server's binary type encoding, as
// sharedReader.readType reads it. A type the server refuses is an error: it
// does not check those in shared data, and cannot read their values.
func appendBinaryType(b, chType []byte) ([]byte, error) {
	return appendNestedType(b, chType, 1)
}

//nolint:gocyclo,funlen
func appendNestedType(b, chType []byte, depth int) ([]byte, error) {
	if depth > sharedMaxDepth {
		return nil, fmt.Errorf("type nesting depth is more than %d", sharedMaxDepth)
	}
	if idx, ok := helper.BinaryTypes[string(chType)]; ok {
		return append(b, byte(idx)), nil
	}
	open := bytes.IndexByte(chType, '(')
	var params []byte
	if open >= 0 {
		params = chType[open+1 : len(chType)-1]
	}
	errType := func() error { return fmt.Errorf("type %s has no binary encoding", chType) }
	number := func(s []byte, least, most uint64) (uint64, error) {
		n, err := strconv.ParseUint(string(bytes.TrimSpace(s)), 10, 32)
		if err != nil || n < least || n > most {
			return 0, errType()
		}
		return n, nil
	}
	switch {
	case helper.IsPoint(chType), helper.IsRing(chType), helper.IsLineString(chType), helper.IsPolygon(chType),
		helper.IsMultiLineString(chType), helper.IsMultiPolygon(chType):
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexCustom)), chType), nil
	case helper.IsDateTimeWithParam(chType):
		zone, _, err := cutQuoted(params)
		if err != nil || !isTimeZone(zone) {
			return nil, errType()
		}
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexDateTimeWithTimezone)), zone), nil
	case helper.IsDateTime64(chType):
		precision, zone, hasZone := bytes.Cut(params, []byte(","))
		p, err := number(precision, 0, 9)
		if err != nil {
			return nil, err
		}
		if !hasZone {
			return append(b, byte(helper.BinaryTypeIndexDateTime64UTC), byte(p)), nil
		}
		name, _, err := cutQuoted(bytes.TrimSpace(zone))
		if err != nil || !isTimeZone(name) {
			return nil, errType()
		}
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexDateTime64WithTimezone), byte(p)), name), nil
	case helper.IsTime64(chType):
		p, err := number(params, 0, 9)
		return append(b, byte(helper.BinaryTypeIndexTime64), byte(p)), err
	case helper.IsFixedString(chType):
		n, err := number(params, 1, 1<<32-1)
		return binary.AppendUvarint(append(b, byte(helper.BinaryTypeIndexFixedString)), n), err
	case helper.IsDecimal(chType):
		precision, scale, _ := bytes.Cut(params, []byte(","))
		p, err := number(precision, 1, 76)
		if err != nil {
			return nil, err
		}
		s, err := number(scale, 0, p)
		if err != nil {
			return nil, err
		}
		idx := helper.BinaryTypeIndexDecimal256
		switch {
		case p <= 9:
			idx = helper.BinaryTypeIndexDecimal32
		case p <= 18:
			idx = helper.BinaryTypeIndexDecimal64
		case p <= 38:
			idx = helper.BinaryTypeIndexDecimal128
		}
		return append(b, byte(idx), byte(p), byte(s)), nil
	case helper.IsEnum8(chType), helper.IsEnum16(chType):
		return appendBinaryEnum(b, params, helper.IsEnum16(chType))
	case helper.IsArray(chType):
		return appendNestedType(append(b, byte(helper.BinaryTypeIndexArray)), params, depth+1)
	case helper.IsNullable(chType), helper.IsLowCardinality(chType):
		idx := helper.BinaryTypeIndexNullable
		if helper.IsLowCardinality(chType) {
			idx = helper.BinaryTypeIndexLowCardinality
		}
		inner := len(b) + 1
		b, err := appendNestedType(append(b, byte(idx)), params, depth+1)
		if err == nil && !typeFits(idx, b[inner:]) {
			return nil, errType()
		}
		return b, err
	case helper.IsDynamic(chType):
		n := uint64(defaultMaxDynamicTypes)
		if _, val, ok := bytes.Cut(params, []byte("=")); ok {
			var err error
			if n, err = number(val, 0, maxDynamicTypes); err != nil {
				return nil, err
			}
		}
		return append(b, byte(helper.BinaryTypeIndexDynamic), byte(n)), nil
	case helper.IsJSON(chType):
		return appendBinaryJSONType(b, chType, depth)
	}

	named := false
	var idx helper.BinaryTypeIndex
	switch {
	case helper.IsMap(chType):
		idx = helper.BinaryTypeIndexMap
	case helper.IsVariant(chType):
		idx = helper.BinaryTypeIndexVariant
	case helper.IsTuple(chType):
		idx = helper.BinaryTypeIndexUnnamedTuple
	case helper.IsNested(chType):
		idx = helper.BinaryTypeIndexNested
		named = true
	default:
		return nil, errType()
	}
	elems, err := helper.TypesInParentheses(params)
	if err != nil {
		return nil, err
	}
	isNamed := func(e helper.ColumnData) bool { return len(e.Name) > 0 || e.Quoted }
	if idx == helper.BinaryTypeIndexUnnamedTuple && slices.ContainsFunc(elems, isNamed) {
		idx = helper.BinaryTypeIndexNamedTuple
		named = true
	}
	b = append(b, byte(idx))
	if idx != helper.BinaryTypeIndexMap {
		b = binary.AppendUvarint(b, uint64(len(elems)))
	}
	for i, e := range elems {
		if named {
			if len(e.Name) == 0 || slices.ContainsFunc(elems[:i], func(o helper.ColumnData) bool { return bytes.Equal(o.Name, e.Name) }) {
				return nil, errType()
			}
			b = appendBinaryString(b, e.Name)
		}
		inner := len(b)
		if b, err = appendNestedType(b, e.ChType, depth+1); err != nil {
			return nil, err
		}
		isMapValue := idx == helper.BinaryTypeIndexMap && i > 0
		if !isMapValue && !typeFits(idx, b[inner:]) {
			return nil, errType()
		}
	}
	return b, nil
}

// appendBinaryEnum appends an Enum type whose values are params: 'a' = 1, 'b' = 2.
func appendBinaryEnum(b, params []byte, is16 bool) ([]byte, error) {
	idx, bits := helper.BinaryTypeIndexEnum8, 8
	if is16 {
		idx, bits = helper.BinaryTypeIndexEnum16, 16
	}
	var values []byte
	names, numbers := make(map[string]bool), make(map[int64]bool)
	n := uint64(0)
	for rest := params; len(rest) > 0; n++ {
		name, after, err := cutQuoted(rest)
		if err != nil {
			return nil, err
		}
		val, next, _ := bytes.Cut(after, []byte(","))
		_, val, _ = bytes.Cut(val, []byte("="))
		v, err := strconv.ParseInt(string(bytes.TrimSpace(val)), 10, bits)
		if err != nil {
			return nil, fmt.Errorf("invalid Enum value of %q: %w", name, err)
		}
		if names[string(name)] || numbers[v] {
			return nil, fmt.Errorf("an Enum has %q = %d twice", name, v)
		}
		names[string(name)], numbers[v] = true, true
		values = append(appendBinaryString(values, name), byte(v))
		if is16 {
			values = append(values, byte(v>>8))
		}
		rest = bytes.TrimSpace(next)
	}
	return append(binary.AppendUvarint(append(b, byte(idx)), n), values...), nil
}

// jsonMaxDynamicTypes returns the max_dynamic_types of a JSON type.
func jsonMaxDynamicTypes(chType []byte) (uint64, error) {
	if len(chType) <= helper.LenJSONStr+1 {
		return defaultMaxDynamicTypes, nil
	}
	entries, err := helper.TypesInParentheses(chType[helper.LenJSONStr+1 : len(chType)-1])
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		key, val, isSetting := strings.Cut(string(e.Name)+string(e.ChType), "=")
		if !e.Quoted && isSetting && strings.TrimSpace(key) == "max_dynamic_types" {
			types, err := strconv.ParseUint(strings.TrimSpace(val), 10, 8)
			if err != nil {
				return 0, fmt.Errorf("invalid max_dynamic_types value %q: %w", val, err)
			}
			return types, nil
		}
	}
	return defaultMaxDynamicTypes, nil
}

// appendBinaryJSONType appends a JSON type with its parameters.
func appendBinaryJSONType(b, chType []byte, depth int) ([]byte, error) {
	typed, maxPaths, err := jsonTypedPaths(chType)
	if err != nil {
		return nil, err
	}
	paths := uint64(defaultMaxDynamicPaths)
	types, err := jsonMaxDynamicTypes(chType)
	if err != nil {
		return nil, err
	}
	if maxPaths != nil {
		paths = *maxPaths
	}
	var skip, skipRegexp [][]byte
	if len(chType) > helper.LenJSONStr {
		entries, err := helper.TypesInParentheses(chType[helper.LenJSONStr+1 : len(chType)-1])
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.Quoted {
				continue
			}
			if !helper.IsJSONSkip(e) {
				continue
			}
			if re, ok := bytes.CutPrefix(e.ChType, []byte("REGEXP ")); ok {
				re, _, err = cutQuoted(bytes.TrimSpace(re))
				if err != nil {
					return nil, err
				}
				skipRegexp = append(skipRegexp, re)
				continue
			}
			path := e.ChType
			if len(path) > 0 && path[0] == '`' {
				if path, _, err = cutQuoted(path); err != nil {
					return nil, err
				}
			}
			skip = append(skip, path)
		}
	}
	b = append(b, byte(helper.BinaryTypeIndexJSON), 0)
	b = append(binary.AppendUvarint(b, paths), byte(types))
	b = binary.AppendUvarint(b, uint64(len(typed)))
	for _, t := range typed {
		b = appendBinaryString(b, t.Name)
		if b, err = appendNestedType(b, t.ChType, depth+1); err != nil {
			return nil, err
		}
	}
	for _, paths := range [][][]byte{skip, skipRegexp} {
		b = binary.AppendUvarint(b, uint64(len(paths)))
		for _, p := range paths {
			b = appendBinaryString(b, p)
		}
	}
	return b, nil
}

// cutQuoted reads the string s starts with, in the quotes and escapes the
// server writes in a type, and returns what follows it too.
func cutQuoted(s []byte) (val, after []byte, err error) {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case s[0]:
			return val, s[i+1:], nil
		case '\\':
			i++
			if i == len(s) {
				break
			}
			c := s[i]
			if at := strings.IndexByte("bfnrt0", c); at >= 0 {
				c = "\b\f\n\r\t\x00"[at]
			}
			val = append(val, c)
		default:
			val = append(val, s[i])
		}
	}
	return nil, nil, fmt.Errorf("no quoted string in %q", s)
}

// The appendRowBinary methods append a value in the server's binary (RowBinary)
// encoding, as sharedReader.readValue reads it.

func (c *Base[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	start := len(b)
	b = append(b, helper.ConvertToByte(c.values[row:row+1], c.size)...)
	toLittleEndian[T](b[start:])
	return b, nil
}

func (c *StringBase[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendBinaryString(b, c.rowBytes(row)), nil
}

func (c *FixedString) appendRowBinary(b []byte, row int) ([]byte, error) {
	return append(b, c.rowBytes(row)...), nil
}

func (c *Nothing) appendRowBinary(b []byte, _ int) ([]byte, error) {
	return b, nil
}

func appendNullableRowBinary(b []byte, row int, isNil bool, data ColumnCore) ([]byte, error) {
	if isNil {
		return append(b, 1), nil
	}
	return data.appendRowBinary(append(b, 0), row)
}

func (c *BaseNullable[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, row, c.RowIsNil(row), c.dataColumn)
}

func (c *DateNullable[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, row, c.RowIsNil(row), c.dataColumn)
}

func (c *StringNullable[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, row, c.RowIsNil(row), c.dataColumn)
}

func (c *FixedStringNullable) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, row, c.RowIsNil(row), c.dataColumn)
}

func (c *NothingNullable) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, row, true, c.dataColumn)
}

func (c *LowCardinality[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return c.dictColumn.appendRowBinary(b, int(c.keys[row]))
}

func (c *LowCardinalityNullable[T]) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendNullableRowBinary(b, int(c.keys[row]), c.keys[row] == 0, c.dictColumn)
}

// appendRangeRowBinary appends the row of an Array or Map: its length, then
// the values of each of its elements.
func appendRangeRowBinary(b []byte, offsets []uint64, row int, cols ...ColumnCore) ([]byte, error) {
	start, end := uint64(0), offsets[row]
	if row > 0 {
		start = offsets[row-1]
	}
	b = binary.AppendUvarint(b, end-start)
	var err error
	for i := start; i < end; i++ {
		for _, col := range cols {
			if b, err = col.appendRowBinary(b, int(i)); err != nil {
				return nil, err
			}
		}
	}
	return b, nil
}

func (c *ArrayBase) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendRangeRowBinary(b, c.offsetColumn.values, row, c.dataColumn)
}

func (c *MapBase) appendRowBinary(b []byte, row int) ([]byte, error) {
	return appendRangeRowBinary(b, c.offsetColumn.values, row, c.keyColumn, c.valueColumn)
}

func (c *Tuple) appendRowBinary(b []byte, row int) ([]byte, error) {
	var err error
	for _, col := range c.columns {
		if b, err = col.appendRowBinary(b, row); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (c *Variant) appendRowBinary(b []byte, row int) ([]byte, error) {
	d := c.discriminators.Row(row)
	b = append(b, d)
	if d == 255 {
		return b, nil
	}
	return c.columns[d].appendRowBinary(b, c.discriminatorsIndexPos[row])
}

// member returns the column that holds the value of a row, and its row there;
// nil for a NULL.
func (c *Dynamic) member(row int) (col ColumnCore, colRow int) {
	if c.withDynamicColumn && !c.readMode {
		return c.appendedRow(row)
	}
	d := c.variant.discriminators.Row(row)
	if d == 255 {
		return nil, 0
	}
	return c.variant.columns[d], c.variant.discriminatorsIndexPos[row]
}

func (c *Dynamic) appendRowBinary(b []byte, row int) ([]byte, error) {
	if c.RowIsNil(row) {
		return append(b, byte(helper.BinaryTypeIndexNothing)), nil
	}
	return c.appendShared(b, row, make(map[ColumnCore][]byte, 1))
}

// appendShared appends the value of a row as the server keeps it in shared
// data: its binary type, then the value; nothing for a NULL. types holds the
// binary types of the columns seen so far.
func (c *Dynamic) appendShared(b []byte, row int, types map[ColumnCore][]byte) ([]byte, error) {
	col, colRow := c.member(row)
	if col == nil {
		return b, nil
	}
	if s, ok := col.(*SharedVariant); ok {
		// Passed on unchecked: a Variant inside has the order of the server it is
		// from, and another version may read its value as of another type.
		return append(b, s.rowBytes(colRow)...), nil
	}
	t, ok := types[col]
	if !ok {
		var err error
		if t, err = binaryTypeOf(col); err != nil {
			return nil, err
		}
		types[col] = t
	}
	return col.appendRowBinary(append(b, t...), colRow)
}

// checkShared returns an error when sharedReader has a limit that data is past:
// the row's value as appendShared made it with types. A value that was read
// from shared data stays as it is.
func (c *Dynamic) checkShared(data []byte, row int, types map[ColumnCore][]byte) error {
	col, _ := c.member(row)
	t, ok := types[col]
	// Only elements of no bytes (Nothing), types in the value (of a Dynamic or
	// JSON), or very many elements can be past one.
	if !ok || len(data) < sharedMaxEmptyElements/sharedMaxDepth && !bytes.ContainsAny(t, "\x00\x2b\x30") {
		return nil
	}
	r := newSharedReader(data, nil, nil)
	if vt, err := r.readType(1); err == nil {
		_ = r.skipValue(&vt)
	}
	return r.limitErr
}

// skipValue is readValue without making the value: it only spends from the
// budget.
func (r *sharedReader) skipValue(t *sharedType) error {
	if err := r.spend(); err != nil {
		return err
	}
	if n := t.fixedSize(); n > 0 {
		_, err := r.take(n)
		return err
	}
	switch t.idx {
	case helper.BinaryTypeIndexString:
		_, err := r.bytes()
		return err
	case helper.BinaryTypeIndexArray, helper.BinaryTypeIndexMap:
		return r.skipList(t.elems)
	case helper.BinaryTypeIndexUnnamedTuple, helper.BinaryTypeIndexNamedTuple:
		return r.skipValues(t.elems)
	case helper.BinaryTypeIndexNullable:
		if isNull, err := r.u8(); err != nil || isNull != 0 {
			return err
		}
		return r.skipValue(&t.elems[0])
	case helper.BinaryTypeIndexLowCardinality:
		return r.skipValue(&t.elems[0])
	case helper.BinaryTypeIndexVariant:
		d, err := r.u8()
		if err != nil || int(d) >= len(t.elems) {
			return err // 255 is NULL
		}
		return r.skipValue(&t.elems[d])
	case helper.BinaryTypeIndexJSON:
		return r.eachJSONPath(t, func(_ string, t *sharedType) error { return r.skipValue(t) })
	case helper.BinaryTypeIndexDynamic:
		return r.dynamicValue(r.skipValue)
	}
	return nil
}

// skipList skips an Array or Map: a count, then the elems of each element.
func (r *sharedReader) skipList(elems []sharedType) error {
	n, err := r.count(elems...)
	if err != nil {
		return err
	}
	if size := elems[0].fixedSize(); size > 0 && len(elems) == 1 && n <= len(r.data)/size {
		r.budget -= n // count checked it
		_, err := r.take(n * size)
		return err
	}
	for range n {
		if err := r.skipValues(elems); err != nil {
			return err
		}
	}
	return nil
}

func (r *sharedReader) skipValues(types []sharedType) error {
	for i := range types {
		if err := r.skipValue(&types[i]); err != nil {
			return err
		}
	}
	return nil
}

// appendRowBinary appends the paths in the server's order: typed, dynamic, shared.
func (c *JSON) appendRowBinary(b []byte, row int) ([]byte, error) {
	if c.isStringSerialization() {
		return nil, fmt.Errorf("json: a JSON string has no binary encoding")
	}
	n := len(c.typedPaths) + c.sharedPathCount(row)
	for _, col := range c.dynamicColumns {
		if !col.RowIsNil(row) {
			n++
		}
	}
	b = binary.AppendUvarint(b, uint64(n))
	var err error
	for i, col := range c.typedColumns {
		if b, err = col.appendRowBinary(appendBinaryString(b, c.typedPaths[i]), row); err != nil {
			return nil, fmt.Errorf("json: path %q: %w", c.typedPaths[i], err)
		}
	}
	for i, col := range c.dynamicColumns {
		if col.RowIsNil(row) {
			continue
		}
		if b, err = col.appendRowBinary(appendBinaryString(b, c.dynamicPaths[i]), row); err != nil {
			return nil, fmt.Errorf("json: path %q: %w", c.dynamicPaths[i], err)
		}
	}
	for path, value := range c.sharedPaths(row) {
		b = append(appendBinaryString(b, path), value...)
	}
	return b, nil
}
