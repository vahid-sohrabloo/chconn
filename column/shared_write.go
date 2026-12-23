package column

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

// The parameters of a Dynamic or JSON type that does not say them.
const (
	defaultMaxDynamicPaths = 1024
	defaultMaxDynamicTypes = 32
)

// typeForBinary returns the type of a member column of a Dynamic: the server's
// own name for it when the column was read.
func typeForBinary(col ColumnCore) []byte {
	if t := col.Type(); len(t) > 0 {
		return t
	}
	return []byte(col.FullType())
}

func appendBinaryString[S ~string | ~[]byte](b []byte, s S) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

// appendBinaryType appends the type in the server's binary type encoding, as
// sharedReader.readType reads it.
//
//nolint:gocyclo,funlen
func appendBinaryType(b, chType []byte) ([]byte, error) {
	if idx, ok := helper.BinaryTypes[string(chType)]; ok {
		return append(b, byte(idx)), nil
	}
	open := bytes.IndexByte(chType, '(')
	var params []byte
	if open >= 0 {
		params = chType[open+1 : len(chType)-1]
	}
	errType := func() error { return fmt.Errorf("type %s has no binary encoding", chType) }
	number := func(s []byte, limit uint64) (uint64, error) {
		n, err := strconv.ParseUint(string(bytes.TrimSpace(s)), 10, 32)
		if err != nil || n > limit {
			return 0, errType()
		}
		return n, nil
	}
	switch {
	case helper.IsPoint(chType), helper.IsRing(chType), helper.IsPolygon(chType), helper.IsMultiPolygon(chType):
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexCustom)), chType), nil
	case helper.IsDateTimeWithParam(chType):
		zone, _, err := cutQuoted(params)
		if err != nil {
			return nil, errType()
		}
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexDateTimeWithTimezone)), zone), nil
	case helper.IsDateTime64(chType):
		precision, zone, hasZone := bytes.Cut(params, []byte(","))
		p, err := number(precision, 9)
		if err != nil {
			return nil, err
		}
		if !hasZone {
			return append(b, byte(helper.BinaryTypeIndexDateTime64UTC), byte(p)), nil
		}
		name, _, err := cutQuoted(bytes.TrimSpace(zone))
		if err != nil {
			return nil, errType()
		}
		return appendBinaryString(append(b, byte(helper.BinaryTypeIndexDateTime64WithTimezone), byte(p)), name), nil
	case helper.IsTime64(chType):
		p, err := number(params, 9)
		return append(b, byte(helper.BinaryTypeIndexTime64), byte(p)), err
	case helper.IsFixedString(chType):
		n, err := number(params, 1<<32-1)
		return binary.AppendUvarint(append(b, byte(helper.BinaryTypeIndexFixedString)), n), err
	case helper.IsDecimal(chType):
		precision, scale, _ := bytes.Cut(params, []byte(","))
		p, err := number(precision, 76)
		if err != nil {
			return nil, err
		}
		s, err := number(scale, p)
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
		return appendBinaryType(append(b, byte(helper.BinaryTypeIndexArray)), params)
	case helper.IsNullable(chType):
		return appendBinaryType(append(b, byte(helper.BinaryTypeIndexNullable)), params)
	case helper.IsLowCardinality(chType):
		return appendBinaryType(append(b, byte(helper.BinaryTypeIndexLowCardinality)), params)
	case helper.IsDynamic(chType):
		n := uint64(defaultMaxDynamicTypes)
		if _, val, ok := bytes.Cut(params, []byte("=")); ok {
			var err error
			if n, err = number(val, maxDynamicTypes); err != nil {
				return nil, err
			}
		}
		return append(b, byte(helper.BinaryTypeIndexDynamic), byte(n)), nil
	case helper.IsJSON(chType):
		return appendBinaryJSONType(b, chType)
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
	if idx == helper.BinaryTypeIndexUnnamedTuple && len(elems) > 0 && (len(elems[0].Name) > 0 || elems[0].Quoted) {
		idx = helper.BinaryTypeIndexNamedTuple
		named = true
	}
	b = append(b, byte(idx))
	if idx != helper.BinaryTypeIndexMap {
		b = binary.AppendUvarint(b, uint64(len(elems)))
	}
	for _, e := range elems {
		if named {
			b = appendBinaryString(b, e.Name)
		}
		if b, err = appendBinaryType(b, e.ChType); err != nil {
			return nil, err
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
		values = append(appendBinaryString(values, name), byte(v))
		if is16 {
			values = append(values, byte(v>>8))
		}
		rest = bytes.TrimSpace(next)
	}
	return append(binary.AppendUvarint(append(b, byte(idx)), n), values...), nil
}

// appendBinaryJSONType appends a JSON type with its parameters.
func appendBinaryJSONType(b, chType []byte) ([]byte, error) {
	typed, maxPaths, err := jsonTypedPaths(chType)
	if err != nil {
		return nil, err
	}
	paths, types := uint64(defaultMaxDynamicPaths), uint64(defaultMaxDynamicTypes)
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
			key, val, isSetting := strings.Cut(string(e.Name)+string(e.ChType), "=")
			if isSetting && strings.TrimSpace(key) == "max_dynamic_types" {
				if types, err = strconv.ParseUint(strings.TrimSpace(val), 10, 8); err != nil {
					return nil, fmt.Errorf("invalid max_dynamic_types value %q: %w", val, err)
				}
			}
			if string(e.Name) != "SKIP" {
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
		if b, err = appendBinaryType(b, t.ChType); err != nil {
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
	toLittleEndian(b[start:])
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
		return append(b, s.rowBytes(colRow)...), nil
	}
	t, ok := types[col]
	if !ok {
		var err error
		if t, err = appendBinaryType(nil, typeForBinary(col)); err != nil {
			return nil, err
		}
		types[col] = t
	}
	return col.appendRowBinary(append(b, t...), colRow)
}

// checkBinaryTypes returns an error when a value is of a type that has no
// binary encoding.
func (c *Dynamic) checkBinaryTypes() error {
	seen := make(map[ColumnCore]bool)
	for row := range c.NumRow() {
		col, _ := c.member(row)
		if _, ok := col.(*SharedVariant); ok || col == nil || seen[col] {
			continue
		}
		seen[col] = true
		if _, err := appendBinaryType(nil, typeForBinary(col)); err != nil {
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
