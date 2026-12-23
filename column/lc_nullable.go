package column

import (
	"database/sql"
	"fmt"
	"reflect"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// LowCardinalityNullable for LowCardinality(Nullable(T)) ClickHouse DataTypes
type LowCardinalityNullable[T comparable] struct {
	LowCardinality[T]
}

// NewLowCardinalityNullable return new LowCardinalityNullable for nullable LowCardinality ClickHouse DataTypes
func NewLowCardinalityNullable[T comparable](dictColumn Column[T]) *LowCardinalityNullable[T] {
	return NewLCNullable(dictColumn)
}

// NewLCNullable return new LowCardinalityNullable for nullable LowCardinality ClickHouse DataTypes
func NewLCNullable[T comparable](dictColumn Column[T]) *LowCardinalityNullable[T] {
	var empty T
	dictColumn.Append(empty)
	l := &LowCardinalityNullable[T]{
		LowCardinality: LowCardinality[T]{
			nullable:   true,
			dict:       make(map[T]uint32),
			dictColumn: dictColumn,
			readDict:   []T{empty},
			rtype:      reflect.TypeFor[T](),
		},
	}
	return l
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *LowCardinalityNullable[T]) SetWriteBufferSize(row int) {
	if cap(c.keys) < row {
		c.keys = make([]uint32, 0, row)
	}
	c.dictColumn.SetWriteBufferSize(row)
	c.dictColumn.Reset()
	clear(c.dict)
	var empty T
	c.dictColumn.Append(empty)
	c.readDict = append(c.readDict[:0], empty)
}

// Data get all nullable data in current block as a slice.
//
// NOTE: the return slice only valid in current block, if you want to use it after, you should copy it. or use Read
func (c *LowCardinalityNullable[T]) DataP() []*T {
	result := make([]*T, c.NumRow())
	for i, k := range c.keys {
		if k == 0 {
			result[i] = nil
		} else {
			val := c.readDict[k]
			result[i] = &val
		}
	}
	return result
}

// Read reads all nullable data in current block and append to the input.
func (c *LowCardinalityNullable[T]) ReadP(value []*T) []*T {
	for _, k := range c.keys {
		if k == 0 {
			value = append(value, nil)
		} else {
			val := c.readDict[k]
			value = append(value, &val)
		}
	}
	return value
}

// Row return nullable value of given row
// NOTE: Row number start from zero
func (c *LowCardinalityNullable[T]) RowP(row int) *T {
	if c.keys[row] == 0 {
		return nil
	}
	val := c.readDict[c.keys[row]]
	return &val
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *LowCardinalityNullable[T]) RowAny(row int) any {
	return c.RowP(row)
}

// RowIsNil return true if value of given row is null
// NOTE: Row number start from zero
func (c *LowCardinalityNullable[T]) RowIsNil(row int) bool {
	return c.keys[row] == 0
}

func (c *LowCardinalityNullable[T]) Scan(row int, dest any) error {
	if c.RowIsNil(row) {
		switch d := dest.(type) {
		case *T:
			var zero T
			*d = zero
			return nil
		case **T:
			*d = nil
			return nil
		case *any, sql.Scanner:
			return scanNull(dest)
		}
	}
	switch d := dest.(type) {
	case *T:
		*d = c.Row(row)
		return nil
	case **T:
		*d = c.RowP(row)
		return nil
	case *any:
		*d = c.Row(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.Row(row))
	}
	if ok, err := scanIntoPointer(dest, c.RowIsNil(row), func(d any) error { return c.dictColumn.Scan(int(c.keys[row]), d) }); ok {
		return err
	}
	if c.RowIsNil(row) {
		return scanNullAs(dest, func(d any) error { return c.dictColumn.Scan(0, d) })
	}
	return c.dictColumn.Scan(int(c.keys[row]), dest)
}

// Append value for insert
func (c *LowCardinalityNullable[T]) Append(v T) {
	c.preHookAppend()
	key := c.dictKey(v)
	c.keys = append(c.keys, key+1)
	c.numRow++
}

func (c *LowCardinalityNullable[T]) canAppend(value any) bool {
	switch v := value.(type) {
	case nil:
		return true
	case *T:
		return v == nil || c.dictColumn.canAppend(*v)
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() != reflect.Pointer {
		return c.dictColumn.canAppend(value)
	}
	if rv.IsNil() {
		return c.dictColumn.canAppend(reflect.Zero(rv.Type().Elem()).Interface())
	}
	return c.dictColumn.canAppend(rv.Elem().Interface())
}

func (c *LowCardinalityNullable[T]) AppendAny(value any) error {
	switch v := value.(type) {
	case nil:
		c.AppendNil()

		return nil
	case T:
		c.Append(v)

		return nil
	//nolint:gocritic // to ignore caseOrder
	case *T:
		c.AppendP(v)
		return nil
	}
	if isNilPointer(value) {
		c.AppendNil()
		return nil
	}
	if rv := reflect.ValueOf(value); rv.Kind() == reflect.Pointer {
		value = rv.Elem().Interface()
	}
	if key, err := c.dictKeyAny(value); err == nil {
		c.preHookAppend()
		c.keys = append(c.keys, key+1)
		c.numRow++
		return nil
	}

	return fmt.Errorf("can't convert %T to %T", value, c)
}

// AppendMulti value for insert
func (c *LowCardinalityNullable[T]) AppendMulti(v ...T) {
	c.preHookAppendMulti(len(v))
	for _, v := range v {
		key := c.dictKey(v)
		c.keys = append(c.keys, key+1)
	}

	c.numRow += len(v)
}

// Append nil value for insert
func (c *LowCardinalityNullable[T]) AppendNil() {
	c.preHookAppend()
	c.keys = append(c.keys, 0)
	c.numRow++
}

// AppendP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *LowCardinalityNullable[T]) AppendP(v *T) {
	c.preHookAppend()
	if v == nil {
		c.keys = append(c.keys, 0)
		c.numRow++
		return
	}
	key := c.dictKey(*v)
	c.keys = append(c.keys, key+1)

	c.numRow++
}

// AppendMultiP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *LowCardinalityNullable[T]) AppendMultiP(v ...*T) {
	c.preHookAppendMulti(len(v))
	for _, v := range v {
		if v == nil {
			c.keys = append(c.keys, 0)
			continue
		}
		key := c.dictKey(*v)
		c.keys = append(c.keys, key+1)
	}

	c.numRow += len(v)
}

// Array return a Array type for this column
func (c *LowCardinalityNullable[T]) Array[R interface{ *ArrayNullable[T] }]() R {
	return R(NewArrayNullable[T](c))
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *LowCardinalityNullable[T]) Reset() {
	c.LowCardinality.Reset()
	var empty T
	c.dictColumn.Append(empty)
	c.readDict = append(c.readDict, empty)
}

func elemOfLowCardinalityNullable[T comparable](c *LowCardinalityNullable[T], arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArrayNullable(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *LowCardinalityNullable[T]) FullType() string {
	chType := "LowCardinality(Nullable(" + c.dictColumn.FullType() + "))"
	if len(c.columnHeader.Name) == 0 {
		return chType
	}
	return string(c.columnHeader.Name) + " " + chType
}

func (c *LowCardinalityNullable[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	k := c.keys[row]
	if k == 0 {
		return append(b, "null"...)
	}
	return c.dictColumn.ToJSON(int(k), ignoreDoubleQuotes, b)
}

func (c *LowCardinalityNullable[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexLowCardinality))
	w.Uint8(uint8(helper.BinaryTypeIndexNullable))
	c.dictColumn.writeBinaryDataTo(w)
}
