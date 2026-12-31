package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"unsafe"
)

// Array is a column of Array(T) ClickHouse data type
type Array[T any] struct {
	ArrayBase
	rtype reflect.Type
	// items is dataColumn.
	items innerColumn[T]
}

// NewArray create a new array column of Array(T) ClickHouse data type
func NewArray[T any](dataColumn Column[T]) *Array[T] {
	rtype := reflect.TypeFor[T]()
	a := &Array[T]{
		rtype: rtype,
		items: newInnerColumn[T](dataColumn),
		ArrayBase: ArrayBase{
			dataColumn:      dataColumn,
			decimalItems:    decimalItemsOf(dataColumn),
			offsetColumn:    New[uint64](),
			arrayChconnType: "column.Array[" + rtype.String() + "]",
		},
	}
	return a
}

// Data get all the data in current block as a slice.
func (c *Array[T]) Data() [][]T {
	values := make([][]T, c.offsetColumn.numRow)
	offsets := c.Offsets()
	var lastOffset uint64
	columnData := c.items.col.Data()
	for i, offset := range offsets {
		val := make([]T, offset-lastOffset)
		copy(val, columnData[lastOffset:offset])
		values[i] = val
		lastOffset = offset
	}
	return values
}

// Read reads all the data in current block and append to the input.
func (c *Array[T]) Read(value [][]T) [][]T {
	offsets := c.Offsets()
	var lastOffset uint64
	columnData := c.items.col.Data()
	for _, offset := range offsets {
		val := make([]T, offset-lastOffset)
		copy(val, columnData[lastOffset:offset])
		value = append(value, val)
		lastOffset = offset
	}
	return value
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Array[T]) Row(row int) []T {
	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	var val []T
	offset := c.offsetColumn.Row(row)
	if offset > lastOffset {
		val = make([]T, 0, offset-lastOffset)
	}
	dataColumn := c.items.col
	for i := lastOffset; i < offset; i++ {
		val = append(val, dataColumn.Row(int(i)))
	}
	return val
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *Array[T]) RowAny(row int) any {
	if list, ok := c.decimalList(row, false); ok {
		return list
	}
	return c.Row(row)
}

func (c *Array[T]) Scan(row int, dest any) error {
	switch d := dest.(type) {
	case *[]T:
		*d = c.Row(row)
		if c.items.nulls != nil {
			c.clearItems(unsafe.Pointer(d), row, c.items.nulls, unsafe.Sizeof((*d)[0]))
		}
		return nil
	case *any:
		if list, ok := c.decimalList(row, false); ok {
			*d = list
			return nil
		}
		*d = c.scanRow(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.scanRow(row))
	}

	if c.rtype.String() == "column.NothingData" {
		return nil
	}

	if err := c.ScanValue(row, reflect.ValueOf(dest)); err == nil {
		return nil
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "*[]" + c.rtype.String(),
	}
}

// scanRow is Row, with the zero value for a NULL.
func (c *Array[T]) scanRow(row int) []T {
	v := c.Row(row)
	if c.items.nulls != nil {
		c.clearItems(unsafe.Pointer(&v), row, c.items.nulls, unsafe.Sizeof(v[0]))
	}
	return v
}

// Append value for insert
func (c *Array[T]) Append(v []T) {
	if c.canRefuse() {
		keepAppendErr(&c.column, c.tryAppend(v))
		return
	}
	c.AppendLen(len(v))
	c.items.col.AppendMulti(v...)
}

func (c *Array[T]) canAppend(value any) bool {
	if v, ok := value.([]T); ok {
		if len(v) == 0 {
			// No element to check; an interface's zero value is nil, which
			// says nothing about the elements it could hold.
			return canAppendZero(c.dataColumn, c.rtype)
		}
		// Elements of a concrete type are alike; ones that hold an
		// interface may differ, and so may the structs of a typed tuple.
		if !holdsSizes(c.dataColumn) && !holdsInterface(c.rtype) {
			return c.dataColumn.canAppend(v[0])
		}
		for _, e := range v {
			if !c.dataColumn.canAppend(e) {
				return false
			}
		}
		return true
	}
	return c.ArrayBase.canAppend(value)
}

// appendsExactly reports a slice of the column's own element type that its
// element column accepts: a FixedString element has Go type string but takes
// no Go string.
// holdsInterface reports whether values of t can hold values of different
// types: t is an interface, or a slice, array, pointer or map of one.
func holdsInterface(t reflect.Type) bool {
	return holdsInterfaceIn(t, nil)
}

// holdsInterfaceIn is holdsInterface for a type in the named types outer, as only
// those can hold themselves.
func holdsInterfaceIn(t reflect.Type, outer []reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Slice, reflect.Array, reflect.Pointer, reflect.Map:
	default:
		return false
	}
	if t.Name() != "" {
		if slices.Contains(outer, t) {
			return false
		}
		outer = append(outer, t)
	}
	return t.Kind() == reflect.Map && holdsInterfaceIn(t.Key(), outer) || holdsInterfaceIn(t.Elem(), outer)
}

func (c *Array[T]) appendsExactly(value any) bool {
	_, ok := value.([]T)
	return ok && c.canAppend(value)
}

func (c *Array[T]) tryAppend(v []T) error {
	return appendItems(&c.ArrayBase, &c.items, v)
}

func (c *Array[T]) AppendAny(value any) error {
	if v, ok := value.([]T); ok {
		if c.canRefuse() {
			return c.tryAppend(v)
		}
		c.Append(v)
		return nil
	}

	if reflect.ValueOf(value).Kind() == reflect.Slice {
		return c.ArrayBase.AppendAny(value)
	}
	return fmt.Errorf("AppendAny error: expected []%s, got %T", c.rtype.String(), value)
}

// AppendMulti value for insert
func (c *Array[T]) AppendMulti(v ...[]T) {
	if c.canRefuse() {
		for _, v := range v {
			keepAppendErr(&c.column, c.tryAppend(v))
		}
		return
	}
	for _, v := range v {
		c.AppendLen(len(v))
		c.items.col.AppendMulti(v...)
	}
}

// Append single item value for insert
//
// it should use with AppendLen
//
// Example:
//
//	c.AppendLen(2) // insert 2 items
//	c.AppendItem(1)
//	c.AppendItem(2)
func (c *Array[T]) AppendItem(v T) {
	c.items.col.Append(v)
}

// Array return a Array type for this column
func (c *Array[T]) Array[R interface{ *Array2[T] }]() R {
	return R(NewArray2(c))
}

func elemOfArray[T any](c *Array[T], arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		value := reflect.TypeFor[[]T]()
		return newNestedArray(c, value, value, c.rtype, arrayLevel)
	}
	return c
}

func (c *Array[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	b = append(b, '[')

	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	offset := c.offsetColumn.Row(row)
	for i := lastOffset; i < offset; i++ {
		if i != lastOffset {
			b = append(b, ',')
		}
		b = c.dataColumn.ToJSON(int(i), ignoreDoubleQuotes, b)
	}
	return append(b, ']')
}
