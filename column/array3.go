package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"unsafe"
)

// Array3 is a column of Array(Array(Array(T))) ClickHouse data type
type Array3[T any] struct {
	ArrayBase
	rtype reflect.Type
	// items is dataColumn.
	items innerColumn[[][]T]
}

// NewArray create a new array column of Array(Array(Array(T))) ClickHouse data type
func NewArray3[T any](array *Array2[T]) *Array3[T] {
	rtype := reflect.TypeFor[T]()
	a := &Array3[T]{
		rtype: rtype,
		items: newInnerColumn[[][]T](array),
		ArrayBase: ArrayBase{
			dataColumn:      array,
			decimalItems:    decimalItemsOf(array),
			offsetColumn:    New[uint64](),
			arrayChconnType: "column.Array3[" + rtype.String() + "]",
		},
	}
	return a
}

// Data get all the data in current block as a slice.
func (c *Array3[T]) Data() [][][][]T {
	values := make([][][][]T, c.offsetColumn.numRow)
	for i := range values {
		values[i] = c.Row(i)
	}
	return values
}

// Read reads all the data in current block and append to the input.
func (c *Array3[T]) Read(value [][][][]T) [][][][]T {
	if cap(value)-len(value) >= c.NumRow() {
		value = (value)[:len(value)+c.NumRow()]
	} else {
		value = append(value, make([][][][]T, c.NumRow())...)
	}
	val := (value)[len(value)-c.NumRow():]
	for i := 0; i < c.NumRow(); i++ {
		val[i] = c.Row(i)
	}
	return value
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Array3[T]) Row(row int) [][][]T {
	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	var val [][][]T
	lastRow := c.offsetColumn.Row(row)
	dataColumn := c.items.col
	for ; lastOffset < lastRow; lastOffset++ {
		val = append(val, dataColumn.Row(int(lastOffset)))
	}
	return val
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *Array3[T]) RowAny(row int) any {
	if list, ok := c.decimalList(row, false); ok {
		return list
	}
	return c.Row(row)
}

func (c *Array3[T]) Scan(row int, dest any) error {
	switch v := dest.(type) {
	case *[][][]T:
		*v = c.Row(row)
		if c.items.nulls != nil {
			c.clearItems(unsafe.Pointer(v), row, c.items.nulls, unsafe.Sizeof((*v)[0]))
		}
		return nil
	case *any:
		if list, ok := c.decimalList(row, false); ok {
			*v = list
			return nil
		}
		*v = c.scanRow(row)
		return nil
	case sql.Scanner:
		return v.Scan(c.scanRow(row))
	}

	if err := c.ScanValue(row, reflect.ValueOf(dest)); err == nil {
		return nil
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "*[][][]" + c.rtype.String(),
	}
}

// scanRow is Row, with the zero value for a NULL.
func (c *Array3[T]) scanRow(row int) [][][]T {
	v := c.Row(row)
	if c.items.nulls != nil {
		c.clearItems(unsafe.Pointer(&v), row, c.items.nulls, unsafe.Sizeof(v[0]))
	}
	return v
}

// Append value for insert
func (c *Array3[T]) Append(v [][][]T) {
	if c.canRefuse() {
		keepAppendErr(&c.column, c.tryAppend(v))
		return
	}
	c.AppendLen(len(v))
	c.items.col.AppendMulti(v...)
}

func (c *Array3[T]) canAppend(value any) bool {
	if v, ok := value.([][][]T); ok {
		if len(v) == 0 {
			return c.dataColumn.canAppend([][]T{})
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
// element column accepts.
func (c *Array3[T]) appendsExactly(value any) bool {
	_, ok := value.([][][]T)
	return ok && c.canAppend(value)
}

func (c *Array3[T]) tryAppend(v [][][]T) error {
	return appendItems(&c.ArrayBase, &c.items, v)
}

func (c *Array3[T]) AppendAny(value any) error {
	if v, ok := value.([][][]T); ok {
		if c.canRefuse() {
			return c.tryAppend(v)
		}
		c.Append(v)
		return nil
	}
	if reflect.ValueOf(value).Kind() == reflect.Slice {
		return c.ArrayBase.AppendAny(value)
	}
	return fmt.Errorf("AppendAny error: expected [][][]%[1]s, got %[2]T", c.rtype.String(), value)
}

// AppendMulti value for insert
func (c *Array3[T]) AppendMulti(v ...[][][]T) {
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

// Array return a Array type for this column
func (c *Array2[T]) Array[R interface{ *Array3[T] }]() R {
	return R(NewArray3(c))
}

func (c *Array3[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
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
