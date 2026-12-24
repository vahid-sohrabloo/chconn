package column

import (
	"fmt"
	"reflect"
)

// Tuple1 is a column of Tuple(T1) ClickHouse data type
//
// Deprecated: use [NewTupleOf], which takes a struct with your own field names.
type Tuple1[T1 any] struct {
	Tuple
	col1 innerColumn[T1]
}

// NewTuple1 create a new tuple of Tuple(T1) ClickHouse data type
//
// Deprecated: use [NewTupleOf], which takes a struct with your own field names.
func NewTuple1[T1 any](
	column1 Column[T1],
) *Tuple1[T1] {
	return &Tuple1[T1]{
		Tuple: Tuple{
			columns: []ColumnCore{
				column1,
			},
		},
		col1: newInnerColumn(column1),
	}
}

// NewNested1 create a new nested of Nested(T1) ClickHouse data type
//
// this is actually an alias for NewTuple1(T1).Array()
//
// Deprecated: use [NewNestedOf], which takes a struct with your own field names.
func NewNested1[T any](
	column1 Column[T],
) *Array[T] {
	return NewTuple1(
		column1,
	).Array()
}

// Data get all the data in current block as a slice.
//
// NOTE: for a column of numbers the slice is the memory of the column, and the next block OVERWRITES it.
// To keep the values, copy the slice or use Read.
func (c *Tuple1[T]) Data() []T {
	return c.col1.col.Data()
}

// Read reads all the data in current block and append to the input.
func (c *Tuple1[T]) Read(value []T) []T {
	return c.col1.col.Read(value)
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Tuple1[T]) Row(row int) T {
	return c.col1.col.Row(row)
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *Tuple1[T]) RowAny(row int) any {
	return c.Row(row)
}

// Append value for insert
func (c *Tuple1[T]) Append(v T) {
	c.col1.col.Append(v)
}

// Scan scans the row into dest: a *T for a struct T, or what [Tuple.Scan] takes.
func (c *Tuple1[T]) Scan(row int, dest any) error {
	d, ok := dest.(*T)
	if !ok || d == nil || reflect.TypeFor[T]().Kind() != reflect.Struct || row >= c.NumRow() {
		return c.Tuple.Scan(row, dest)
	}
	if err := scanElement(&c.col1, row, d); err != nil {
		return fmt.Errorf("tuple: scan 0: %w", err)
	}
	return nil
}

func (c *Tuple1[T]) onlyColumn() ColumnCore {
	return c.col1.col
}

func (c *Tuple1[T]) valueType() reflect.Type {
	return reflect.TypeFor[T]()
}

// tuple1ColumnFor returns the column in the Tuple1 col to Scan its value into a t, or col.
// A struct, map, slice or any of another type than the value is for the whole tuple.
func tuple1ColumnFor(col ColumnCore, t reflect.Type) ColumnCore {
	one, ok := col.(interface{ valueType() reflect.Type })
	if !ok {
		return col
	}
	switch t.Kind() {
	case reflect.Struct, reflect.Map, reflect.Slice, reflect.Interface:
		if one.valueType() != t {
			return col
		}
	}
	return unwrapTuple1(col)
}

// unwrapTuple1 returns the column in a Tuple1, which has the same values, or col.
func unwrapTuple1(col ColumnCore) ColumnCore {
	for {
		c, ok := col.(interface{ onlyColumn() ColumnCore })
		if !ok || isNilColumn(col) || isCustomType(col) {
			return col
		}
		col = c.onlyColumn()
	}
}

func (c *Tuple1[T]) canAppend(value any) bool {
	return c.col1.col.canAppend(value)
}

func (c *Tuple1[T]) tryAppend(v T) error {
	return c.col1.tryAppend(v)
}

func (c *Tuple1[T]) AppendAny(value any) error {
	return c.col1.col.AppendAny(value)
}

// AppendMulti value for insert
func (c *Tuple1[T]) AppendMulti(v ...T) {
	c.col1.col.AppendMulti(v...)
}

// Array return a Array type for this column
func (c *Tuple1[T]) Array() *Array[T] {
	return NewArray[T](c)
}
