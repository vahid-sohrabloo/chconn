package column

import (
	"fmt"
	"unsafe"
)

type tuple3Value[T1, T2, T3 any] struct {
	Col1 T1
	Col2 T2
	Col3 T3
}

// Tuple3 is a column of Tuple(T1, T2, T3) ClickHouse data type
//
// Deprecated: use [NewTupleOf], which takes a struct with your own field names.
type Tuple3[T ~struct {
	Col1 T1
	Col2 T2
	Col3 T3
}, T1, T2, T3 any] struct {
	Tuple
	col1 innerColumn[T1]
	col2 innerColumn[T2]
	col3 innerColumn[T3]
}

// NewTuple3 create a new tuple of Tuple(T1, T2, T3) ClickHouse data type
//
// Deprecated: use [NewTupleOf], which takes a struct with your own field names.
func NewTuple3[T ~struct {
	Col1 T1
	Col2 T2
	Col3 T3
}, T1, T2, T3 any](
	column1 Column[T1],
	column2 Column[T2],
	column3 Column[T3],
) *Tuple3[T, T1, T2, T3] {
	return &Tuple3[T, T1, T2, T3]{
		Tuple: Tuple{
			columns: []ColumnCore{
				column1,
				column2,
				column3,
			},
		},
		col1: newInnerColumn(column1),
		col2: newInnerColumn(column2),
		col3: newInnerColumn(column3),
	}
}

// NewNested3 create a new nested of Nested(T1, T2, T3) ClickHouse data type
//
// this is actually an alias for NewTuple3(T1, T2, T3).Array()
//
// Deprecated: use [NewNestedOf], which takes a struct with your own field names.
func NewNested3[T ~struct {
	Col1 T1
	Col2 T2
	Col3 T3
}, T1, T2, T3 any](
	column1 Column[T1],
	column2 Column[T2],
	column3 Column[T3],
) *Array[T] {
	return NewTuple3[T](
		column1,
		column2,
		column3,
	).Array()
}

// Data get all the data in current block as a slice.
func (c *Tuple3[T, T1, T2, T3]) Data() []T {
	val := make([]T, c.NumRow())
	for i := 0; i < c.NumRow(); i++ {
		val[i] = c.Row(i)
	}
	return val
}

// Read reads all the data in current block and append to the input.
func (c *Tuple3[T, T1, T2, T3]) Read(value []T) []T {
	valTuple := *(*[]tuple3Value[T1, T2, T3])(unsafe.Pointer(&value))
	if cap(valTuple)-len(valTuple) >= c.NumRow() {
		valTuple = valTuple[:len(value)+c.NumRow()]
	} else {
		valTuple = append(valTuple, make([]tuple3Value[T1, T2, T3], c.NumRow())...)
	}

	val := valTuple[len(valTuple)-c.NumRow():]
	for i := 0; i < c.NumRow(); i++ {
		val[i].Col1 = c.col1.col.Row(i)
		val[i].Col2 = c.col2.col.Row(i)
		val[i].Col3 = c.col3.col.Row(i)
	}
	return *(*[]T)(unsafe.Pointer(&valTuple))
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Tuple3[T, T1, T2, T3]) Row(row int) T {
	return T(tuple3Value[T1, T2, T3]{
		Col1: c.col1.col.Row(row),
		Col2: c.col2.col.Row(row),
		Col3: c.col3.col.Row(row),
	})
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *Tuple3[T, T1, T2, T3]) RowAny(row int) any {
	return c.Row(row)
}

// Append value for insert
func (c *Tuple3[T, T1, T2, T3]) Append(v T) {
	t := tuple3Value[T1, T2, T3](v)
	c.col1.col.Append(t.Col1)
	c.col2.col.Append(t.Col2)
	c.col3.col.Append(t.Col3)
}

// Scan scans the row into dest: a *T, or what [Tuple.Scan] takes. A *T goes by the
// order of the elements, or by their names if those are Col1 to Col3.
func (c *Tuple3[T, T1, T2, T3]) Scan(row int, dest any) error {
	d, ok := dest.(*T)
	if !ok || d == nil || c.hasFieldNames() || row >= c.NumRow() {
		return c.Tuple.Scan(row, dest)
	}
	t := tuple3Value[T1, T2, T3](*d)
	if err := scanElement(&c.col1, row, &t.Col1); err != nil {
		return fmt.Errorf("tuple: scan 0: %w", err)
	}
	if err := scanElement(&c.col2, row, &t.Col2); err != nil {
		return fmt.Errorf("tuple: scan 1: %w", err)
	}
	if err := scanElement(&c.col3, row, &t.Col3); err != nil {
		return fmt.Errorf("tuple: scan 2: %w", err)
	}
	*d = T(t)
	return nil
}

// appendsExactly reports a T that the columns take: other columns, such as JSON,
// take any struct.
func (c *Tuple3[T, T1, T2, T3]) appendsExactly(value any) bool {
	_, ok := value.(T)
	return ok && c.canAppend(value)
}

// fixedStringSize is the function fixedStringSize for a T, and has isRow false
// for another value.
func (c *Tuple3[T, T1, T2, T3]) fixedStringSize(value any) (size int, ok, isRow bool) {
	v, isRow := value.(T)
	if !isRow {
		return 0, false, false
	}
	t := tuple3Value[T1, T2, T3](v)
	size, ok = elementSizes(c.columns, t.Col1, t.Col2, t.Col3)
	return size, ok, true
}

func (c *Tuple3[T, T1, T2, T3]) canAppend(value any) bool {
	switch v := value.(type) {
	case T:
		_, ok, _ := c.fixedStringSize(value)
		return ok
	case []any:
		if len(v) != 3 {
			return false
		}

		if !c.col1.col.canAppend(v[0]) {
			return false
		}
		if !c.col2.col.canAppend(v[1]) {
			return false
		}
		if !c.col3.col.canAppend(v[2]) {
			return false
		}

		return true
	default:
		return false
	}
}

// tryAppend appends a row, or nothing if a column refuses its value. That one is then as
// it was, so its rows are those that the others had too.
func (c *Tuple3[T, T1, T2, T3]) tryAppend(v T) error {
	t := tuple3Value[T1, T2, T3](v)
	if err := c.col1.tryAppend(t.Col1); err != nil {
		return fmt.Errorf("could not append col1: %w", err)
	}
	if err := c.col2.tryAppend(t.Col2); err != nil {
		c.Remove(c.col2.col.NumRow())
		return fmt.Errorf("could not append col2: %w", err)
	}
	if err := c.col3.tryAppend(t.Col3); err != nil {
		c.Remove(c.col3.col.NumRow())
		return fmt.Errorf("could not append col3: %w", err)
	}
	return nil
}

func (c *Tuple3[T, T1, T2, T3]) AppendAny(value any) error {
	switch v := value.(type) {
	case T:
		if c.canRefuse() {
			return c.tryAppend(v)
		}
		c.Append(v)

		return nil
	case []any:
		if len(v) != 3 {
			return fmt.Errorf("length of the value slice must be 3")
		}

		err := c.col1.col.AppendAny(v[0])
		if err != nil {
			return fmt.Errorf("could not append col1: %w", err)
		}
		err = c.col2.col.AppendAny(v[1])
		if err != nil {
			removeLast(c.col1.col)
			return fmt.Errorf("could not append col2: %w", err)
		}

		err = c.col3.col.AppendAny(v[2])
		if err != nil {
			removeLast(c.col1.col, c.col2.col)
			return fmt.Errorf("could not append col3: %w", err)
		}

		return nil
	default:
		return fmt.Errorf("could not append value of type %T", value)
	}
}

// AppendMulti value for insert
func (c *Tuple3[T, T1, T2, T3]) AppendMulti(v ...T) {
	for _, v := range v {
		t := tuple3Value[T1, T2, T3](v)
		c.col1.col.Append(t.Col1)
		c.col2.col.Append(t.Col2)
		c.col3.col.Append(t.Col3)
	}
}

// Array return a Array type for this column
func (c *Tuple3[T, T1, T2, T3]) Array() *Array[T] {
	return NewArray[T](c)
}
