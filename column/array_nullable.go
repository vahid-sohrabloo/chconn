package column

import (
	"database/sql"
	"fmt"
	"reflect"
)

type arrayAlias[T any] struct {
	Array[T]
}

// Array is a column of Array(Nullable(T)) ClickHouse data type
type ArrayNullable[T any] struct {
	arrayAlias[T]
	dataColumn NullableColumn[T]
}

// NewArrayNullable create a new array column of Array(Nullable(T)) ClickHouse data type
func NewArrayNullable[T any](dataColumn NullableColumn[T]) *ArrayNullable[T] {
	rtype := reflect.TypeFor[T]()

	a := &ArrayNullable[T]{
		dataColumn: dataColumn,
		arrayAlias: arrayAlias[T]{
			Array: Array[T]{
				rtype: rtype,
				items: newInnerColumn[T](dataColumn),
				ArrayBase: ArrayBase{
					dataColumn:      dataColumn,
					decimalItems:    decimalItemsOf(dataColumn),
					offsetColumn:    New[uint64](),
					arrayChconnType: "column.ArrayNullable[" + rtype.String() + "]",
				},
			},
		},
	}
	return a
}

// Data get all the nullable data in current block as a slice of pointer.
func (c *ArrayNullable[T]) DataP() [][]*T {
	values := make([][]*T, c.offsetColumn.numRow)
	var lastOffset uint64
	columnData := c.getColumnData()
	for i := 0; i < c.offsetColumn.numRow; i++ {
		values[i] = columnData[lastOffset:c.offsetColumn.Row(i)]
		lastOffset = c.offsetColumn.Row(i)
	}
	return values
}

// Read reads all the nullable data in current block as a slice pointer and append to the input.
func (c *ArrayNullable[T]) ReadP(value [][]*T) [][]*T {
	var lastOffset uint64
	columnData := c.getColumnData()
	for i := 0; i < c.offsetColumn.numRow; i++ {
		value = append(value, columnData[lastOffset:c.offsetColumn.Row(i)])
		lastOffset = c.offsetColumn.Row(i)
	}
	return value
}

// RowP return the nullable value of given row as a pointer
// NOTE: Row number start from zero
func (c *ArrayNullable[T]) RowP(row int) []*T {
	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	offset := c.offsetColumn.Row(row)
	var val []*T
	if offset > lastOffset {
		val = make([]*T, 0, offset-lastOffset)
	}
	for i := lastOffset; i < offset; i++ {
		val = append(val, c.dataColumn.RowP(int(i)))
	}
	return val
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *ArrayNullable[T]) RowAny(row int) any {
	if list, ok := c.decimalList(row, true); ok {
		return list
	}
	return c.RowP(row)
}

//nolint:dupl
func (c *ArrayNullable[T]) Scan(row int, dest any) error {
	switch d := dest.(type) {
	case *[]*T:
		*d = c.RowP(row)
		return nil
	case *any:
		*d = c.RowAny(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.RowP(row))
	}

	if err := c.ScanValue(row, reflect.ValueOf(dest)); err == nil {
		return nil
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: c.rtype.String(),
	}
}

// AppendP a nullable value for insert
func (c *ArrayNullable[T]) AppendP(v []*T) {
	c.AppendLen(len(v))
	c.dataColumn.AppendMultiP(v...)
}

// AppendMultiP a nullable value for insert
func (c *ArrayNullable[T]) AppendMultiP(v [][]*T) {
	for _, v := range v {
		c.AppendLen(len(v))
		c.dataColumn.AppendMultiP(v...)
	}
}

func (c *ArrayNullable[T]) canAppend(value any) bool {
	var zero T
	switch v := value.(type) {
	case []T:
		if len(v) == 0 {
			return c.dataColumn.canAppend(zero)
		}
		return c.dataColumn.canAppend(v[0])
	case []*T:
		for _, p := range v {
			if p != nil {
				return c.dataColumn.canAppend(*p)
			}
		}
		return c.dataColumn.canAppend(zero)
	}
	return c.ArrayBase.canAppend(value)
}

func (c *ArrayNullable[T]) AppendAny(value any) error {
	switch v := value.(type) {
	case []T:
		c.Append(v)
		return nil
	case []*T:
		c.AppendP(v)
		return nil
	}
	if reflect.ValueOf(value).Kind() == reflect.Slice {
		return c.ArrayBase.AppendAny(value)
	}
	return fmt.Errorf("AppendAny error: expected *[]%[1]s or []%[1]s, got %[2]T", c.rtype.String(), value)
}

//	AppendItemP Append nullable item value for insert
//
// it should use with AppendLen
//
// Example:
//
//	c.AppendLen(2) // insert 2 items
//	c.AppendItemP(val1) // insert item 1
//	c.AppendItemP(val2) // insert item 2
func (c *ArrayNullable[T]) AppendItemP(v *T) {
	c.dataColumn.AppendP(v)
}

// ArrayOf return a Array type for this column
func (c *ArrayNullable[T]) Array[R interface{ *Array2Nullable[T] }]() R {
	return R(NewArray2Nullable(c))
}

func (c *ArrayNullable[T]) getColumnData() []*T {
	return c.dataColumn.DataP()
}

func elemOfArrayNullable[T any](c *ArrayNullable[T], arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return newNestedArray(c, reflect.TypeFor[[]T](), reflect.TypeFor[[]*T](), c.rtype, arrayLevel)
	}
	return c
}

func (c *ArrayNullable[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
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
		if c.dataColumn.RowIsNil(int(i)) {
			b = append(b, "null"...)
		} else {
			b = c.dataColumn.ToJSON(int(i), ignoreDoubleQuotes, b)
		}
	}
	return append(b, ']')
}
