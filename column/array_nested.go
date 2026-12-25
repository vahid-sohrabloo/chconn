package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"unsafe"
)

// nestedArray is an Array of two or three levels that is made from the name of a
// ClickHouse type. Its values are those of an [Array2], [Array3], [Array2Nullable] or
// [Array3Nullable], made with reflect: those four would be compiled for each type of
// value here, which took a third of the memory of compiling the package.
type nestedArray struct {
	ArrayBase
	// value is the type of a row, as [][]T.
	value reflect.Type
	// row is the type that a row is read as: value, or for a Nullable [][]*T.
	row reflect.Type
}

// newNestedArray returns an array of the array inner in so many more levels. The rows
// of inner have the types value and row, see nestedArray, and its items the type item.
func newNestedArray(inner ColumnCore, value, row, item reflect.Type, levels int) ColumnCore {
	nullable := ""
	if value != row {
		nullable = "Nullable"
	}
	for level := range levels {
		value, row = reflect.SliceOf(value), reflect.SliceOf(row)
		inner = &nestedArray{
			value: value,
			row:   row,
			ArrayBase: ArrayBase{
				dataColumn:      inner,
				offsetColumn:    New[uint64](),
				arrayChconnType: fmt.Sprintf("column.Array%d%s[%s]", level+2, nullable, item),
			},
		}
	}
	return inner
}

// rowValue returns a row, of the type c.row. With scan it has the zero value for a NULL.
func (c *nestedArray) rowValue(row int, scan bool) (reflect.Value, error) {
	start, end := c.rowStart(row), c.rowStart(row+1)
	if start == end {
		return reflect.Zero(c.row), nil
	}
	val := reflect.MakeSlice(c.row, end-start, end-start)
	for i := range end - start {
		var item any
		if !scan {
			item = c.dataColumn.RowAny(start + i)
		} else if err := c.dataColumn.Scan(start+i, &item); err != nil {
			return val, fmt.Errorf("cannot scan array item %d: %w", start+i, err)
		}
		val.Index(i).Set(reflect.ValueOf(item))
	}
	return val, nil
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *nestedArray) RowAny(row int) any {
	val, _ := c.rowValue(row, false)
	return val.Interface()
}

func (c *nestedArray) Scan(row int, dest any) error {
	target := reflect.ValueOf(dest)
	_, isScanner := dest.(sql.Scanner)
	_, isAny := dest.(*any)
	exact := target.Type() == reflect.PointerTo(c.row)
	if exact || isAny || isScanner {
		val, err := c.rowValue(row, true)
		if err != nil {
			return err
		}
		if isScanner && !exact {
			return dest.(sql.Scanner).Scan(val.Interface())
		}
		target.Elem().Set(val)
		return nil
	}
	if err := c.ScanValue(row, target); err != nil {
		return ErrScanType{destType: target.Type().String(), columnType: "*" + c.row.String()}
	}
	return nil
}

// appendsExactly reports a slice of the column's own element type that its
// element column accepts.
func (c *nestedArray) appendsExactly(value any) bool {
	return reflect.TypeOf(value) == c.value && c.canAppend(value)
}

// typeNames names the types of a row, for an error.
func (c *nestedArray) typeNames() string {
	if c.value == c.row {
		return c.value.String()
	}
	return fmt.Sprintf("%s or %s", c.value, c.row)
}

func (c *nestedArray) AppendAny(value any) error {
	if reflect.ValueOf(value).Kind() != reflect.Slice {
		return fmt.Errorf("AppendAny error: expected %s, got %T", c.typeNames(), value)
	}
	return c.ArrayBase.AppendAny(value)
}

func (c *nestedArray) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	if t != c.value && t != c.row {
		return fieldAccess{}
	}
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) {
			val, _ := c.rowValue(row, false)
			setWithoutPointers(reflect.NewAt(t, p).Elem(), val)
		},
		add: func(p unsafe.Pointer, _ bool) error {
			err := c.AppendAny(reflect.NewAt(t, p).Elem().Interface())
			keepAppendErr(&c.column, err)
			return err
		},
	}
}

// setWithoutPointers sets dest, a [][]T, to val, which is that or a [][]*T. A nil is
// the zero value.
func setWithoutPointers(dest, val reflect.Value) {
	switch {
	case dest.Type() == val.Type():
		dest.Set(val)
	case val.Kind() == reflect.Pointer:
		if val.IsNil() {
			dest.SetZero()
			return
		}
		dest.Set(val.Elem())
	case val.Len() == 0:
		dest.SetZero()
	default:
		dest.Set(reflect.MakeSlice(dest.Type(), val.Len(), val.Len()))
		for i := range val.Len() {
			setWithoutPointers(dest.Index(i), val.Index(i))
		}
	}
}
