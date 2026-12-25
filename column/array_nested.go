package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"strconv"
)

// nestedArray is an Array of two or three levels, or of a [lowCardinalityAny], that is
// made from the name of a ClickHouse type. Its values are those of an [Array], [Array2],
// [Array3] or a Nullable one, made with reflect: those would be compiled for each type
// of value here, which took a third of the memory of compiling the package.
type nestedArray struct {
	ArrayBase
	// value is the type of a row, as [][]T.
	value reflect.Type
	// row is the type that a row is read as: value, or for a Nullable [][]*T.
	row reflect.Type
}

// newNestedArray returns the column inner in so many arrays, the first of which is of
// the level first. The rows of inner have the types value and row, see nestedArray, and
// the items of the arrays the type item.
func newNestedArray(inner ColumnCore, value, row, item reflect.Type, first, levels int) ColumnCore {
	nullable := ""
	if value != row {
		nullable = "Nullable"
	}
	for level := first; level < first+levels; level++ {
		number := ""
		if level > 1 {
			number = strconv.Itoa(level)
		}
		value, row = reflect.SliceOf(value), reflect.SliceOf(row)
		inner = &nestedArray{
			value: value,
			row:   row,
			ArrayBase: ArrayBase{
				dataColumn:      inner,
				offsetColumn:    New[uint64](),
				arrayChconnType: fmt.Sprintf("column.Array%s%s[%s]", number, nullable, item),
			},
		}
	}
	return inner
}

// rowValue returns a row, of the type c.row. With scan it has the zero value for a NULL
// further inside; a row with pointers has a nil for it either way.
func (c *nestedArray) rowValue(row int, scan bool) (reflect.Value, error) {
	start, end := c.rowStart(row), c.rowStart(row+1)
	if start == end {
		return reflect.Zero(c.row), nil
	}
	if lc, ok := c.dataColumn.(*lowCardinalityAny); ok {
		return reflect.ValueOf(lc.values.slice(lc.readDict, lc.keys[start:end])), nil
	}
	val := reflect.MakeSlice(c.row, end-start, end-start)
	for i := range end - start {
		var item any
		if !scan || c.row != c.value {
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

func (c *nestedArray) AppendAny(value any) error {
	if reflect.ValueOf(value).Kind() != reflect.Slice {
		return fmt.Errorf("AppendAny error: expected %s, got %T", byTypeNames(c.value, c.row), value)
	}
	if lc, ok := c.dataColumn.(*lowCardinalityAny); ok {
		start := lc.numRow
		if lc.values.addSlice(&lc.LowCardinality, value) {
			c.AppendLen(lc.numRow - start)
			return nil
		}
	}
	return c.ArrayBase.AppendAny(value)
}

func (c *nestedArray) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return byTypeField(self, &c.column, t, c.value, c.row)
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
