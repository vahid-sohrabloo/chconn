package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"strconv"
	"unsafe"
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
	// valueItems and rowItems read and append the items of a row of these types where
	// they are in the slice, without an allocation for each.
	valueItems, rowItems fieldAccess
	// nulls is nil when the items of a value have none below a NULL.
	nulls clearNull
	// lc is not nil for an array of a [lowCardinalityAny] or [lowCardinalityNullableAny].
	lc *lowCardinalityItems
	// alike is set when the column takes all items of a value, or none.
	alike bool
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
		items := [2]fieldAccess{inner.fieldAccessFor(inner, value), inner.fieldAccessFor(inner, row)}
		nulls := newClearNull(inner, row)
		lc := lowCardinalityItemsOf(inner)
		alike := !holdsSizes(inner) && !holdsInterface(value)
		value, row = reflect.SliceOf(value), reflect.SliceOf(row)
		inner = &nestedArray{
			value:      value,
			row:        row,
			valueItems: items[0],
			rowItems:   items[1],
			nulls:      nulls,
			lc:         lc,
			alike:      alike,
			ArrayBase: ArrayBase{
				dataColumn:      inner,
				offsetColumn:    New[uint64](),
				arrayChconnType: fmt.Sprintf("column.Array%s%s[%s]", number, nullable, item),
			},
		}
	}
	return inner
}

// readItems reads the n items from start to the slice of type t that is at items. With
// scan they have the zero value for a NULL.
func (c *nestedArray) readItems(items unsafe.Pointer, t reflect.Type, start, n int, scan bool) {
	if c.lc != nil {
		c.lc.read(items, start, n, t.Elem().Kind() == reflect.Pointer)
		return
	}
	access, size := c.rowItems, t.Elem().Size()
	if t != c.row {
		access = c.valueItems
	}
	for i := range n {
		item := unsafe.Add(items, uintptr(i)*size)
		access.read(item, start+i)
		if scan && c.nulls != nil {
			c.nulls(item, start+i)
		}
	}
}

// readRow reads a row to the slice of type t at p.
func (c *nestedArray) readRow(p unsafe.Pointer, t reflect.Type, row int, scan bool) {
	start, n := c.rowStart(row), c.rowStart(row+1)-c.rowStart(row)
	dest := reflect.NewAt(t, p).Elem()
	dest.SetZero()
	if n == 0 {
		return
	}
	dest.Grow(n)
	dest.SetLen(n)
	c.readItems(dest.UnsafePointer(), t, start, n, scan)
}

func (c *nestedArray) rowAny(row int, scan bool) any {
	start, n := c.rowStart(row), c.rowStart(row+1)-c.rowStart(row)
	if n == 0 {
		return reflect.Zero(c.row).Interface()
	}
	val := reflect.MakeSlice(c.row, n, n)
	c.readItems(val.UnsafePointer(), c.row, start, n, scan)
	return val.Interface()
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *nestedArray) RowAny(row int) any {
	return c.rowAny(row, false)
}

func (c *nestedArray) Scan(row int, dest any) error {
	if _, ok := dest.(sql.Scanner); !ok && (dest == nil || isNilPointer(dest)) {
		return ErrScanType{destType: fmt.Sprintf("nil %T", dest), columnType: "*" + c.row.String()}
	}
	target := reflect.ValueOf(dest)
	if target.Type() == reflect.PointerTo(c.row) {
		c.readRow(target.UnsafePointer(), c.row, row, true)
		return nil
	}
	switch d := dest.(type) {
	case *any:
		*d = c.rowAny(row, true)
		return nil
	case sql.Scanner:
		return d.Scan(c.rowAny(row, true))
	}
	if err := c.ScanValue(row, target); err != nil {
		return ErrScanType{destType: target.Type().String(), columnType: "*" + c.row.String()}
	}
	return nil
}

func (c *nestedArray) canAppend(value any) bool {
	if t := reflect.TypeOf(value); c.alike && (t == c.value || t == c.row) {
		if v := reflect.ValueOf(value); v.Len() > 0 {
			return c.dataColumn.canAppend(v.Index(0).Interface())
		}
	}
	return c.ArrayBase.canAppend(value)
}

// appendsExactly reports a slice of the column's own element type that its
// element column accepts.
func (c *nestedArray) appendsExactly(value any) bool {
	return reflect.TypeOf(value) == c.value && c.canAppend(value)
}

func (c *nestedArray) AppendAny(value any) error {
	v := reflect.ValueOf(value)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("AppendAny error: expected %s, got %T", byTypeNames(c.value, c.row), value)
	}
	if t := v.Type(); t == c.value || t == c.row {
		return c.appendItems(v.UnsafePointer(), t, v.Len())
	}
	return c.ArrayBase.AppendAny(value)
}

// appendItems appends a row, the slice of type t with n items that are at items, or
// nothing when one of them is refused.
func (c *nestedArray) appendItems(items unsafe.Pointer, t reflect.Type, n int) error {
	if c.lc != nil {
		c.lc.add(items, n, t.Elem().Kind() == reflect.Pointer)
		c.AppendLen(n)
		return nil
	}
	access, size := c.rowItems, t.Elem().Size()
	if t != c.row {
		access = c.valueItems
	}
	start := c.dataColumn.NumRow()
	for i := range n {
		if err := access.add(unsafe.Add(items, uintptr(i)*size), access.tries); err != nil {
			c.dataColumn.Remove(start)
			return fmt.Errorf("cannot append array item of type %s: %w", t.Elem(), err)
		}
	}
	c.AppendLen(n)
	return nil
}

func (c *nestedArray) fieldAccessFor(_ ColumnCore, t reflect.Type) fieldAccess {
	if t != c.value && t != c.row {
		return fieldAccess{}
	}
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) { c.readRow(p, t, row, false) },
		add: func(p unsafe.Pointer, try bool) error {
			v := reflect.NewAt(t, p).Elem()
			err := c.appendItems(v.UnsafePointer(), t, v.Len())
			if !try {
				keepAppendErr(&c.column, err)
			}
			return err
		},
		tries: true,
	}
}
