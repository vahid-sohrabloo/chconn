package column

import (
	"reflect"
	"unsafe"
)

// clearNull sets what is a NULL in the value at p, which is that of the row of a
// column, to zero: Row has what the server has below it.
type clearNull func(p unsafe.Pointer, row int)

// newClearNull returns the clearNull of col for values of type t, or nil if they need
// none. A column of the user has its own Row, and that is not changed.
func newClearNull(col ColumnCore, t reflect.Type) clearNull {
	if isNilColumn(col) {
		return nil
	}
	col = unwrapTuple1(col)
	if isNilColumn(col) || isCustomType(col) || t.Kind() == reflect.Pointer {
		return nil
	}
	switch c := col.(type) {
	case interface{ RowIsNil(row int) bool }:
		if !col.hidesNull() {
			return nil
		}
		return func(p unsafe.Pointer, row int) {
			if c.RowIsNil(row) {
				reflect.NewAt(t, p).Elem().SetZero()
			}
		}
	case interface {
		keyAndValue() (key, value ColumnCore)
		scanRowAny(row int) any
	}: // a Map
		key, value := c.keyAndValue()
		if t.Kind() != reflect.Map || newClearNull(key, t.Key()) == nil && newClearNull(value, t.Elem()) == nil {
			return nil
		}
		scanRow := c.scanRowAny
		if n, ok := col.(interface{ scanRowPAny(row int) any }); ok && t.Elem().Kind() == reflect.Pointer {
			scanRow = n.scanRowPAny
		}
		return func(p unsafe.Pointer, row int) {
			reflect.NewAt(t, p).Elem().Set(reflect.ValueOf(scanRow(row)))
		}
	case interface {
		Column() ColumnCore
		clearItems(p unsafe.Pointer, row int, nulls clearNull, size uintptr)
	}: // an Array
		if t.Kind() != reflect.Slice {
			return nil
		}
		item, size := newClearNull(c.Column(), t.Elem()), t.Elem().Size()
		if item == nil {
			return nil
		}
		return func(p unsafe.Pointer, row int) {
			c.clearItems(p, row, item, size)
		}
	case interface{ tupleFields() []tupleField }:
		fields := c.tupleFields()
		return clearFields(len(fields), func(i int) (ColumnCore, reflect.Type, uintptr) {
			return fields[i].col, fields[i].typ, fields[i].offset
		})
	case interface{ Columns() []ColumnCore }: // a Tuple
		if t.Kind() != reflect.Struct {
			return nil
		}
		columns := c.Columns()
		return clearFields(len(columns), func(i int) (ColumnCore, reflect.Type, uintptr) {
			f := t.Field(i)
			return columns[i], f.Type, f.Offset
		})
	}
	return nil
}

// clearFields is newClearNull for a struct with n fields.
func clearFields(n int, field func(i int) (col ColumnCore, t reflect.Type, offset uintptr)) clearNull {
	type clearField struct {
		clear  clearNull
		offset uintptr
	}
	var fields []clearField
	for i := range n {
		col, t, offset := field(i)
		if f := newClearNull(col, t); f != nil {
			fields = append(fields, clearField{f, offset})
		}
	}
	if fields == nil {
		return nil
	}
	return func(p unsafe.Pointer, row int) {
		for _, f := range fields {
			f.clear(unsafe.Add(p, f.offset), row)
		}
	}
}

// newScratch returns the scratch of withoutNulls, or nil if nulls needs none.
func newScratch[T any](nulls clearNull) *T {
	if nulls == nil {
		return nil
	}
	return new(T)
}

// withoutNulls returns v, the value of the row, with the zero value for each NULL. It
// puts v in scratch, which can be the same for many rows.
func withoutNulls[T any](nulls clearNull, row int, v T, scratch *T) T {
	if nulls == nil {
		return v
	}
	*scratch = v
	nulls(unsafe.Pointer(scratch), row)
	return *scratch
}
