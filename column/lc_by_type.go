package column

import (
	"database/sql"
	"fmt"
	"reflect"
	"time"
	"unsafe"
)

// lowCardinalityAny is a LowCardinality of a number or date that is made from the name of
// a ClickHouse type. It is one LowCardinality[any] for all of them, whose values have the
// type rtype: a [LowCardinality] for each would be compiled here, with the arrays of it.
type lowCardinalityAny struct {
	LowCardinality[any]
	values *anyColumn
}

// lowCardinalityNullableAny is lowCardinalityAny for a [LowCardinalityNullable].
type lowCardinalityNullableAny struct {
	LowCardinalityNullable[any]
}

// anyColumn is a Column[T] as a Column[any].
type anyColumn struct {
	ColumnCore
	row func(row int) any
	add func(v any)
	// addSlice appends the values of a []T to c, and reports whether v is one. With
	// slice, it is there for the arrays: they check the type once for all values.
	addSlice func(c *LowCardinality[any], v any) bool
	// slice returns the values of the keys as a []T.
	slice func(dict []any, keys []uint32) any
}

// newAnyColumn returns c as a Column[any]. A nil that is appended is the zero value of T.
func newAnyColumn[T any](c Column[T]) *anyColumn {
	return &anyColumn{
		ColumnCore: c,
		row:        func(row int) any { return c.Row(row) },
		add: func(v any) {
			value, _ := v.(T)
			c.Append(value)
		},
		addSlice: func(c *LowCardinality[any], v any) bool {
			values, ok := v.([]T)
			if !ok {
				return false
			}
			c.preHookAppendMulti(len(values))
			for _, value := range values {
				key, ok := c.dict[value]
				if !ok {
					key = c.dictKey(value)
				}
				c.keys = append(c.keys, key)
			}
			c.numRow += len(values)
			return true
		},
		slice: func(dict []any, keys []uint32) any {
			values := make([]T, len(keys))
			for i, key := range keys {
				values[i] = dict[key].(T)
			}
			return values
		},
	}
}

// timeScore is that of the Column[T], for a [Variant].
func (c *anyColumn) timeScore(times []time.Time) timeScore {
	return timeScoreOf(c.ColumnCore, times)
}

func (c *anyColumn) Data() []any     { return c.Read(nil) }
func (c *anyColumn) Row(row int) any { return c.row(row) }
func (c *anyColumn) Append(v any)    { c.add(v) }

func (c *anyColumn) Read(value []any) []any {
	for row := range c.NumRow() {
		value = append(value, c.row(row))
	}
	return value
}

func (c *anyColumn) AppendMulti(v ...any) {
	for _, v := range v {
		c.add(v)
	}
}

// newLowCardinalityByType returns the LowCardinality of dict, which has values of the type
// rtype, in so many arrays.
func newLowCardinalityByType(dict *anyColumn, rtype reflect.Type, arrayLevel int, nullable bool) ColumnCore {
	if nullable {
		c := &lowCardinalityNullableAny{*NewLCNullable[any](dict)}
		c.rtype = rtype
		return newNestedArray(c, rtype, reflect.PointerTo(rtype), rtype, 1, arrayLevel)
	}
	c := &lowCardinalityAny{LowCardinality: *NewLC[any](dict), values: dict}
	c.rtype = rtype
	return newNestedArray(c, rtype, rtype, rtype, 1, arrayLevel)
}

func (c *lowCardinalityAny) appendsExactly(value any) bool {
	return isExactly(value, c.rtype) && c.canAppend(value)
}

func (c *lowCardinalityNullableAny) appendsExactly(value any) bool {
	return isExactly(value, c.rtype) && c.canAppend(value)
}

// isExactly reports whether value has the type t, and is not a time: see
// [LowCardinality].appendsExactly.
func isExactly(value any, t reflect.Type) bool {
	return reflect.TypeOf(value) == t && t != reflect.TypeFor[time.Time]()
}

func (c *lowCardinalityAny) AppendAny(value any) error {
	if reflect.TypeOf(value) == c.rtype {
		c.Append(value)
		return nil
	}
	key, err := c.dictKeyAny(value)
	if err != nil {
		return fmt.Errorf("could not convert %v of type %T to %s", value, value, c.chconnType())
	}
	c.preHookAppend()
	c.keys = append(c.keys, key)
	c.numRow++
	return nil
}

func (c *lowCardinalityNullableAny) AppendAny(value any) error {
	if value == nil || isNilPointer(value) {
		c.AppendNil()
		return nil
	}
	if v := reflect.ValueOf(value); v.Kind() == reflect.Pointer {
		value = v.Elem().Interface()
	}
	if reflect.TypeOf(value) == c.rtype {
		c.Append(value)
		return nil
	}
	key, err := c.dictKeyAny(value)
	if err != nil {
		return fmt.Errorf("could not convert %v of type %T to %s", value, value, c.chconnType())
	}
	c.preHookAppend()
	c.keys = append(c.keys, key+1)
	c.numRow++
	return nil
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *lowCardinalityNullableAny) RowAny(row int) any {
	if c.RowIsNil(row) {
		return reflect.Zero(reflect.PointerTo(c.rtype)).Interface()
	}
	p := reflect.New(c.rtype)
	p.Elem().Set(reflect.ValueOf(c.Row(row)))
	return p.Interface()
}

// Scan is that of a [LowCardinalityNullable], with rtype for T.
func (c *lowCardinalityNullableAny) Scan(row int, dest any) error {
	isNil := c.RowIsNil(row)
	target := reflect.ValueOf(dest)
	if dest != nil && !isNilPointer(dest) {
		switch target.Type() {
		case reflect.PointerTo(c.rtype):
			if isNil {
				target.Elem().SetZero()
			} else {
				target.Elem().Set(reflect.ValueOf(c.Row(row)))
			}
			return nil
		case reflect.PointerTo(reflect.PointerTo(c.rtype)):
			target.Elem().Set(reflect.ValueOf(c.RowAny(row)))
			return nil
		}
	}
	switch d := dest.(type) {
	case *any:
		if isNil {
			return scanNull(dest)
		}
		*d = c.Row(row)
		return nil
	case sql.Scanner:
		if isNil {
			return scanNull(dest)
		}
		return d.Scan(c.Row(row))
	}
	scan := func(d any) error { return c.dictColumn.Scan(int(c.keys[row]), d) }
	if ok, err := scanIntoPointer(dest, isNil, scan); ok {
		return err
	}
	if isNil {
		return scanNullAs(dest, scan)
	}
	return scan(dest)
}

func (c *lowCardinalityAny) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return byTypeField(self, &c.column, t, c.rtype, c.rtype)
}

func (c *lowCardinalityNullableAny) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	access := byTypeField(self, &c.column, t, c.rtype, reflect.PointerTo(c.rtype))
	if t == c.rtype { // a NULL reads as the value below it
		access.read = func(p unsafe.Pointer, row int) {
			value, field := c.Row(row), reflect.NewAt(t, p).Elem()
			if value == nil { // of a dictionary that was not read
				field.SetZero()
				return
			}
			field.Set(reflect.ValueOf(value))
		}
	}
	return access
}

// byTypeField is valueField for a column with the types value and row, see nestedArray.
func byTypeField(col ColumnCore, base *column, t, value, row reflect.Type) fieldAccess {
	if t != value && t != row {
		return fieldAccess{}
	}
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) {
			setWithoutPointers(reflect.NewAt(t, p).Elem(), reflect.ValueOf(col.RowAny(row)))
		},
		add: func(p unsafe.Pointer, _ bool) error {
			err := col.AppendAny(reflect.NewAt(t, p).Elem().Interface())
			keepAppendErr(base, err)
			return err
		},
	}
}

// byTypeNames names the types of the values of such a column, for an error.
func byTypeNames(value, row reflect.Type) string {
	if value == row {
		return value.String()
	}
	return fmt.Sprintf("%s or %s", value, row)
}
