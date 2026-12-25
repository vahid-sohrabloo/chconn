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
	values *anyColumn
}

// anyColumn is a Column[T] as a Column[any].
type anyColumn struct {
	ColumnCore
	row func(row int) any
	add func(v any)
	// addItems appends the n values from items to c, and readItems sets them to those
	// of the keys: []T, or with pointers []*T. The values are not made an any.
	addItems  func(c *LowCardinality[any], items unsafe.Pointer, n int, pointers bool)
	readItems func(items unsafe.Pointer, dict []any, keys []uint32, pointers bool)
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
		addItems: func(c *LowCardinality[any], items unsafe.Pointer, n int, pointers bool) {
			c.preHookAppendMulti(n)
			size := unsafe.Sizeof(*new(T))
			if pointers {
				size = unsafe.Sizeof(items)
			}
			for i := range n {
				item := unsafe.Add(items, uintptr(i)*size)
				var value *T
				if !pointers {
					value = (*T)(item)
				} else if value = *(**T)(item); value == nil {
					c.keys = append(c.keys, 0)
					continue
				}
				key, ok := c.dict[*value]
				if !ok {
					key = c.dictKey(*value)
				}
				if c.nullable {
					key++
				}
				c.keys = append(c.keys, key)
			}
			c.numRow += n
		},
		readItems: func(items unsafe.Pointer, dict []any, keys []uint32, pointers bool) {
			if !pointers {
				values := unsafe.Slice((*T)(items), len(keys))
				for i, key := range keys {
					values[i], _ = dict[key].(T) // nil in a dictionary that was not read
				}
				return
			}
			values := unsafe.Slice((**T)(items), len(keys))
			for i, key := range keys {
				values[i] = nil
				if key != 0 {
					value, _ := dict[key].(T)
					values[i] = &value
				}
			}
		},
	}
}

// lowCardinalityItems reads and appends values of a column where they are.
type lowCardinalityItems struct {
	col    *LowCardinality[any]
	values *anyColumn
}

// lowCardinalityItemsOf returns nil for a column that is not a LowCardinality made here.
func lowCardinalityItemsOf(col ColumnCore) *lowCardinalityItems {
	switch c := col.(type) {
	case *lowCardinalityAny:
		return &lowCardinalityItems{&c.LowCardinality, c.values}
	case *lowCardinalityNullableAny:
		return &lowCardinalityItems{&c.LowCardinality, c.values}
	}
	return nil
}

func (l *lowCardinalityItems) read(items unsafe.Pointer, start, n int, pointers bool) {
	l.values.readItems(items, l.col.readDict, l.col.keys[start:start+n], pointers)
}

func (l *lowCardinalityItems) add(items unsafe.Pointer, n int, pointers bool) {
	l.values.addItems(l.col, items, n, pointers)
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
		c := &lowCardinalityNullableAny{LowCardinalityNullable: *NewLCNullable[any](dict), values: dict}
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

func (c *lowCardinalityNullableAny) canAppend(value any) bool {
	if p, ok := value.(*any); ok && p == nil {
		return false // it is not the *T of a NULL
	}
	return c.LowCardinalityNullable.canAppend(value)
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
		if v.Type().Elem() == c.rtype {
			c.values.addItems(&c.LowCardinality, v.UnsafePointer(), 1, false)
			return nil
		}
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
				lowCardinalityItemsOf(c).read(target.UnsafePointer(), row, 1, false)
			}
			return nil
		case reflect.PointerTo(reflect.PointerTo(c.rtype)):
			lowCardinalityItemsOf(c).read(target.UnsafePointer(), row, 1, true)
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

func (c *lowCardinalityAny) fieldAccessFor(_ ColumnCore, t reflect.Type) fieldAccess {
	if t != c.rtype {
		return fieldAccess{}
	}
	return lowCardinalityItemsOf(c).fieldAccess(false)
}

func (c *lowCardinalityNullableAny) fieldAccessFor(_ ColumnCore, t reflect.Type) fieldAccess {
	if t != c.rtype && t != reflect.PointerTo(c.rtype) {
		return fieldAccess{}
	}
	return lowCardinalityItemsOf(c).fieldAccess(t != c.rtype)
}

func (l *lowCardinalityItems) fieldAccess(pointers bool) fieldAccess {
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) { l.read(p, row, 1, pointers) },
		add: func(p unsafe.Pointer, _ bool) error {
			l.add(p, 1, pointers)
			return nil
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
