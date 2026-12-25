package column

import (
	"fmt"
	"reflect"
	"time"
	"unsafe"
)

// fieldAccess moves values between a column and one field of a struct. It is only
// two functions, as code for each type of value that a column can have is much of
// what the package takes to compile.
//
// The zero value is that of a column that does not have the type of the field.
type fieldAccess struct {
	// read and add get the address of the field, which has the type fieldAccessFor
	// was given. They do not keep it: a TupleOf gives that of a variable on the
	// stack.
	read func(p unsafe.Pointer, row int)
	// add appends the field. With try, which it takes only when tries is set, it
	// returns the error of a value that the column refuses, and the column is then
	// as it was.
	add   func(p unsafe.Pointer, try bool) error
	tries bool
}

// readField writes the first n rows to n fields that are stride bytes apart.
func (f *tupleField) readField(p unsafe.Pointer, stride uintptr, n int) {
	for i := range n {
		f.read(unsafe.Add(p, uintptr(i)*stride), i)
	}
}

func (f *tupleField) rowField(p unsafe.Pointer, row int) { f.read(p, row) }
func (f *tupleField) appendField(p unsafe.Pointer)       { _ = f.add(p, false) }

func (f *tupleField) tryField(p unsafe.Pointer) error {
	if f.tries {
		return f.add(p, true)
	}
	return f.col.AppendAny(f.fieldValue(p))
}

func (f *tupleField) fieldValue(p unsafe.Pointer) any {
	return reflect.NewAt(f.typ, p).Elem().Interface()
}

// valueField returns the access of self for a field of type t, if self is a
// column of t. V is the type of its Row and Append.
func valueField[V any](self ColumnCore, t reflect.Type) fieldAccess {
	if t != reflect.TypeFor[V]() {
		return fieldAccess{}
	}
	c, ok := self.(interface {
		Row(row int) V
		Append(v V)
	})
	if !ok {
		return fieldAccess{}
	}
	tryer, tries := self.(tryAppender[V])
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) { *(*V)(p) = c.Row(row) },
		add: func(p unsafe.Pointer, try bool) error {
			if try {
				return tryer.tryAppend(*(*V)(p))
			}
			c.Append(*(*V)(p))
			return nil
		},
		tries: tries,
	}
}

// nullableField is valueField for a column that also has RowP and AppendP, of P.
func nullableField[V, P any](self ColumnCore, t reflect.Type) fieldAccess {
	if t != reflect.TypeFor[P]() {
		return valueField[V](self, t)
	}
	c, ok := self.(interface {
		RowP(row int) P
		AppendP(v P)
	})
	if !ok {
		return valueField[V](self, t)
	}
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) { *(*P)(p) = c.RowP(row) },
		add: func(p unsafe.Pointer, _ bool) error {
			c.AppendP(*(*P)(p))
			return nil
		},
	}
}

// anyField is valueField for a column that can be without a typed Append.
func anyField(self ColumnCore, t reflect.Type) fieldAccess {
	if f := valueField[any](self, t); f.read != nil || t != reflect.TypeFor[any]() {
		return f
	}
	return fieldAccess{
		read: func(p unsafe.Pointer, row int) { *(*any)(p) = self.RowAny(row) },
		add:  func(p unsafe.Pointer, _ bool) error { return self.AppendAny(*(*any)(p)) },
	}
}

// reflectAccess is the access of a column of the user that has another type than
// the column it embeds, so no code of this package is compiled for that type. The
// zero value is that of a self without a method pair for a field of type t.
func reflectAccess(self ColumnCore, t reflect.Type) fieldAccess {
	switch self.(type) {
	case *lowCardinalityAny, *lowCardinalityNullableAny:
		return fieldAccess{} // their methods take any, but not each value is of their type
	}
	v := reflect.ValueOf(self)
	for _, m := range [][2]reflect.Value{
		{v.MethodByName("Row"), v.MethodByName("Append")},
		{v.MethodByName("RowP"), v.MethodByName("AppendP")},
	} {
		if rowType(m[0]) == t && m[1].IsValid() && m[1].Type() == reflect.FuncOf([]reflect.Type{t}, nil, false) {
			return fieldAccess{
				read: func(p unsafe.Pointer, row int) {
					reflect.NewAt(t, p).Elem().Set(m[0].Call([]reflect.Value{reflect.ValueOf(row)})[0])
				},
				add: func(p unsafe.Pointer, _ bool) error {
					m[1].Call([]reflect.Value{reflect.NewAt(t, p).Elem()})
					return nil
				},
			}
		}
	}
	return fieldAccess{}
}

// rowType returns what a Row or RowP method returns, or nil if it is not one.
func rowType(row reflect.Value) reflect.Type {
	if !row.IsValid() {
		return nil
	}
	t := row.Type()
	if t.NumIn() != 1 || t.In(0) != reflect.TypeFor[int]() || t.NumOut() != 1 {
		return nil
	}
	return t.Out(0)
}

// fieldTypes names the types of the values of a column, for an error.
func fieldTypes(col ColumnCore) string {
	switch c := col.(type) {
	case *nestedArray:
		return byTypeNames(c.value, c.row)
	case *lowCardinalityAny:
		return byTypeNames(c.rtype, c.rtype)
	case *lowCardinalityNullableAny:
		return byTypeNames(c.rtype, reflect.PointerTo(c.rtype))
	}
	v := reflect.ValueOf(col)
	row, rowP := rowType(v.MethodByName("Row")), rowType(v.MethodByName("RowP"))
	switch {
	case row == nil:
		return "any"
	case rowP == nil:
		return row.String()
	}
	return fmt.Sprintf("%s or %s", row, rowP)
}

// The fieldAccessFor methods. A column of the user that embeds one of these
// columns has its method too: self is the column of the user, so its own Row and
// Append are used.

func (c *Base[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	if self == ColumnCore(c) && t == reflect.TypeFor[T]() {
		// Without the calls through an interface.
		return fieldAccess{
			read: func(p unsafe.Pointer, row int) { *(*T)(p) = c.Row(row) },
			add: func(p unsafe.Pointer, _ bool) error {
				c.Append(*(*T)(p))
				return nil
			},
		}
	}
	return valueField[T](self, t)
}

func (c *BaseNullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[T, *T](self, t)
}

func (c *Date[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[time.Time](self, t)
}

func (c *DateNullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[time.Time, *time.Time](self, t)
}

func (c *StringBase[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	switch self.(type) {
	case *String, *StringBase[T]:
		if t == reflect.TypeFor[T]() {
			// Without the calls through an interface.
			return fieldAccess{
				read: func(p unsafe.Pointer, row int) { *(*T)(p) = c.Row(row) },
				add: func(p unsafe.Pointer, _ bool) error {
					c.Append(*(*T)(p))
					return nil
				},
			}
		}
	}
	return valueField[T](self, t)
}

func (c *StringNullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[T, *T](self, t)
}

func (c *FixedString) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[string](self, t)
}

func (c *FixedStringNullable) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[string, *string](self, t)
}

func (c *LowCardinality[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *LowCardinalityNullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[T, *T](self, t)
}

func (c *Nothing) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[NothingData](self, t)
}

func (c *NothingNullable) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[NothingData, *NothingData](self, t)
}

func (c *ArrayBase) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *Array[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[[]T](self, t)
}

func (c *Array2[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[[][]T](self, t)
}

func (c *Array3[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[[][][]T](self, t)
}

func (c *ArrayNullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[[]T, []*T](self, t)
}

func (c *Array2Nullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[[][]T, [][]*T](self, t)
}

func (c *Array3Nullable[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[[][][]T, [][][]*T](self, t)
}

func (c *MapBase) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *Map[K, V]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[map[K]V](self, t)
}

func (c *MapNullable[K, V]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return nullableField[map[K]V, map[K]*V](self, t)
}

func (c *Variant) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *SharedVariant) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *Dynamic) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *JSON) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *Tuple) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return anyField(self, t)
}

func (c *Tuple1[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *Tuple2[T, T1, T2]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *Tuple3[T, T1, T2, T3]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *Tuple4[T, T1, T2, T3, T4]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *Tuple5[T, T1, T2, T3, T4, T5]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}

func (c *TupleOf[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	return valueField[T](self, t)
}
