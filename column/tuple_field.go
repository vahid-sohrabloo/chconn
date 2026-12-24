package column

import (
	"fmt"
	"reflect"
	"time"
	"unsafe"
)

// fieldAccess moves values between a column and one field of a struct. p is the
// address of the field, which has the type fieldAccessFor was given.
//
// No method keeps p: a TupleOf gives the address of a variable on the stack.
type fieldAccess interface {
	// readField writes the first n rows to n fields that are stride bytes apart.
	readField(p unsafe.Pointer, stride uintptr, n int)
	rowField(p unsafe.Pointer, row int)
	appendField(p unsafe.Pointer)
	// tryField is appendField for a column that can refuse the value: it returns
	// the error, and the column is then as it was.
	tryField(p unsafe.Pointer) error
	fieldValue(p unsafe.Pointer) any
}

// rowAppender is what a fieldAccess uses of a column with values of type V.
type rowAppender[V any] interface {
	Row(row int) V
	Append(v V)
}

// typedField is the access of a column with values of type V.
type typedField[V any] struct {
	rowAppender[V]
	col ColumnCore
}

func (f *typedField[V]) readField(p unsafe.Pointer, stride uintptr, n int) {
	for i := range n {
		*(*V)(unsafe.Add(p, uintptr(i)*stride)) = f.Row(i)
	}
}

func (f *typedField[V]) rowField(p unsafe.Pointer, row int) { *(*V)(p) = f.Row(row) }
func (f *typedField[V]) appendField(p unsafe.Pointer)       { f.Append(*(*V)(p)) }
func (f *typedField[V]) fieldValue(p unsafe.Pointer) any    { return *(*V)(p) }

func (f *typedField[V]) tryField(p unsafe.Pointer) error {
	if c, ok := f.col.(tryAppender[V]); ok {
		return c.tryAppend(*(*V)(p))
	}
	return f.col.AppendAny(*(*V)(p))
}

// baseField is a typedField without the call through an interface.
type baseField[T BaseType] struct {
	typedField[T]
	base *Base[T]
}

func (f *baseField[T]) rowField(p unsafe.Pointer, row int) { *(*T)(p) = f.base.Row(row) }
func (f *baseField[T]) appendField(p unsafe.Pointer)       { f.base.Append(*(*T)(p)) }

// stringField is a typedField without the call through an interface.
type stringField[T ~string] struct {
	typedField[T]
	base *StringBase[T]
}

func (f *stringField[T]) rowField(p unsafe.Pointer, row int) { *(*T)(p) = f.base.Row(row) }
func (f *stringField[T]) appendField(p unsafe.Pointer)       { f.base.Append(*(*T)(p)) }

// valueField returns the access of self for a field of type t, or nil if self
// is not a column of t. V is the type of its Row and Append.
func valueField[V any](self ColumnCore, t reflect.Type) fieldAccess {
	if c, ok := self.(rowAppender[V]); ok && t == reflect.TypeFor[V]() {
		return &typedField[V]{c, self}
	}
	return nil
}

// pointerColumn is what a nullable column has for values of type P.
type pointerColumn[P any] interface {
	RowP(row int) P
	AppendP(v P)
}

type pointerRows[P any] struct{ pointerColumn[P] }

func (c pointerRows[P]) Row(row int) P { return c.RowP(row) }
func (c pointerRows[P]) Append(v P)    { c.AppendP(v) }

// nullableField is valueField for a column that also has RowP and AppendP, of P.
func nullableField[V, P any](self ColumnCore, t reflect.Type) fieldAccess {
	if c, ok := self.(pointerColumn[P]); ok && t == reflect.TypeFor[P]() {
		return &typedField[P]{pointerRows[P]{c}, self}
	}
	return valueField[V](self, t)
}

type anyRows struct{ ColumnCore }

func (c anyRows) Row(row int) any { return c.RowAny(row) }

// Append has no error to return. A TupleOf uses tryField for a field of
// type any.
func (c anyRows) Append(v any) { _ = c.AppendAny(v) }

// anyField is valueField for a column that can be without a typed Append.
func anyField(self ColumnCore, t reflect.Type) fieldAccess {
	if f := valueField[any](self, t); f != nil || t != reflect.TypeFor[any]() {
		return f
	}
	return &typedField[any]{anyRows{self}, self}
}

// reflectField is the access of a column of the user that has another type than
// the column it embeds, so no code of this package is compiled for that type.
type reflectField struct {
	col      ColumnCore
	typ      reflect.Type
	row, add reflect.Value
}

// newReflectField returns nil if self has no method pair for a field of type t.
func newReflectField(self ColumnCore, t reflect.Type) fieldAccess {
	v := reflect.ValueOf(self)
	for _, m := range [][2]reflect.Value{
		{v.MethodByName("Row"), v.MethodByName("Append")},
		{v.MethodByName("RowP"), v.MethodByName("AppendP")},
	} {
		if rowType(m[0]) == t && m[1].IsValid() && m[1].Type() == reflect.FuncOf([]reflect.Type{t}, nil, false) {
			return &reflectField{col: self, typ: t, row: m[0], add: m[1]}
		}
	}
	return nil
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

func (f *reflectField) at(p unsafe.Pointer) reflect.Value { return reflect.NewAt(f.typ, p).Elem() }

func (f *reflectField) readField(p unsafe.Pointer, stride uintptr, n int) {
	for i := range n {
		f.rowField(unsafe.Add(p, uintptr(i)*stride), i)
	}
}

func (f *reflectField) rowField(p unsafe.Pointer, row int) {
	f.at(p).Set(f.row.Call([]reflect.Value{reflect.ValueOf(row)})[0])
}

func (f *reflectField) appendField(p unsafe.Pointer) { f.add.Call([]reflect.Value{f.at(p)}) }

func (f *reflectField) tryField(p unsafe.Pointer) error {
	return f.col.AppendAny(f.at(p).Interface())
}

func (f *reflectField) fieldValue(p unsafe.Pointer) any { return f.at(p).Interface() }

// The fieldAccessFor methods. A column of the user that embeds one of these
// columns has its method too: self is the column of the user, so its own Row and
// Append are used.

func (c *Base[T]) fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess {
	if self == ColumnCore(c) && t == reflect.TypeFor[T]() {
		return &baseField[T]{typedField[T]{c, c}, c}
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
			return &stringField[T]{typedField[T]{c, c}, c}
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
