package chconn

import (
	"database/sql"
	"reflect"
	"sync"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// rowIsValue has for each struct type and column name what isValueOf returned.
var rowIsValue sync.Map

// isValueOf reports whether the struct t is the value of the only one of the columns, and
// not a row. A struct with the fields for the columns is a row, whatever else it is.
func isValueOf(t reflect.Type, columns []column.ColumnCore) bool {
	if len(columns) != 1 {
		return false
	}
	key := namedStructFieldsKey{t: t, colNames: joinFieldNames(columns)}
	if is, ok := rowIsValue.Load(key); ok {
		return is.(bool)
	}
	fields, err := lookupNamedStructFields(t, columns)
	is := (err != nil || fields.missingField != "") && isValue(t)
	rowIsValue.Store(key, is)
	return is
}

// isValue reports whether the struct t can be the value of a column.
func isValue(t reflect.Type) bool {
	switch t {
	case reflect.TypeFor[types.Decimal](), reflect.TypeFor[types.Decimal128](), reflect.TypeFor[types.Decimal256](),
		reflect.TypeFor[types.Int128](), reflect.TypeFor[types.Int256](),
		reflect.TypeFor[types.Uint128](), reflect.TypeFor[types.Uint256]():
		return true
	}
	exported := false
	for field := range t.Fields() {
		if field.Anonymous {
			return false // its fields and methods are also those of t
		}
		exported = exported || field.IsExported()
	}
	return !exported && t.NumField() > 0 || reflect.PointerTo(t).Implements(reflect.TypeFor[sql.Scanner]())
}
