package chconn

import (
	"database/sql"
	"reflect"
	"strings"
	"sync"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// valueTypes has for each struct type what isValue returned.
var valueTypes sync.Map

// isValueOf reports whether the struct t is the value of the only one of the columns, and
// not a row. A struct with one field, for that column, is a row, whatever else it is.
func isValueOf(t reflect.Type, columns []column.ColumnCore) bool {
	if len(columns) != 1 {
		return false
	}
	is, ok := valueTypes.Load(t)
	if !ok {
		is, _ = valueTypes.LoadOrStore(t, isValue(t))
	}
	if !is.(bool) {
		return false
	}
	fields, matches := 0, false
	for field := range t.Fields() {
		name, tagged := field.Tag.Lookup(structTagKey)
		name, _, _ = strings.Cut(name, ",")
		if !field.IsExported() || name == "-" {
			continue
		}
		if !tagged {
			name = field.Name
		}
		fields++
		matches = fieldPosByName(columns, name) != -1
	}
	return fields != 1 || !matches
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
