package chconn

import (
	"database/sql"
	"reflect"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// isValue reports whether the struct t is the value of a column, and not a row.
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
