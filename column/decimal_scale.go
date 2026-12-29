package column

import (
	"fmt"
	"reflect"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// dynamicMember returns a new column for the values of a Go type, or of a decimalKey.
func dynamicMember(rtype reflect.Type) (ColumnCore, error) {
	if rtype.Kind() != reflect.Array || rtype.Elem() != scaledDecimalType {
		return type2Column(rtype, 0, false)
	}
	col := New[types.Decimal64]()
	err := col.SetColumnHeader(ColumnHeader{ChType: fmt.Appendf(nil, "Decimal(18, %d)", rtype.Len())})
	return col, err
}

var scaledDecimalType = reflect.TypeFor[types.Decimal]()

// decimalKeys has the key of each scale: an array type of that length.
var decimalKeys = func() (keys [19]reflect.Type) {
	for scale := range keys {
		keys[scale] = reflect.ArrayOf(scale, scaledDecimalType)
	}
	return keys
}()

// decimalKey returns what a Decimal member column takes for value, a types.Decimal or a
// pointer to one that is not nil, and the key of that column in columnsAppend. The key
// stands for the scale, as each scale has a column of its own.
func decimalKey(value any) (types.Decimal64, reflect.Type, error) {
	d, ok := value.(types.Decimal)
	if !ok {
		d = reflect.ValueOf(value).Elem().Interface().(types.Decimal)
	}
	const limit = 1_000_000_000_000_000_000 // 18 digits
	if d.Scale < 0 || d.Scale >= len(decimalKeys) {
		return 0, nil, fmt.Errorf("a types.Decimal has a scale of 0 to 18, not %d", d.Scale)
	}
	if d.Value <= -limit || d.Value >= limit {
		return 0, nil, fmt.Errorf("a types.Decimal has at most 18 digits: %d", int64(d.Value))
	}
	return d.Value, decimalKeys[d.Scale], nil
}

// isNilDecimal reports whether value, a types.Decimal or a pointer to one, is nil.
func isNilDecimal(value any) bool {
	v := reflect.ValueOf(value)
	return v.Kind() == reflect.Pointer && v.IsNil()
}
