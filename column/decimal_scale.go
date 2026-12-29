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

// decimalKey returns what a Decimal member column takes for value, a types.Decimal or a
// pointer to one that is not nil, and the key of that column in columnsAppend. The key
// stands for the scale, as each scale has a column of its own.
func decimalKey(value any) (types.Decimal64, reflect.Type, error) {
	d, ok := value.(types.Decimal)
	if !ok {
		d = *value.(*types.Decimal)
	}
	const limit = 1_000_000_000_000_000_000 // 18 digits
	if d.Scale < 0 || d.Scale > 18 {
		return 0, nil, fmt.Errorf("a types.Decimal has a scale of 0 to 18, not %d", d.Scale)
	}
	if d.Value <= -limit || d.Value >= limit {
		return 0, nil, fmt.Errorf("a types.Decimal has at most 18 digits: %d", int64(d.Value))
	}
	return d.Value, reflect.ArrayOf(d.Scale, scaledDecimalType), nil
}

func isNilDecimal(value any) bool {
	p, ok := value.(*types.Decimal)
	return ok && p == nil
}
