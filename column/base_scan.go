package column

import (
	"database/sql"
	"reflect"
	"unsafe"

	"github.com/chconn-drivers/chconn/v4/types"
)

//nolint:gocyclo
func (c *Base[T]) Scan(row int, dest any) error {
	switch dest := dest.(type) {
	case *T:
		*dest = c.Row(row)
		return nil
	case **T:
		*dest = new(T)
		**dest = c.Row(row)
		return nil
	case *float32:
		if c.kind == reflect.Int32 && c.decimalType == decimal32Type {
			v := c.Row(row)
			*dest = float32((*types.Decimal32)(unsafe.Pointer(&v)).Float64(c.getDecimalScale()))
			return nil
		}
	case **float32:
		if c.kind == reflect.Int32 && c.decimalType == decimal32Type {
			if *dest == nil {
				*dest = new(float32)
			}
			v := c.Row(row)
			**dest = float32((*types.Decimal32)(unsafe.Pointer(&v)).Float64(c.getDecimalScale()))
			return nil
		}
	case *float64:
		if c.kind == reflect.Int64 && c.decimalType == decimal64Type {
			v := c.Row(row)
			*dest = (*types.Decimal64)(unsafe.Pointer(&v)).Float64(c.getDecimalScale())
			return nil
		}
	case **float64:
		if c.kind == reflect.Int64 && c.decimalType == decimal64Type {
			if *dest == nil {
				*dest = new(float64)
			}
			v := c.Row(row)
			**dest = (*types.Decimal64)(unsafe.Pointer(&v)).Float64(c.getDecimalScale())
			return nil
		}
	case *types.Decimal:
		if c.isDecimal() {
			*dest = c.decimalAt(row)
			return nil
		}
	case **types.Decimal:
		if c.isDecimal() {
			d := c.decimalAt(row)
			*dest = &d
			return nil
		}
	case *any:
		*dest = c.RowAny(row)
		return nil
	case sql.Scanner:
		if c.isDecimal() {
			return dest.Scan(c.decimalAt(row).String()) // what a database/sql/driver.Value has for it
		}
		return dest.Scan(c.Row(row))
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "*" + c.rtype.String(),
	}
}

func (c *Base[T]) getDecimalScale() int {
	scale := 0
	if len(c.params) >= 2 {
		scale = c.params[1].(int)
	}
	return scale
}
