package column

import (
	"fmt"
	"math/bits"
	"reflect"
	"unsafe"

	"github.com/chconn-drivers/chconn/v4/types"
)

// decimalColumn is a column that can be of a Decimal of at most 18 digits, whose rows
// are types.Decimal as an any: their digits alone do not say what the value is.
type decimalColumn interface {
	// decimalKind points to the type of the column, which its header can change.
	decimalKind() *decimalType
	// decimalAt returns a row with its scale, and the zero value for a NULL.
	decimalAt(row int) types.Decimal
}

// isShort reports whether it is a Decimal of at most 18 digits.
func (t decimalType) isShort() bool { return t >= decimal32Type }

func (c *Base[T]) isDecimal() bool { return c.decimalType.isShort() }

func (c *Base[T]) decimalKind() *decimalType { return &c.decimalType }

// decimalAny is decimalAt for RowAny, which is faster for other types without it.
//
//go:noinline
func (c *Base[T]) decimalAny(row int) any { return c.decimalAt(row) }

func (c *Base[T]) decimalAt(row int) types.Decimal {
	v := c.Row(row)
	if c.decimalType == decimal32Type {
		return types.NewDecimal(types.Decimal64(*(*types.Decimal32)(unsafe.Pointer(&v))), c.getDecimalScale())
	}
	return types.NewDecimal(*(*types.Decimal64)(unsafe.Pointer(&v)), c.getDecimalScale())
}

func (c *BaseNullable[T]) isDecimal() bool { return c.dataColumn.isDecimal() }

func (c *BaseNullable[T]) decimalKind() *decimalType {
	if c.dataColumn == nil {
		return nil
	}
	return &c.dataColumn.decimalType
}

func (c *BaseNullable[T]) decimalAt(row int) types.Decimal {
	if c.RowIsNil(row) {
		return types.Decimal{}
	}
	return c.dataColumn.decimalAt(row)
}

// decimalAtP is decimalAt with nil for a NULL.
func (c *BaseNullable[T]) decimalAtP(row int) *types.Decimal {
	if c.RowIsNil(row) {
		return nil
	}
	d := c.dataColumn.decimalAt(row)
	return &d
}

// fromDecimal returns d as a value of the column, which has to have it exactly.
func (c *Base[T]) fromDecimal(d types.Decimal) (value T, err error) {
	if !c.isDecimal() {
		if len(c.columnHeader.ChType) == 0 {
			return value, fmt.Errorf("a %T needs the scale of the column, which has no type yet", d)
		}
		return value, fmt.Errorf("a %T can't be stored in a column of type %s", d, c.FullType())
	}
	precision, scale := c.params[0].(int), c.getDecimalScale()
	digits, ok := rescale(int64(d.Value), d.Scale, scale)
	if limit := pow10(precision); !ok || digits <= -limit || digits >= limit {
		return value, fmt.Errorf("the decimal %d with a scale of %d is not a %s", int64(d.Value), d.Scale, c.FullType())
	}
	if c.decimalType == decimal32Type {
		*(*int32)(unsafe.Pointer(&value)) = int32(digits)
	} else {
		*(*int64)(unsafe.Pointer(&value)) = digits
	}
	return value, nil
}

// rescale returns the digits of a decimal for another scale, and false if they do not fit.
func rescale(digits int64, from, to int) (int64, bool) {
	if from < 0 || from > 18 {
		return 0, false
	}
	if to < from {
		by := pow10(from - to)
		return digits / by, digits%by == 0
	}
	by := pow10(to - from)
	hi, lo := bits.Mul64(uint64(max(digits, -digits)), uint64(by))
	return digits * by, hi == 0 && lo < 1<<63
}

// pow10 returns 10 to the power of n, which is at most 18.
func pow10(n int) int64 {
	p := int64(1)
	for range n {
		p *= 10
	}
	return p
}

func (c *ArrayBase) base() *ArrayBase { return c }

// decimalItemsOf returns the decimalKind of the values in the Arrays of a column, or nil
// if they can't be a types.Decimal. A row is not the time to look for it.
func decimalItemsOf(item ColumnCore) *decimalType {
	if isNilColumn(item) {
		return nil
	}
	for range 2 { // an Array has at most three levels
		array, ok := item.(interface{ base() *ArrayBase })
		if !ok || isCustomColumn(item) {
			break
		}
		item = array.base().dataColumn
		if isNilColumn(item) {
			return nil
		}
	}
	if col, ok := item.(decimalColumn); ok && !isCustomColumn(item) {
		return col.decimalKind()
	}
	return nil
}

// hasDecimals reports whether decimalList returns a list.
func (c *ArrayBase) hasDecimals() bool { return c.decimalItems != nil && c.decimalItems.isShort() }

// decimalList returns the row of an Array of a Decimal as a list of types.Decimal, or of
// *types.Decimal with nullable. ok is false for an Array of anything else.
func (c *ArrayBase) decimalList(row int, nullable bool) (list any, ok bool) {
	if !c.hasDecimals() {
		return nil, false
	}
	return c.listOfDecimals(row, nullable), true
}

func (c *ArrayBase) listOfDecimals(row int, nullable bool) any {
	arrays := [3]*ArrayBase{c}
	levels := 1
	item := c.dataColumn
	for levels < len(arrays) {
		array, ok := item.(interface{ base() *ArrayBase })
		if !ok {
			break
		}
		arrays[levels] = array.base()
		item = arrays[levels].dataColumn
		levels++
	}
	col := item.(decimalColumn)
	if col, ok := col.(interface{ decimalAtP(row int) *types.Decimal }); ok && nullable {
		return listIn(arrays[:levels], row, col.decimalAtP)
	}
	return listIn(arrays[:levels], row, col.decimalAt)
}

// listIn returns the row of an Array in as many arrays as there are, of what item returns.
func listIn[E any](arrays []*ArrayBase, row int, item func(row int) E) any {
	list := func(row int) []E { return listOf(arrays[len(arrays)-1], row, item) }
	switch len(arrays) {
	case 1:
		return list(row)
	case 2:
		return listOf(arrays[0], row, list)
	}
	return listOf(arrays[0], row, func(row int) [][]E { return listOf(arrays[1], row, list) })
}

// listOf returns what item returns for each item of a row, nil if it has none.
func listOf[E any](c *ArrayBase, row int, item func(row int) E) []E {
	start, end := c.rowStart(row), c.rowStart(row+1)
	if start == end {
		return nil
	}
	list := make([]E, 0, end-start)
	for i := start; i < end; i++ {
		list = append(list, item(i))
	}
	return list
}

// isDecimalList reports whether t is types.Decimal, or a pointer or list of it.
func isDecimalList(t reflect.Type) bool {
	for t.Kind() == reflect.Slice || t.Kind() == reflect.Pointer {
		if t.Name() != "" {
			return false // it can hold itself
		}
		t = t.Elem()
	}
	return t == scaledDecimalType
}
