package types

import "strconv"

// Decimal is a decimal number with its scale: Value 123 with Scale 2 is 1.23. A Dynamic
// column, or a path without a type in a JSON, stores it as a Decimal(18, Scale).
type Decimal struct {
	Value Decimal64
	Scale int
}

// NewDecimal returns value with scale digits after the point. Its column refuses it when
// the scale is not between 0 and 18, or when value has more than 18 digits.
func NewDecimal(value Decimal64, scale int) Decimal {
	return Decimal{Value: value, Scale: scale}
}

// String returns the number, such as 1.23, or 123e-20 with a scale that no column has.
func (d Decimal) String() string {
	if d.Scale < 0 || d.Scale > 18 {
		return strconv.FormatInt(int64(d.Value), 10) + "e" + strconv.Itoa(-d.Scale)
	}
	return d.Value.String(d.Scale)
}
