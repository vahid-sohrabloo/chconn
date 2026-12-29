package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDecimalWithScale(t *testing.T) {
	assert.Equal(t, "1.23", NewDecimal(123, 2).String())
	assert.Equal(t, "-0.005", NewDecimal(-5, 3).String())
	assert.Equal(t, "7", NewDecimal(7, 0).String())
	assert.Equal(t, "123e1", NewDecimal(123, -1).String())
	assert.Equal(t, "-5e-100", NewDecimal(-5, 100).String())
	assert.Equal(t, Decimal{Value: 123, Scale: 2}, NewDecimal(Decimal64FromFloat64(1.23, 2), 2))
}
