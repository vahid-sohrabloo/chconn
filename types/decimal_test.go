package types

import (
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDecimal(t *testing.T) {
	d32 := Decimal32(12_234)
	assert.Equal(t, d32.Float64(3), float64(12.234))
	d64 := Decimal64(12_234)
	assert.Equal(t, d64.Float64(3), float64(12.234))
	assert.Equal(t, Decimal32FromFloat64(12.2334, 3), Decimal32(12233))
	assert.Equal(t, Decimal64FromFloat64(12.2334, 3), Decimal64(12233))
}

func TestDecimal32(t *testing.T) {
	d := Decimal32(0)
	assert.Equal(t, "0", string(d.Append(3, []byte{})))
	assert.Equal(t, "0", d.String(3))
	assert.Equal(t, float64(0), d.Float64(3))

	d = Decimal32(12_234)
	assert.Equal(t, "12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "12.234", d.String(3))

	d = Decimal32(12_234_890)
	assert.Equal(t, "12234.89", string(d.Append(3, []byte{})))
	assert.Equal(t, "12234.89", d.String(3))

	d = Decimal32(-12_234)
	assert.Equal(t, "-12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "-12.234", d.String(3))

	d = Decimal32(3)
	assert.Equal(t, "0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.003", d.String(3))

	d = Decimal32(30)
	assert.Equal(t, "0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.03", d.String(3))

	d = Decimal32(-3)
	assert.Equal(t, "-0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.003", d.String(3))

	d = Decimal32(-30)
	assert.Equal(t, "-0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.03", d.String(3))

	d = Decimal32(-30000)
	assert.Equal(t, "-30", string(d.Append(3, []byte{})))
	assert.Equal(t, "-30", d.String(3))
}

func TestDecimal64(t *testing.T) {
	d := Decimal64(0)
	assert.Equal(t, "0", string(d.Append(3, []byte{})))
	assert.Equal(t, "0", d.String(3))
	assert.Equal(t, float64(0), d.Float64(3))

	d = Decimal64(12_234)
	assert.Equal(t, "12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "12.234", d.String(3))

	d = Decimal64(12_234_567_890)
	assert.Equal(t, "12234567.89", string(d.Append(3, []byte{})))
	assert.Equal(t, "12234567.89", d.String(3))

	d = Decimal64(-12_234)
	assert.Equal(t, "-12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "-12.234", d.String(3))

	d = Decimal64(3)
	assert.Equal(t, "0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.003", d.String(3))

	d = Decimal64(30)
	assert.Equal(t, "0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.03", d.String(3))

	d = Decimal64(-3)
	assert.Equal(t, "-0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.003", d.String(3))

	d = Decimal64(-30)
	assert.Equal(t, "-0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.03", d.String(3))

	d = Decimal64(-30000)
	assert.Equal(t, "-30", string(d.Append(3, []byte{})))
	assert.Equal(t, "-30", d.String(3))
}

func TestDecimal128(t *testing.T) {
	d := Decimal128(Int128From64(0))
	assert.Equal(t, "0", string(d.Append(3, []byte{})))
	assert.Equal(t, "0", d.String(3))
	assert.Equal(t, float64(0), d.Float64(3))

	d = Decimal128(Int128From64(12_234))
	assert.Equal(t, "12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "12.234", d.String(3))

	assert.Equal(t, 12.234, d.Float64(3))

	d = Decimal128(Int128From64(12_234_567_890))
	assert.Equal(t, "12234567.89", string(d.Append(3, []byte{})))
	assert.Equal(t, "12234567.89", d.String(3))

	d = Decimal128(Int128From64(-12_234))
	assert.Equal(t, "-12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "-12.234", d.String(3))

	d = Decimal128(Int128From64(3))
	assert.Equal(t, "0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.003", d.String(3))

	d = Decimal128(Int128From64(30))
	assert.Equal(t, "0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.03", d.String(3))

	d = Decimal128(Int128From64(-3))
	assert.Equal(t, "-0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.003", d.String(3))

	d = Decimal128(Int128From64(-30))
	assert.Equal(t, "-0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.03", d.String(3))

	d = Decimal128(Int128From64(-30000))
	assert.Equal(t, "-30", string(d.Append(3, []byte{})))
	assert.Equal(t, "-30", d.String(3))
	assert.Equal(t, "-30", d.ToInt128(3).String())
}

func TestDecimal256(t *testing.T) {
	d := Decimal256(Int256From64(0))
	assert.Equal(t, "0", string(d.Append(3, []byte{})))
	assert.Equal(t, "0", d.String(3))
	assert.Equal(t, float64(0), d.Float64(3))

	d = Decimal256(Int256From64(12_234))
	assert.Equal(t, "12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "12.234", d.String(3))
	assert.Equal(t, 12.234, d.Float64(3))

	d = Decimal256(Int256From64(12_234_567_890))
	assert.Equal(t, "12234567.89", string(d.Append(3, []byte{})))
	assert.Equal(t, "12234567.89", d.String(3))

	d = Decimal256(Int256From64(-12_234))
	assert.Equal(t, "-12.234", string(d.Append(3, []byte{})))
	assert.Equal(t, "-12.234", d.String(3))

	d = Decimal256(Int256From64(3))
	assert.Equal(t, "0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.003", d.String(3))

	d = Decimal256(Int256From64(30))
	assert.Equal(t, "0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "0.03", d.String(3))

	d = Decimal256(Int256From64(-3))
	assert.Equal(t, "-0.003", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.003", d.String(3))

	d = Decimal256(Int256From64(-30))
	assert.Equal(t, "-0.03", string(d.Append(3, []byte{})))
	assert.Equal(t, "-0.03", d.String(3))

	d = Decimal256(Int256From64(-30000))
	assert.Equal(t, "-30", string(d.Append(3, []byte{})))
	assert.Equal(t, "-30", d.String(3))
	assert.Equal(t, "-30", d.ToInt256(3).String())
}

func TestDecimalBelowOne(t *testing.T) {
	assert.Equal(t, "0.5", Decimal32(5).String(1))
	assert.Equal(t, "-0.5", Decimal64(-5).String(1))
	assert.Equal(t, "0.23", Decimal64(23).String(2))
	assert.Equal(t, "0.05", Decimal64(5).String(2))
	assert.Equal(t, "x-0.23", string(Decimal128(Int128From64(-23)).Append(2, []byte("x"))))
	assert.Equal(t, "0.23", Decimal256(Int256From64(23)).String(2))
}

// 1.15 * 100 is 114.99999999999999 as a float64.
func TestDecimalFromFloat64Rounds(t *testing.T) {
	assert.Equal(t, Decimal32(115), Decimal32FromFloat64(1.15, 2))
	assert.Equal(t, Decimal64(-115), Decimal64FromFloat64(-1.15, 2))
	assert.Equal(t, Decimal64(1), Decimal64FromFloat64(0.005, 2))
	assert.Equal(t, Decimal64(0), Decimal64FromFloat64(0.004, 2))
	for i := range Decimal64(100_000) {
		if got := Decimal64FromFloat64(i.Float64(2), 2); got != i {
			t.Fatalf("%d became %d", i, got)
		}
	}
}

func TestWideDecimalFloat64(t *testing.T) {
	big1 := new(big.Int).Exp(big.NewInt(10), big.NewInt(30), nil)
	d128, d256 := Decimal128(Int128FromBig(big1)), Decimal256(Int256FromBig(big1))
	assert.InDelta(t, 1e28, d128.Float64(2), 1e13)
	assert.InDelta(t, 1e28, d256.Float64(2), 1e13)
	assert.InDelta(t, 1e10, d128.Float64(20), 1e-3)
	assert.InDelta(t, -1.23, Decimal128(Int128From64(-123)).Float64(2), 0)
	assert.InDelta(t, -1.23, Decimal256(Int256From64(-123)).Float64(2), 0)
	assert.InDelta(t, 1.23, Decimal256(Int256From64(123)).Float64(2), 0)
}

// The lowest words of these are zero.
func TestWideDecimalFloat64Powers(t *testing.T) {
	assert.InDelta(t, -math.Pow(2, 64), Decimal128(Int128{Hi: -1}).Float64(0), 0)
	assert.InDelta(t, -math.Pow(2, 127), Decimal128(Int128{Hi: math.MinInt64}).Float64(0), 0)
	low := Decimal256(Int256{Hi: Int128From64(-1), Lo: Uint128{Hi: math.MaxUint64}})
	assert.InDelta(t, -math.Pow(2, 64), low.Float64(0), 0)
	assert.InDelta(t, -math.Pow(2, 192), Decimal256(Int256{Hi: Int128{Hi: -1}}).Float64(0), 0)
}

func TestDecimal256SmallestValue(t *testing.T) {
	assert.Equal(t, "0."+strings.Repeat("0", 75)+"1", Decimal256(Int256From64(1)).String(76))
	assert.Equal(t, "-0."+strings.Repeat("0", 67)+"23", Decimal256(Int256From64(-23)).String(69))
}
