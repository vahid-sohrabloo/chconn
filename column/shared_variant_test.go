package column

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/netip"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/chconn-drivers/chconn/v4/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sharedHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	require.NoError(t, err)
	return b
}

// The bytes are values a ClickHouse 26.8 server wrote to the shared variant of
// a Dynamic(max_types=0) column.
var sharedVariantCases = []struct {
	name string
	hex  string
	want any
}{
	{"Int8", "07 fb", int8(-5)},
	{"String", "15 05 68656c6c6f", "hello"},
	{"IPv6", "29 20010db8000000000000000000000001", types.IPv6FromAddr(netip.MustParseAddr("2001:db8::1"))},
	{"IPv4", "28 04030201", types.IPv4FromAddr(netip.MustParseAddr("1.2.3.4"))},
	{"UUID", "1d efcdab8967452301efcdab8967452301",
		types.UUIDFromBigEndian([16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef})},
	{"Array(String)", "1e 15 02 0161 026263", []any{"a", "bc"}},
	{"Array(Nullable(Int32))", "1e 23 09 02 01 00 03000000", []any{nil, int32(3)}},
	{"Array(Array(UInt8))", "1e 1e 01 02 01 01 00", []any{[]any{uint8(1)}, []any{}}},
	{"Map(String, Int32)", "27 15 09 01 01 6b 07000000", map[any]any{"k": int32(7)}},
	{"LowCardinality(String)", "26 15 02 6c63", "lc"},
	{"Array(LowCardinality(Nullable(String)))", "1e 26 23 15 02 00 01 78 01", []any{"x", nil}},
	{"FixedString(3)", "16 03 616200", "ab\x00"},
	{"Enum8", "17 02 01 62 fe 01 61 01 fe", int8(-2)},
	{"Enum16", "18 01 01 7a 2c01 2c01", int16(300)},
	{"Int128", "0b fdffffffffffffffffffffffffffffff", types.Int128{Lo: 0xfffffffffffffffd, Hi: -1}},
	{"UInt128", "05 05000000000000000000000000000000", types.Uint128{Lo: 5}},
	{"Int256", "0c feffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		types.Int256{Lo: types.Uint128{Lo: 0xfffffffffffffffe, Hi: 0xffffffffffffffff},
			Hi: types.Int128{Lo: 0xffffffffffffffff, Hi: -1}}},
	{"UInt256", "06 0600000000000000000000000000000000000000000000000000000000000000",
		types.Uint256{Lo: types.Uint128{Lo: 6}}},
	{"Decimal32(9, 2)", "19 09 02 96000000", types.NewDecimal(150, 2)},
	{"Decimal64(18, 3)", "1a 12 03 c7cfffffffffffff", types.NewDecimal(-12345, 3)},
	{"Decimal128(38, 4)", "1b 26 04 68c5ffffffffffffffffffffffffffff",
		types.Decimal128{Lo: 0xffffffffffffc568, Hi: -1}},
	{"Decimal256(76, 5)", "1c 4c 05 e86e030000000000000000000000000000000000000000000000000000000000",
		types.Decimal256{Lo: types.Uint128{Lo: 0x36ee8}}},
	{"Array(Variant(String, UInt64))", "1e 2a 02 15 04 03 01 2a00000000000000 00 0171 ff",
		[]any{uint64(42), "q", nil}},
	{"Tuple(a UInt8, b String)", "20 02 0161 01 0162 15 01 0173", []any{uint8(1), "s"}},
	{"Tuple(UInt8, String)", "1f 02 01 15 01 0178", []any{uint8(1), "x"}},
	{"Bool", "2d 01", true},
	{"Float32", "0d 0000c03f", float32(1.5)},
	{"Date", "0f 0c4d", time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)},
	{"Date32", "10 229cffff", time.Date(1900, 1, 2, 0, 0, 0, 0, time.UTC)},
	{"DateTime('UTC')", "12 03 555443 257d9365", time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)},
	{"DateTime64(3, 'UTC')", "14 03 03 555443 2edb20c88c010000",
		time.Date(2024, 1, 2, 3, 4, 5, 678000000, time.UTC)},
	{"DateTime64(3)", "13 03 2edb20c88c010000", time.Date(2024, 1, 2, 3, 4, 5, 678000000, time.UTC)},
	{"Nothing", "00", nil},
}

func TestSharedVariantDecode(t *testing.T) {
	for _, tc := range sharedVariantCases {
		t.Run(tc.name, func(t *testing.T) {
			var got any
			var err error
			require.NotPanics(t, func() { got, err = decodeSharedValue(sharedHex(t, tc.hex), nil) })
			require.NoError(t, err)
			if want, ok := tc.want.(time.Time); ok {
				gotTime, ok := got.(time.Time)
				require.True(t, ok, "got %T", got)
				assert.True(t, want.Equal(gotTime), "want %v, got %v", want, gotTime)
				return
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSharedVariantDecodeDateTimeZone(t *testing.T) {
	got, err := decodeSharedValue(sharedHex(t, "12 0b 417369612f54656872616e ed4b9365"), nil)
	require.NoError(t, err)
	tm, ok := got.(time.Time)
	require.True(t, ok)
	assert.Equal(t, "Asia/Tehran", tm.Location().String())
	assert.Equal(t, "2024-01-02 03:04:05", tm.Format(time.DateTime))
}

func TestSharedVariantDecodeTruncated(t *testing.T) {
	for _, tc := range sharedVariantCases {
		full := sharedHex(t, tc.hex)
		for n := range len(full) {
			require.NotPanics(t, func() {
				_, err := decodeSharedValue(full[:n], nil)
				assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "%s cut to %d bytes", tc.name, n)
			}, "%s cut to %d bytes", tc.name, n)
		}
	}
}

func TestSharedVariantDecodeInvalid(t *testing.T) {
	deep := strings.Repeat("1e", 100) + "01 00"
	for _, tc := range []struct {
		name, hex, err string
	}{
		{"trailing bytes", "07 fb 00", "after"},
		{"unknown type", "ff 00", "unsupported"},
		{"JSON version", "30 01", "version"},
		{"custom", "2c 00", "unsupported"},
		{"AggregateFunction", "25 00", "unsupported"},
		{"huge array", "1e 01 ffffffffffffffff7f", "elements"},
		{"array over bytes", "1e 01 05 01 02", "elements"},
		// Arrays of Nothing take no bytes per element; the element budget stops them.
		{"Nothing array", "1e 00 ffffff07", "more values than"},
		{"nested Nothing arrays", "1e 1e 00 04 808020 808020 808020 808020", "more values than"},
		{"huge map", "27 15 15 ffffffffffffffff7f", "elements"},
		{"huge string", "15 ffffffffffffffff7f", "string"},
		{"deep type", deep, "depth"},
		{"bad discriminator", "2a 01 01 05", "discriminator"},
		{"bad null flag", "23 01 02", "null"},
		{"DateTime64 precision", "13 0a 0000000000000000", "precision"},
		{"Decimal scale", "19 09 0a 00000000", "scale"},
		{"Decimal precision", "19 0a 02 00000000", "precision"},
		{"unknown time zone", "12 03 78797a 00000000", "time zone"},
		{"huge tuple", "1f ffffffffffffffff7f", "more than"},
		{"Map key not comparable", "27 1e 01 01 01 01 01 02 03", "key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotPanics(t, func() {
				_, err := decodeSharedValue(sharedHex(t, tc.hex), nil)
				require.ErrorContains(t, err, tc.err)
			})
		})
	}
}

func TestSharedVariantRowAndScanErrors(t *testing.T) {
	c := NewSharedVariant()
	c.Append(string(sharedHex(t, "07")))    // Int8 with no value
	c.Append(string(sharedHex(t, "07 fb"))) // Int8(-5)
	require.NotPanics(t, func() { assert.Nil(t, c.RowAny(0)) })
	var v any
	require.ErrorIs(t, c.Scan(0, &v), io.ErrUnexpectedEOF)
	require.NoError(t, c.Scan(1, &v))
	assert.Equal(t, int8(-5), v)
	var i8 int8
	require.ErrorIs(t, c.Scan(0, &i8), io.ErrUnexpectedEOF)
	require.NoError(t, c.Scan(1, &i8))
	assert.Equal(t, int8(-5), i8)
	var i16 int16
	var scanType ErrScanType
	require.ErrorAs(t, c.Scan(1, &i16), &scanType)
	require.ErrorIs(t, c.ScanValue(0, reflect.ValueOf(&v)), io.ErrUnexpectedEOF)
	require.NotPanics(t, func() { assert.Equal(t, "null", string(c.ToJSON(0, false, nil))) })
	assert.Equal(t, "-5", string(c.ToJSON(1, false, nil)))
}

func TestSharedVariantToJSON(t *testing.T) {
	for _, tc := range []struct{ hex, want string }{
		{"07 fb", `-5`},
		{"22 03 0500000000000000", `"5"`}, // an Interval of seconds
		{"34 03 0500000000000000", `"5"`}, // Time64(3)
		{"0a 0500000000000000", `"5"`},    // Int64
		{"15 05 68656c6c6f", `"hello"`},
		{"29 20010db8000000000000000000000001", `"2001:db8::1"`},
		{"28 04030201", `"1.2.3.4"`},
		{"1e 23 09 02 01 00 03000000", `[null,3]`},
		{"27 15 09 01 01 6b 07000000", `{"k":7}`},
		{"17 02 01 62 fe 01 61 01 fe", `"b"`},
		{"1a 12 03 c7cfffffffffffff", `"-12.345"`},
		{"1e 2a 02 15 04 03 01 2a00000000000000 00 0171 ff", `["42","q",null]`},
		{"0f 0c4d", `"2024-01-02"`},
		{"14 03 03 555443 2edb20c88c010000", `"2024-01-02 03:04:05.678000000"`},
		{"1d efcdab8967452301efcdab8967452301", `"01234567-89ab-cdef-0123-456789abcdef"`},
	} {
		c := NewSharedVariant()
		c.Append(string(sharedHex(t, tc.hex)))
		assert.Equal(t, tc.want, string(c.ToJSON(0, false, nil)), tc.hex)
	}
}

// Tuple fields and Nothing values take no bytes; each decoded value spends from
// the element budget so a small value cannot make a huge result.
func TestSharedVariantDecodeTupleBudget(t *testing.T) {
	// Array(Tuple(Nothing x 100)) of 2^20 elements: 106 bytes.
	nothing := []byte{0x1e, 0x1f}
	nothing = binary.AppendUvarint(nothing, 100)
	nothing = append(nothing, make([]byte, 100)...)
	nothing = binary.AppendUvarint(nothing, 1<<20)

	// Array(Tuple(UInt8, Nothing x 5000)) of 5000 elements: about 10 KB.
	wide := []byte{0x1e, 0x1f}
	wide = binary.AppendUvarint(wide, 5001)
	wide = append(wide, 0x01)
	wide = append(wide, make([]byte, 5000)...)
	wide = binary.AppendUvarint(wide, 5000)
	wide = append(wide, bytes.Repeat([]byte{7}, 5000)...)

	for name, data := range map[string][]byte{"Tuple(Nothing x100)": nothing, "Tuple(UInt8, Nothing x5000)": wide} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeSharedValue(data, nil)
			require.ErrorContains(t, err, "more values than")
			c := NewSharedVariant()
			c.Append(string(data))
			assert.Equal(t, "null", string(c.ToJSON(0, false, nil)))
		})
	}
}

func TestSharedVariantDecodeBudgetAllowsLargeValue(t *testing.T) {
	// Array(UInt8) of 2^20 elements: one value per byte fits the budget.
	data := binary.AppendUvarint([]byte{0x1e, 0x01}, 1<<20)
	data = append(data, make([]byte, 1<<20)...)
	got, err := decodeSharedValue(data, nil)
	require.NoError(t, err)
	require.Len(t, got, 1<<20)
	c := NewSharedVariant()
	c.Append(string(data))
	assert.Equal(t, 2*(1<<20)+1, len(c.ToJSON(0, false, nil)))
}

func TestSharedVariantDecodeMapComparableKeys(t *testing.T) {
	uuid := sharedHex(t, "efcdab8967452301efcdab8967452301")
	got, err := decodeSharedValue(sharedHex(t, "27 1d 01 01 efcdab8967452301efcdab8967452301 05"), nil)
	require.NoError(t, err)
	assert.Equal(t, map[any]any{types.UUID(uuid): uint8(5)}, got)

	ip := sharedHex(t, "20010db8000000000000000000000001")
	got, err = decodeSharedValue(sharedHex(t, "27 29 01 01 20010db8000000000000000000000001 05"), nil)
	require.NoError(t, err)
	assert.Equal(t, map[any]any{types.IPv6(ip): uint8(5)}, got)

	got, err = decodeSharedValue(sharedHex(t, "27 28 01 01 04030201 05"), nil)
	require.NoError(t, err)
	assert.Equal(t, map[any]any{types.IPv4{4, 3, 2, 1}: uint8(5)}, got)
}

func TestSharedVariantRejectsEmptyFixedString(t *testing.T) {
	_, err := decodeSharedValue(sharedHex(t, "16 00"), nil)
	require.ErrorContains(t, err, "FixedString(0)")
}

// A scalar scanned into an interface it does not implement is an error.
func TestSharedVariantScanValueInterface(t *testing.T) {
	c := NewSharedVariant()
	c.Append(string(sharedHex(t, "07 fb"))) // Int8(-5)
	var s fmt.Stringer
	require.NotPanics(t, func() { require.Error(t, c.ScanValue(0, reflect.ValueOf(&s))) })
	var v any
	require.NoError(t, c.ScanValue(0, reflect.ValueOf(&v)))
	assert.Equal(t, int8(-5), v)
	var i8 int8
	require.NoError(t, c.ScanValue(0, reflect.ValueOf(&i8)))
	assert.Equal(t, int8(-5), i8)
}

// Named tuples are JSON objects, as a typed Tuple column writes them.
func TestSharedVariantToJSONNamedTuple(t *testing.T) {
	for _, tc := range []struct{ hex, want string }{
		{"20 02 0161 01 0162 15 01 0173", `{"a":1,"b":"s"}`},
		{"1f 02 01 15 01 0178", `[1,"x"]`},
		// Nested(a UInt8) is Array(Tuple(a UInt8)).
		{"2f 01 0161 01 02 07 09", `[{"a":7},{"a":9}]`},
	} {
		c := NewSharedVariant()
		c.Append(string(sharedHex(t, tc.hex)))
		assert.Equal(t, tc.want, string(c.ToJSON(0, false, nil)), tc.hex)
	}
}

// Type descriptions and empty-element checks cost no more than the input:
// nested Tuples do not each hold a slice the size of the bytes left, and an
// array of empty arrays does not walk a wide element type per element.
func TestSharedVariantTypeCost(t *testing.T) {
	// 32 nested Tuples, each declaring as many fields as there are bytes left.
	nested := []byte{}
	for range 31 {
		nested = append(nested, 0x1f)
		nested = binary.AppendUvarint(nested, 1<<20)
	}
	nested = append(nested, make([]byte, 1<<20)...)
	// One Tuple of the same declared width: what the nested ones should cost.
	flat := binary.AppendUvarint([]byte{0x1f}, 1<<20)
	flat = append(flat, make([]byte, 1<<20)...)
	alloc := func(data []byte) uint64 {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		_, _ = decodeSharedValue(data, nil)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	assert.Less(t, alloc(nested), 2*alloc(flat))

	// Array(Array(Tuple(Nothing x 32768))) of 65536 empty arrays.
	wide := []byte{0x1e, 0x1e, 0x1f}
	wide = binary.AppendUvarint(wide, 1<<15)
	wide = append(wide, make([]byte, 1<<15)...)
	wide = binary.AppendUvarint(wide, 1<<16)
	wide = append(wide, make([]byte, 1<<16)...)
	start := time.Now()
	got, err := decodeSharedValue(wide, nil)
	require.NoError(t, err)
	require.Len(t, got, 1<<16)
	assert.Less(t, time.Since(start), time.Second)
}

// A field name repeated for every element cannot make JSON far larger than
// the value.
func TestSharedVariantToJSONOutputBound(t *testing.T) {
	// Array(Tuple(<64 KiB name> UInt8)) of 32768 elements: about 98 KB.
	data := []byte{0x1e, 0x20, 0x01}
	data = binary.AppendUvarint(data, 1<<16)
	data = append(data, bytes.Repeat([]byte{'n'}, 1<<16)...)
	data = append(data, 0x01)
	data = binary.AppendUvarint(data, 1<<15)
	data = append(data, make([]byte, 1<<15)...)
	c := NewSharedVariant()
	c.Append(string(data))
	assert.Equal(t, "null", string(c.ToJSON(0, false, nil)))

	// Many short names still render.
	ok := []byte{0x1e, 0x20, 0x01, 0x01, 'a', 0x01}
	ok = binary.AppendUvarint(ok, 1<<20)
	ok = append(ok, make([]byte, 1<<20)...)
	c = NewSharedVariant()
	c.Append(string(ok))
	assert.Len(t, c.ToJSON(0, false, nil), 1+(1<<20)*len(`{"a":0},`)-1+1)
}

// The cap holds for the finished output too: the last value can cross it.
func TestSharedVariantToJSONOutputBoundLastValue(t *testing.T) {
	// Array(Enum8('<1024 bytes>' = 1)) of 69756 values: just over the cap
	// only once the last value is written.
	data := []byte{0x1e, 0x17, 0x01}
	data = binary.AppendUvarint(data, 1024)
	data = append(data, bytes.Repeat([]byte{'e'}, 1024)...)
	data = append(data, 0x01)
	data = binary.AppendUvarint(data, 69756)
	data = append(data, bytes.Repeat([]byte{0x01}, 69756)...)
	c := NewSharedVariant()
	c.Append(string(data))
	assert.Equal(t, "null", string(c.ToJSON(0, false, nil)))
}

// The cap saturates rather than wrapping where int is 32 bits.
func TestSharedJSONCapSaturates(t *testing.T) {
	assert.Equal(t, math.MaxInt, sharedJSONCap(0, math.MaxInt/16))
	assert.Equal(t, math.MaxInt, sharedJSONCap(math.MaxInt-1, 1))
	assert.Equal(t, 10+sharedJSONBytesPerValue*(sharedMaxEmptyElements+5), sharedJSONCap(10, 5))
}
