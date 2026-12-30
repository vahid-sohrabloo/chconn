package column_test

import (
	"context"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/chconn-drivers/chconn/v4"
	"github.com/chconn-drivers/chconn/v4/column"
	"github.com/chconn-drivers/chconn/v4/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// With max_types=0 every Dynamic value is kept in the shared variant, as its
// binary type and binary value.
func TestDynamicSharedVariantRead(t *testing.T) {
	t.Parallel()

	conn, err := chconn.Connect(context.Background(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Dynamic type")

	uuid := types.UUIDFromBigEndian([16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef,
		0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef})
	tehran, err := time.LoadLocation("Asia/Tehran")
	require.NoError(t, err)
	cases := []struct {
		expr string
		want any
	}{
		{"toInt8(-5)", int8(-5)},
		{"toIPv6('2001:db8::1')", types.IPv6FromAddr(netip.MustParseAddr("2001:db8::1"))},
		{"toIPv4('1.2.3.4')", types.IPv4FromAddr(netip.MustParseAddr("1.2.3.4"))},
		{"toUUID('01234567-89ab-cdef-0123-456789abcdef')", uuid},
		{"map(toUUID('01234567-89ab-cdef-0123-456789abcdef'), toUInt8(5))", map[any]any{uuid: uint8(5)}},
		{"map(toIPv6('2001:db8::1'), toUInt8(6))",
			map[any]any{types.IPv6FromAddr(netip.MustParseAddr("2001:db8::1")): uint8(6)}},
		{"'hello'", "hello"},
		{"array('a', 'bc')", []any{"a", "bc"}},
		{"toDecimal64(-12.345, 3)", types.NewDecimal(-12345, 3)},
		{"toDecimal128(-1.5, 4)", types.Decimal128{Lo: 0xffffffffffffc568, Hi: -1}},
		{"CAST((1, 's') AS Tuple(a UInt8, b String))", []any{uint8(1), "s"}},
		{"map('k', toInt32(7))", map[any]any{"k": int32(7)}},
		{"CAST(array(NULL, 3) AS Array(Nullable(Int32)))", []any{nil, int32(3)}},
		{"toDate32('1900-01-02')", time.Date(1900, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"toDate('2024-01-02')", time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"toDateTime64('2024-01-02 03:04:05.678', 3, 'UTC')", time.Date(2024, 1, 2, 3, 4, 5, 678000000, time.UTC)},
		{"toDateTime('2024-01-02 03:04:05', 'Asia/Tehran')", time.Date(2024, 1, 2, 3, 4, 5, 0, tehran)},
		{"toInt128(-3)", types.Int128{Lo: 0xfffffffffffffffd, Hi: -1}},
		{"toInt256(-2)", types.Int256From64(-2)},
		{"toUInt256(6)", types.Uint256From64(6)},
		{"toFixedString('ab', 3)", "ab\x00"},
		{"CAST('b' AS Enum8('a' = 1, 'b' = -2))", int8(-2)},
		{"CAST(array(toLowCardinality(toNullable('x')), NULL) AS Array(LowCardinality(Nullable(String))))",
			[]any{"x", nil}},
		{"array(CAST(toUInt64(42) AS Variant(String, UInt64)), CAST('q' AS Variant(String, UInt64)), NULL)",
			[]any{uint64(42), "q", nil}},
		{"NULL", nil},
	}
	exprs := make([]string, len(cases))
	for i, tc := range cases {
		exprs[i] = "CAST(" + tc.expr + " AS Dynamic)"
	}
	query := "SELECT CAST(arrayJoin([" + strings.Join(exprs, ", ") + "]) AS Dynamic(max_types=0))"
	settings := dynamicSettings(conn.ServerInfo())
	settings = append(settings, chconn.Setting{Name: "allow_suspicious_low_cardinality_types", Value: "1"})

	col := column.NewDynamic()
	stmt, err := conn.SelectWithOption(context.Background(), query, &chconn.QueryOptions{Settings: settings}, col)
	require.NoError(t, err)
	var got []any
	for stmt.Next() {
		for i := 0; i < col.NumRow(); i++ {
			var v any
			require.NoError(t, col.Scan(i, &v), "row %d", i)
			assert.Equal(t, col.Row(i), v)
			got = append(got, v)
		}
	}
	require.NoError(t, stmt.Err())
	require.Len(t, got, len(cases))
	for i, tc := range cases {
		if want, ok := tc.want.(time.Time); ok {
			gotTime, ok := got[i].(time.Time)
			require.True(t, ok, "%s: got %T", tc.expr, got[i])
			assert.True(t, want.Equal(gotTime), "%s: want %v, got %v", tc.expr, want, gotTime)
			continue
		}
		assert.Equal(t, tc.want, got[i], tc.expr)
	}
}
