package column

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func encodeShared(t *testing.T, col ColumnCore) string {
	t.Helper()
	b, err := appendBinaryType(nil, typeForBinary(col))
	require.NoError(t, err)
	b, err = col.appendRowBinary(b, 0)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

// The bytes are of a ClickHouse 26.8 server: a Dynamic in RowBinary.
func TestEncodeSharedKnownBytes(t *testing.T) {
	five, null := int32(5), (*int32)(nil)
	for _, tc := range []struct {
		chType string
		value  any
		want   string
	}{
		{"Int64", int64(-5), "0afbffffffffffffff"},
		{"Bool", true, "2d01"},
		{"String", "hello", "150568656c6c6f"},
		{"FixedString(3)", "ab", "1603616200"},
		{"Enum8('b' = -2, 'a' = 1)", int8(-2), "17020162fe016101fe"},
		{"Enum8('b' = 2, 'a' = 1)", int8(2), "1702016101016202" + "02"},
		{"Enum16('z' = 300)", int16(300), "1801017a2c012c01"},
		{"Decimal(9, 2)", types.Decimal32(150), "19090296000000"},
		{"Decimal(18, 3)", types.Decimal64(-12345), "1a1203c7cfffffffffffff"},
		{"Array(Array(UInt8))", [][]uint8{{1}, {}}, "1e1e0102010100"},
		{"Array(Nullable(Int32))", []*int32{null, &five}, "1e23090201" + "00" + "05000000"},
		{"Map(String, Int32)", map[string]int32{"k": 7}, "27150901016b07000000"},
		{"LowCardinality(String)", "lc", "2615026c63"},
	} {
		col, err := ColumnByType([]byte(tc.chType), 0, false, false, "UTC")
		require.NoError(t, err, tc.chType)
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(tc.chType)}), tc.chType)
		require.NoError(t, col.AppendAny(tc.value), tc.chType)
		assert.Equal(t, tc.want, encodeShared(t, col), tc.chType)
	}
	for chType, want := range map[string]string{
		"BFloat16":                     "31",
		"DateTime64(3, 'Asia/Tehran')": "14030b417369612f54656872616e",
		"DateTime('UTC')":              "1203555443",
		"Time":                         "32",
		"Time64(3)":                    "3403",
		"Point":                        "2c05506f696e74",
		"Dynamic":                      "2b20",
		"Dynamic(max_types=3)":         "2b03",
		"Tuple(a UInt8, b String)":     "20020161010162" + "15",
		"Variant(String, UInt64)":      "2a021504",
		"Array(LowCardinality(Nullable(String)))":              "1e262315",
		"JSON(max_dynamic_paths=1)":                            "30000120000000",
		"JSON(a UInt8, SKIP q, SKIP REGEXP '^r')":              "300080082001016101" + "010171" + "01025e72",
		"JSON(max_dynamic_types=8, SKIP `a b`, `SKIP` String)": "300080080801" + "04534b495015" + "0103612062" + "00",
		`Enum8('a\'b, (' = 1)`:                                 "1701" + "06" + "6127622c2028" + "01",
	} {
		b, err := appendBinaryType(nil, []byte(chType))
		require.NoError(t, err, chType)
		assert.Equal(t, want, hex.EncodeToString(b), chType)
	}
	for _, chType := range []string{
		"SimpleAggregateFunction(sum, UInt64)", "Array(SimpleAggregateFunction(sum, UInt64))",
		"AggregateFunction(sum, UInt64)", "Foo", "",
	} {
		_, err := appendBinaryType(nil, []byte(chType))
		require.Error(t, err, chType)
	}
}

func sharedWriteHTTP(t *testing.T, query string, settings ...string) ([]byte, error) {
	t.Helper()
	// Without a revision, Native has no time zones in its types.
	q := url.Values{"client_protocol_version": {"54420"}}
	for _, s := range settings {
		q.Set(s, "1")
	}
	server := os.Getenv("CHX_TEST_HTTP_CONN_STRING")
	if server == "" {
		server = "http://localhost:8123"
	}
	resp, err := http.Post(server+"/?"+q.Encode(), "text/plain", strings.NewReader(query))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(string(body))
	}
	return body, nil
}

// A value is encoded as the server encodes it.
func TestEncodeSharedMatchesServer(t *testing.T) {
	known, err := sharedWriteHTTP(t, `SELECT name FROM system.settings WHERE name IN ('allow_experimental_json_type',
		'allow_experimental_dynamic_type', 'allow_experimental_variant_type',
		'allow_suspicious_low_cardinality_types')`)
	require.NoError(t, err)
	settings := strings.Fields(string(known))
	if !slices.Contains(settings, "allow_experimental_dynamic_type") {
		t.Skip("the server has no Dynamic type")
	}
	checked := 0
	for _, expr := range []string{
		"toUInt8(200)", "toInt8(-3)", "toUInt16(60000)", "toInt16(-300)", "toUInt32(4000000000)", "toInt32(-70000)",
		"toUInt64(18446744073709551615)", "toInt64(-5)",
		"toUInt128('340282366920938463463374607431768211455')", "toInt128('-170141183460469231731687303715884105728')",
		"toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')", "toInt256('-5')",
		"toFloat32(1.5)", "toFloat64(-2.25)",
		"toDecimal32('1.23', 2)", "toDecimal64('-1.2345', 4)", "toDecimal128('12345678901234567890.1', 10)", "toDecimal256('-1.5', 40)",
		`'abc\0é'`, "''", "toFixedString('ab', 3)",
		"toDate('2020-01-02')", "toDate32('1900-01-01')", "toDateTime('2020-01-01 00:00:00')", "toDateTime('2020-01-01 00:00:00', 'UTC')",
		"toDateTime64('2020-01-01 00:00:00.123', 3, 'Asia/Tehran')", "toDateTime64('2020-01-01 00:00:00.123456', 6)",
		"toUUID('00112233-4455-6677-8899-aabbccddeeff')", "toIPv4('1.2.3.4')", "toIPv6('2001:db8::1')", "true",
		`CAST('b', 'Enum8(\'a\' = 1, \'b\' = -2)')`, `CAST('y', 'Enum16(\'x\' = 1000, \'y\' = -1000)')`,
		`CAST(1, 'Enum8(\'a\\\'b, (\\n\' = 1)')`,
		"CAST([1, 2], 'Array(UInt8)')", "CAST([], 'Array(String)')", "CAST([[1], [], [2, 3]], 'Array(Array(Int64))')",
		"CAST([NULL, 1], 'Array(Nullable(Int32))')", "CAST([NULL, 'x'], 'Array(Nullable(String))')",
		"CAST([NULL, 'ab'], 'Array(Nullable(FixedString(2)))')", "CAST([NULL, '2020-01-02'], 'Array(Nullable(Date))')",
		"[NULL]", "CAST((1, 'x'), 'Tuple(UInt8, String)')", "CAST((1, 'x'), 'Tuple(a UInt8, `b c` String)')",
		"CAST((1, 'x'), 'Tuple(`a\\\\n\\\\t\\\\\\\\\\\\`b` UInt8, c String)')",
		"CAST(map('a', 1, 'b', 2), 'Map(String, UInt8)')", "CAST(map(1, 'x'), 'Map(UInt8, Nullable(String))')",
		"CAST('a', 'LowCardinality(String)')", "CAST(['a', 'b', 'a'], 'Array(LowCardinality(String))')",
		"CAST(['a', NULL], 'Array(LowCardinality(Nullable(String)))')",
		"[CAST(1::UInt64, 'Variant(String, UInt64)'), CAST('x', 'Variant(String, UInt64)'), NULL]",
		"CAST((1.5, 2.5), 'Point')", "CAST([(1., 2.), (3., 4.)], 'Ring')", "CAST([[(1., 2.), (3., 4.)]], 'Polygon')",
		"[NULL, 1::Dynamic, 'x'::Dynamic]", "[1::Dynamic(max_types=0), 'x'::Dynamic(max_types=0)]",
		`CAST('{"a": 1, "b": {"c": "x"}, "d": [1, 2]}', 'JSON(max_dynamic_paths=1)')`,
		`CAST('{"a": 1, "z": 2.5}', 'JSON(a UInt8, max_dynamic_types=4, SKIP q, SKIP REGEXP \'^r\')')`,
		`(CAST('{"a": 1}', 'JSON'), 1)`,
	} {
		native, err := sharedWriteHTTP(t, "SELECT materialize("+expr+") AS v FORMAT Native", settings...)
		if err == nil {
			var want []byte
			want, err = sharedWriteHTTP(t, "SELECT CAST(materialize("+expr+") AS Dynamic) FORMAT RowBinary", settings...)
			if err == nil {
				col := readNativeColumn(t, native)
				got, err := appendBinaryType(nil, typeForBinary(col))
				require.NoError(t, err, expr)
				got, err = col.appendRowBinary(got, 0)
				require.NoError(t, err, expr)
				assert.Equal(t, hex.EncodeToString(want), hex.EncodeToString(got), "%s (%s)", expr, col.Type())
				checked++
				continue
			}
		}
		t.Logf("not on this server: %s: %v", expr, err)
	}
	assert.GreaterOrEqual(t, checked, 45)
}

func readNativeColumn(t *testing.T, native []byte) ColumnCore {
	t.Helper()
	return readNativeColumnIn(t, native, "UTC")
}

func readNativeColumnIn(t *testing.T, native []byte, zone string) ColumnCore {
	t.Helper()
	const blockInfoLen = 8
	r := readerwriter.NewReader(bytes.NewReader(native[blockInfoLen:]))
	for range 2 {
		n, err := r.Uvarint()
		require.NoError(t, err)
		require.Equal(t, uint64(1), n)
	}
	name, err := r.ByteString()
	require.NoError(t, err)
	chType, err := r.ByteString()
	require.NoError(t, err)
	col, err := ColumnByType(chType, 0, false, false, zone)
	require.NoError(t, err, string(chType))
	require.NoError(t, col.SetColumnHeader(ColumnHeader{Name: name, ChType: chType}))
	require.NoError(t, col.ReadHeader(r, &shared.ServerInfo{Timezone: zone}))
	require.NoError(t, col.ReadRaw(1), string(chType))
	return col
}

func jsonOfType(t *testing.T, typ string, rows ...map[string]any) *JSON {
	t.Helper()
	j := NewJSON()
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte(typ)}))
	for _, row := range rows {
		require.NoError(t, j.AppendAny(row))
	}
	return j
}

func writeJSON(t *testing.T, j *JSON) []byte {
	t.Helper()
	require.NoError(t, j.ValidateInsert())
	var b bytes.Buffer
	w := readerwriter.NewWriter()
	j.HeaderWriter(w)
	_, err := w.WriteTo(&b)
	require.NoError(t, err)
	_, err = j.WriteTo(&b)
	require.NoError(t, err)
	return b.Bytes()
}

func rereadJSON(t *testing.T, j *JSON) *JSON {
	t.Helper()
	out := jsonOfType(t, string(j.Type()))
	require.NoError(t, out.ReadHeader(readerwriter.NewReader(bytes.NewReader(writeJSON(t, j))), &shared.ServerInfo{}))
	require.NoError(t, out.ReadRaw(j.NumRow()))
	return out
}

func sharedPathNames(j *JSON, row int) []string {
	var names []string
	for path := range j.sharedPaths(row) {
		names = append(names, path)
	}
	return names
}

func TestJSONWritePastMaxDynamicPaths(t *testing.T) {
	five := int64(5)
	rows := []map[string]any{
		{"b": int64(2), "t": int64(8)},
		{"a": int64(1), "t": int64(9)},
		{"z": "x", "a.c": []*int64{nil, &five}, "Z": true, "b": nil, "t": int64(0)},
	}
	j := jsonOfType(t, "JSON(max_dynamic_paths=2, t Int64)", rows...)
	before := j.Data()
	first := writeJSON(t, j)
	assert.Equal(t, before, j.Data())
	assert.Equal(t, first, writeJSON(t, j), "a repeated insert")

	out := rereadJSON(t, j)
	assert.Equal(t, []string{"b", "a"}, out.dynamicPaths)
	assert.Empty(t, sharedPathNames(out, 0))
	assert.Empty(t, sharedPathNames(out, 1))
	assert.Equal(t, []string{"Z", "a.c", "z"}, sharedPathNames(out, 2))
	for path, value := range out.sharedPaths(2) {
		if path == "a.c" {
			assert.Equal(t, "1e230a02"+"01"+"000500000000000000", hex.EncodeToString(value))
		}
	}
	for row := range 3 {
		assert.JSONEq(t, string(j.ToJSON(row, false, nil)), string(out.ToJSON(row, false, nil)))
	}

	// The paths of an earlier block take no place in the next one.
	j.Reset()
	require.NoError(t, j.AppendAny(map[string]any{"n1": int64(1), "t": int64(1)}))
	require.NoError(t, j.AppendAny(map[string]any{"n2": int64(2), "t": int64(1)}))
	out = rereadJSON(t, j)
	assert.Equal(t, []string{"n1", "n2"}, out.dynamicPaths)
	assert.Zero(t, out.sharedPathCount(0)+out.sharedPathCount(1))

	many := map[string]any{}
	for i := range 10001 {
		many[fmt.Sprintf("p%05d", i)] = int64(i)
	}
	out = rereadJSON(t, jsonOfType(t, "JSON", many))
	assert.Len(t, out.dynamicPaths, 1024)
	assert.Equal(t, 10001-1024, out.sharedPathCount(0))
	assert.True(t, slices.IsSorted(sharedPathNames(out, 0)))
	assert.Equal(t, []any{many}, out.Data())

	out = rereadJSON(t, jsonOfType(t, "JSON(max_dynamic_paths=0)", rows[0]))
	assert.Empty(t, out.dynamicPaths)
	assert.Equal(t, []any{rows[0]}, out.Data())
}

// Rows appended to a block that was read keep its shared data, and a path it
// has there stays there.
func TestJSONWriteAppendAfterReadShared(t *testing.T) {
	const typ = "JSON(max_dynamic_paths=2)"
	j := rereadJSON(t, jsonOfType(t, typ,
		map[string]any{"a": int64(1)}, map[string]any{"b": int64(2)}, map[string]any{"m": "x"}))
	require.Equal(t, []string{"m"}, sharedPathNames(j, 2))
	want := append(j.Data(), map[string]any{"a": "s", "m": int64(3), "k": 1.5}, map[string]any{"b": int64(7)})
	require.NoError(t, j.AppendAny(want[3]))
	require.NoError(t, j.AppendAny(want[4]))
	for range 2 {
		out := rereadJSON(t, j)
		assert.Equal(t, []string{"a", "b"}, out.dynamicPaths)
		assert.Equal(t, []string{"m"}, sharedPathNames(out, 2))
		assert.Equal(t, []string{"k", "m"}, sharedPathNames(out, 3))
		assert.Equal(t, want, out.Data())
		assert.Equal(t, want, j.Data())
	}

	// Also when there is room for it.
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON")}))
	out := rereadJSON(t, j)
	assert.ElementsMatch(t, []string{"a", "b", "k"}, out.dynamicPaths)
	assert.Equal(t, []string{"m"}, sharedPathNames(out, 3))
	assert.Equal(t, want, out.Data())
}

func TestJSONWriteFailedInsertKeepsRows(t *testing.T) {
	j := jsonOfType(t, "JSON(max_dynamic_paths=1)", map[string]any{"a": int64(1)}, map[string]any{"b": int64(2), "c": "x"})
	want := writeJSON(t, j)
	j.HeaderWriter(readerwriter.NewWriter())
	_, err := j.WriteTo(failingWriter{})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	assert.Equal(t, want, writeJSON(t, j))
	require.NoError(t, j.AppendAny(map[string]any{"c": int64(3)}))
	assert.Equal(t, j.Data(), rereadJSON(t, j).Data())
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestJSONWriteUnencodableType(t *testing.T) {
	const simple = "SimpleAggregateFunction(sum, UInt64)"
	for typ, refused := range map[string]bool{"JSON(max_dynamic_paths=1)": false, "JSON(max_dynamic_paths=0)": true} {
		member := New[uint64]()
		require.NoError(t, member.SetColumnHeader(ColumnHeader{ChType: []byte(simple)}))
		d := NewDynamic(member)
		require.NoError(t, d.AppendAny(uint64(1)))
		j := jsonOfType(t, typ, map[string]any{"a": nil})
		j.dynamicColumns[0] = d
		if !refused {
			require.NoError(t, j.ValidateInsert())
			continue
		}
		require.ErrorContains(t, j.ValidateInsert(), `"a"`)
		w := readerwriter.NewWriter()
		j.HeaderWriter(w)
		_, err := j.WriteTo(io.Discard)
		require.ErrorContains(t, err, simple)
		assert.Equal(t, 1, j.NumRow())
	}
}

// In the shared data the server does not check a type, so one it refuses must
// not get there.
func TestEncodeSharedRefusedTypes(t *testing.T) {
	allowed := map[string]bool{
		"Array(Nullable(Array(UInt8)))":                false,
		"Nullable(Map(String, UInt8))":                 false,
		"Nullable(Nullable(UInt8))":                    false,
		"Nullable(LowCardinality(String))":             false,
		"Nullable(Variant(String, UInt8))":             false,
		"Nullable(Dynamic)":                            false,
		"Nullable(Ring)":                               false,
		"LowCardinality(DateTime64(3))":                false,
		"LowCardinality(Decimal(9, 2))":                false,
		"LowCardinality(Enum8('a' = 1))":               false,
		"LowCardinality(Array(String))":                false,
		"LowCardinality(Nullable(DateTime64(3)))":      false,
		"LowCardinality(LowCardinality(String))":       false,
		"Map(Nullable(String), UInt8)":                 false,
		"Map(LowCardinality(Nullable(String)), UInt8)": false,
		"Tuple(a UInt8, a String)":                     false,
		"Tuple(a UInt8, String)":                       false,
		"Tuple(UInt8, a String)":                       false,
		"Nested(a UInt8, a String)":                    false,
		"Enum8('a' = 1, 'a' = 2)":                      false,
		"Enum8('a' = 1, 'b' = 1)":                      false,
		"Enum16('a' = 1, 'b' = 1)":                     false,
		"DateTime('Nowhere/Land')":                     false,
		"DateTime('Local')":                            false,
		"DateTime64(3, 'Nowhere/Land')":                false,
		"FixedString(0)":                               false,
		"Decimal(0, 0)":                                false,
		"Variant(Nullable(UInt8), String)":             false,
		"Variant(LowCardinality(Nullable(String)))":    false,
		"Variant(Dynamic)":                             false,
		"JSON(a Nullable(Array(UInt8)))":               false,

		"Array(Nullable(UInt8))":                         true,
		"Nullable(DateTime64(3, 'Asia/Tehran'))":         true,
		"Nullable(Enum8('a' = 1))":                       true,
		"LowCardinality(Bool)":                           true,
		"LowCardinality(Int256)":                         true,
		"LowCardinality(DateTime('UTC'))":                true,
		"LowCardinality(Nullable(UUID))":                 true,
		"LowCardinality(IPv6)":                           true,
		"LowCardinality(FixedString(2))":                 true,
		"Map(LowCardinality(String), Map(Date, String))": true,
		"Tuple(a UInt8, A String)":                       true,
		"Enum8('a' = 1, 'A' = -1)":                       true,
		"Variant(LowCardinality(String), JSON)":          true,
	}
	known, err := sharedWriteHTTP(t, `SELECT name FROM system.settings WHERE name IN ('allow_experimental_json_type',
		'allow_experimental_dynamic_type', 'allow_experimental_variant_type',
		'allow_suspicious_low_cardinality_types')`)
	require.NoError(t, err)
	settings := strings.Fields(string(known))
	quote := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	for chType, ok := range allowed {
		if !strings.Contains(chType, "JSON") || slices.Contains(settings, "allow_experimental_json_type") {
			_, serverErr := sharedWriteHTTP(t, "SELECT defaultValueOfTypeName('"+quote.Replace(chType)+"') FORMAT Null", settings...)
			assert.Equal(t, ok, serverErr == nil, "the server: %s: %v", chType, serverErr)
		}
		_, err := appendBinaryType(nil, []byte(chType))
		assert.Equal(t, ok, err == nil, "%s: %v", chType, err)
	}
}

// A path in the shared data of a row of the column stays there for the whole
// block, and every row is read with its own value, before the insert and after.
func TestJSONWriteSharedPathReadAppendWrite(t *testing.T) {
	want := []any{
		map[string]any{"a": int64(1), "s": "read"},
		map[string]any{"s": int64(2)},
		map[string]any{"n": true},
		map[string]any{"s": "again", "n": false},
	}
	j := rereadJSON(t, jsonOfType(t, "JSON(max_dynamic_paths=1)", want[0].(map[string]any)))
	j = rereadJSON(t, j)
	if sharedPathNames(j, 0)[0] == "a" {
		// Which of a row's new paths is the dynamic one is not fixed.
		want[1], want[3] = map[string]any{"a": int64(2)}, map[string]any{"a": "again", "n": false}
	}
	kept := sharedPathNames(j, 0)
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON")})) // room for more
	for _, row := range want[1:] {
		require.NoError(t, j.AppendAny(row))
		assert.Equal(t, want[:j.NumRow()], j.Data())
	}
	out := rereadJSON(t, j)
	assert.Equal(t, want, out.Data())
	assert.NotContains(t, out.dynamicPaths, kept[0])
	assert.Contains(t, out.dynamicPaths, "n")
	for _, row := range []int{0, 1, 3} {
		assert.Equal(t, kept, sharedPathNames(out, row))
	}
}

// The limit holds for a block read with more dynamic paths than the type has.
func TestJSONWriteReadPastLimit(t *testing.T) {
	want := []any{map[string]any{"a": int64(1), "b": "x", "c": 1.5}, map[string]any{"b": "y", "d": true}}
	j := rereadJSON(t, jsonOfType(t, "JSON", want[0].(map[string]any), want[1].(map[string]any)))
	require.Len(t, j.dynamicPaths, 4)
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(max_dynamic_paths=2)")}))
	for range 2 {
		out := rereadJSON(t, j)
		assert.Len(t, out.dynamicPaths, 2)
		assert.Equal(t, want, out.Data())
		require.NoError(t, j.AppendAny(map[string]any{"e": int64(1)}))
		want = append(want, map[string]any{"e": int64(1)})
	}
}

// A row that is refused half way leaves nothing in the rows after it.
func TestJSONAppendRefusedHalfWay(t *testing.T) {
	five := int64(5)
	for _, tc := range []struct {
		typ       string
		good, bad any
	}{
		{"Array(Int64)", []int64{7}, []any{int64(1), int64(2), "x"}},
		{"Array(Array(Int64))", [][]int64{{7}, {8, 9}}, []any{[]int64{1}, []int64{2}, []any{int64(3), "x"}}},
		{"Array(Nullable(Int64))", []*int64{nil, &five}, []any{&five, &five, "x"}},
		{"Array(LowCardinality(String))", []string{"g"}, []any{"a", "b", 1.5}},
		{"Array(Tuple(Int64, String))", []any{[]any{int64(7), "g"}}, []any{[]any{int64(1), "a"}, []any{int64(2), "b"}, []any{int64(3), 1.5}}},
		{"Map(String, Int64)", map[string]int64{"g": 7}, map[string]any{"a": int64(1), "b": int64(2), "c": "x"}},
		{"Map(String, Array(Int64))", map[string][]int64{"g": {7}}, map[string]any{"a": []int64{1}, "c": []any{int64(2), "x"}}},
		{"Tuple(Int64, String)", []any{int64(7), "g"}, []any{int64(1), 1.5}},
		{"Tuple(Array(Int64), String)", []any{[]int64{7}, "g"}, []any{[]int64{1, 2}, 1.5}},
		{"Variant(Array(Int64), UInt8)", []int64{7}, []any{int64(1), int64(2), "x"}},
	} {
		for _, path := range []string{"p", "z"} { // typed before and after the bad one
			typ := fmt.Sprintf("JSON(max_dynamic_paths=1, m %s, %s Int64)", tc.typ, path)
			row := func(v any) map[string]any { return map[string]any{"m": v, path: int64(1), "d": "s", "e": []int64{4}} }
			want := jsonOfType(t, typ, row(tc.good), row(tc.good))
			for range 10 { // the paths of a row are in no order
				j := jsonOfType(t, typ, row(tc.good))
				for range 3 {
					require.Error(t, j.AppendAny(row(tc.bad)), typ)
				}
				require.NoError(t, j.AppendAny(row(tc.good)), typ)
				require.NoError(t, j.ValidateInsert(), typ)
				out := rereadJSON(t, j)
				for i := range 2 {
					require.JSONEq(t, string(want.ToJSON(i, false, nil)), string(out.ToJSON(i, false, nil)), typ)
				}
			}
		}
	}

	// A path bound for the shared data.
	j := jsonOfType(t, "JSON(max_dynamic_paths=0)", map[string]any{"a": []int64{1}})
	require.Error(t, j.AppendAny(map[string]any{"a": []any{int64(1), int64(2), struct{}{}}, "b": []int64{6}}))
	require.NoError(t, j.AppendAny(map[string]any{"a": []int64{3}, "b": []int64{4}}))
	assert.Equal(t, []any{
		map[string]any{"a": []any{int64(1)}},
		map[string]any{"a": []any{int64(3)}, "b": []any{int64(4)}},
	}, rereadJSON(t, j).Data())
}

// Paths are ordered and kept as bytes, valid UTF-8 or not.
func TestJSONWriteSharedPathBytes(t *testing.T) {
	want := map[string]any{"\xff": int64(1), "\ufffd": int64(2), "\ue000": int64(3), "\xed\xa0\x80": int64(4), "\ufeffa": "\ufeffv", "a": "v"}
	out := rereadJSON(t, jsonOfType(t, "JSON(max_dynamic_paths=0)", want))
	assert.Equal(t, []string{"a", "\xed\xa0\x80", "\ue000", "\ufeffa", "\ufffd", "\xff"}, sharedPathNames(out, 0))
	assert.Equal(t, []any{want}, out.Data())
}

// A type nested deeper than sharedReader reads is refused, however it nests.
func TestEncodeSharedTypeDepth(t *testing.T) {
	for _, wrap := range []string{"Array(%s)", "Tuple(%s)", "Tuple(a %s)", "Map(UInt8, %s)", "Nested(a %s)", "JSON(p %s)"} {
		for _, inner := range []string{"UInt8", "Nullable(UInt8)", "LowCardinality(Nullable(String))", "Variant(Array(UInt8))"} {
			chType := inner
			for depth := range sharedMaxDepth + 2 {
				b, err := appendBinaryType(nil, []byte(chType))
				innerDepth := strings.Count(inner, "(") + 1
				if depth+innerDepth > sharedMaxDepth {
					require.ErrorContains(t, err, "nesting", chType)
					break
				}
				require.NoError(t, err, chType)
				if !strings.HasPrefix(wrap, "Nested") { // not read from shared data
					r := newSharedReader(b, newJSONKeys(1), nil)
					_, err = r.readType(1)
					require.NoError(t, err, chType)
				}
				chType = fmt.Sprintf(wrap, chType)
			}
		}
	}
}

// Every WriteTo after a HeaderWriter writes the same bytes: a column may be in
// a Tuple twice.
func TestJSONWriteColumnTwice(t *testing.T) {
	for _, typ := range []string{"JSON", "JSON(max_dynamic_paths=2)", "JSON(max_dynamic_paths=1)", "JSON(max_dynamic_paths=0)"} {
		want := map[string]any{"a": int64(1), "b": "x", "c": true}
		j := jsonOfType(t, typ, want)
		tuple := NewTuple(j, j)
		require.NoError(t, tuple.ValidateInsert(), typ)
		var b bytes.Buffer
		w := readerwriter.NewWriter()
		tuple.HeaderWriter(w)
		_, err := w.WriteTo(&b)
		require.NoError(t, err)
		_, err = tuple.WriteTo(&b)
		require.NoError(t, err)

		first, second := jsonOfType(t, typ), jsonOfType(t, typ)
		out := NewTuple(first, second)
		require.NoError(t, out.ReadHeader(readerwriter.NewReader(&b), &shared.ServerInfo{}))
		require.NoError(t, out.ReadRaw(1), typ)
		assert.Equal(t, []any{want}, first.Data(), typ)
		assert.Equal(t, []any{want}, second.Data(), typ)

		j.Reset()
		assert.Nil(t, j.write.shared, typ)
	}
}

// The geo types have their name in shared data, and are read as a column of
// the type is.
// A time whose type has no zone is in the zone of the server, in shared data too.
func TestSharedServerZone(t *testing.T) {
	known, err := sharedWriteHTTP(t, `SELECT name FROM system.settings WHERE name IN ('allow_experimental_json_type',
		'allow_experimental_dynamic_type')`)
	require.NoError(t, err)
	settings := strings.Fields(string(known))
	if len(settings) < 2 {
		t.Skip("no Dynamic or JSON on this server")
	}
	const zone = "America/New_York"
	loc, err := time.LoadLocation(zone)
	require.NoError(t, err)
	at := time.UnixMilli(1_700_000_000_000)
	for _, tc := range []struct{ value, json string }{
		{"toDateTime(1700000000)", `"2023-11-14 17:13:20"`},
		{"toDateTime64(1700000000, 3)", `"2023-11-14 17:13:20.000000000"`},
		{"toDateTime(1700000000, 'Asia/Tokyo')", `"2023-11-15 07:13:20"`},
	} {
		native, err := sharedWriteHTTP(t, "SELECT CAST("+tc.value+" AS Dynamic(max_types=0)) FORMAT Native", settings...)
		require.NoError(t, err)
		d := readNativeColumnIn(t, native, zone).(*Dynamic)
		if _, ok := d.RowAny(0).(time.Time); !ok { // 24.8 makes it a number
			t.Logf("not on this server: %s: %T", tc.value, d.RowAny(0))
			continue
		}
		assert.Equal(t, tc.json, string(d.ToJSON(0, false, nil)), tc.value)
		assert.True(t, at.Equal(d.RowAny(0).(time.Time)), tc.value)
		if !strings.Contains(tc.value, "Tokyo") {
			assert.Equal(t, loc, d.RowAny(0).(time.Time).Location(), tc.value)
		}
	}
	// A path of a JSON: its shared data holds the type 0x11, a DateTime.
	native, err := sharedWriteHTTP(t,
		`SELECT * FROM format(RowBinary, 'j JSON(max_dynamic_paths=0)', '\x01\x01p\x11\x00\xf1\x53\x65') FORMAT Native`, settings...)
	require.NoError(t, err)
	j := readNativeColumnIn(t, native, zone).(*JSON)
	require.Equal(t, 1, j.sharedPathCount(0))
	assert.Equal(t, `{"p":"2023-11-14 17:13:20"}`, string(j.ToJSON(0, false, nil)))
	assert.Equal(t, map[string]any{"p": at.In(loc)}, j.RowAny(0))
	var dest struct {
		P time.Time `json:"p"`
	}
	require.NoError(t, j.Scan(0, &dest))
	assert.Equal(t, at.In(loc), dest.P)
}

func TestSharedGeoTypes(t *testing.T) {
	known, err := sharedWriteHTTP(t, `SELECT name FROM system.settings WHERE name IN ('allow_experimental_json_type',
		'allow_experimental_dynamic_type')`)
	require.NoError(t, err)
	settings := strings.Fields(string(known))
	read := func(query string) ColumnCore {
		t.Helper()
		native, err := sharedWriteHTTP(t, query+" FORMAT Native", settings...)
		require.NoError(t, err, query)
		return readNativeColumn(t, native)
	}
	a, b := types.Point{Col1: 1.5, Col2: 2.5}, types.Point{Col1: -3, Col2: 4}
	for _, tc := range []struct {
		chType, value string
		want          any
		json          string
		sharedOnly    bool // a Dynamic does not read it as a member of its own
	}{
		{"Point", "(1.5, 2.5)", a, "[1.5,2.5]", true},
		{"Ring", "[(1.5, 2.5), (-3, 4)]", []types.Point{a, b}, "[[1.5,2.5],[-3,4]]", false},
		{"Ring", "[]", []types.Point(nil), "[]", false},
		{"LineString", "[(1.5, 2.5), (-3, 4)]", []types.Point{a, b}, "[[1.5,2.5],[-3,4]]", false},
		{"MultiLineString", "[[(1.5, 2.5)], [(-3, 4)]]", [][]types.Point{{a}, {b}}, "[[[1.5,2.5]],[[-3,4]]]", false},
		{"Polygon", "[[(1.5, 2.5), (-3, 4)], []]", [][]types.Point{{a, b}, nil}, "[[[1.5,2.5],[-3,4]],[]]", false},
		{"MultiPolygon", "[[[(1.5, 2.5)], [(-3, 4)]]]", [][][]types.Point{{{a}, {b}}}, "[[[[1.5,2.5]],[[-3,4]]]]", false},
	} {
		binary, err := sharedWriteHTTP(t, "SELECT CAST(CAST('"+tc.value+"', '"+tc.chType+"') AS Dynamic) FORMAT RowBinary", settings...)
		if err != nil || binary[0] != 0x2c { // 24.8 has only the Tuple or Array
			t.Logf("not on this server: %s: %x: %v", tc.chType, binary, err)
			continue
		}
		var row strings.Builder
		for _, c := range append([]byte("\x01\x01p"), binary...) {
			fmt.Fprintf(&row, `\x%02x`, c)
		}
		if _, err := ColumnByType([]byte(tc.chType), 0, false, false, "UTC"); err == nil {
			col := read(fmt.Sprintf("SELECT CAST('%s', '%s')", tc.value, tc.chType))
			assert.Equal(t, tc.want, col.RowAny(0), tc.chType)
			assert.Equal(t, tc.json, string(col.ToJSON(0, false, nil)), tc.chType)
		}
		for _, limit := range []int{0, 1} {
			if limit == 1 && tc.sharedOnly {
				continue
			}
			name := fmt.Sprintf("%s, limit %d", tc.chType, limit)
			d := read(fmt.Sprintf("SELECT CAST(CAST('%s', '%s') AS Dynamic(max_types=%d))", tc.value, tc.chType, limit)).(*Dynamic)
			assert.Equal(t, tc.want, d.RowAny(0), name)
			assert.Equal(t, tc.json, string(d.ToJSON(0, false, nil)), name)

			j := read(fmt.Sprintf("SELECT * FROM format(RowBinary, 'j JSON(max_dynamic_paths=%d)', '%s')", limit, row.String())).(*JSON)
			assert.Equal(t, 1-limit, j.sharedPathCount(0), name)
			assert.Equal(t, map[string]any{"p": tc.want}, j.RowAny(0), name)
			assert.Equal(t, `{"p":`+tc.json+`}`, string(j.ToJSON(0, false, nil)), name)
			dest := reflect.New(reflect.MapOf(reflect.TypeFor[string](), reflect.TypeOf(tc.want)))
			require.NoError(t, j.Scan(0, dest.Interface()), name)
			assert.Equal(t, fmt.Sprint(tc.want), fmt.Sprint(dest.Elem().MapIndex(reflect.ValueOf("p"))), name)
		}
	}

	_, err = decodeSharedValue([]byte("\x2c\x03Foo\x00"), nil)
	require.EqualError(t, err, "shared variant: unsupported binary type 0x2c")
	_, err = decodeSharedValue([]byte("\x2c\x05Poi"), nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = decodeSharedValue([]byte("\x2c\x04Ring\x02\x00"), nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}
