package column

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// {"t": 5 (typed UInt8), "o": {"s": "x"}, "n": null} as JSON(t UInt8, SKIP k, SKIP REGEXP 'r').
var sharedJSONValue = []byte{
	byte(helper.BinaryTypeIndexJSON), 0, 8, 2, // version, max_dynamic_paths, max_dynamic_types
	1, 1, 't', byte(helper.BinaryTypeIndexUInt8), // typed paths
	1, 1, 'k', // paths to skip
	1, 1, 'r', // regular expressions of paths to skip
	3,
	1, 't', 5,
	3, 'o', '.', 's', byte(helper.BinaryTypeIndexString), 1, 'x',
	1, 'n', byte(helper.BinaryTypeIndexNothing),
}

func TestSharedJSONValue(t *testing.T) {
	v, err := decodeSharedValue(sharedJSONValue, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"t": uint8(5), "o": map[string]any{"s": "x"}, "n": nil}, v)
	assert.JSONEq(t, `{"t":5,"o":{"s":"x"},"n":null}`, string(appendSharedJSON(sharedJSONValue, nil, false, nil)))

	for n := 1; n < len(sharedJSONValue); n++ {
		_, err := decodeSharedValue(sharedJSONValue[:n], nil)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "%d bytes", n)
		assert.Equal(t, "null", string(appendSharedJSON(sharedJSONValue[:n], nil, false, nil)))
	}
	bad := bytes.Clone(sharedJSONValue)
	bad[1] = 1
	_, err = decodeSharedValue(bad, nil)
	require.ErrorContains(t, err, "version 1")
}

// Every Dynamic value brings its own type, so the depth of nested ones is only
// bounded by the check.
func TestSharedJSONDepth(t *testing.T) {
	nested := func(n int) []byte {
		var b []byte
		for range n {
			b = append(b, byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0, 1, 1, 'a')
		}
		return append(b, byte(helper.BinaryTypeIndexUInt8), 1)
	}
	_, err := decodeSharedValue(nested(sharedMaxDepth-1), nil)
	require.NoError(t, err)
	_, err = decodeSharedValue(nested(100000), nil)
	require.ErrorContains(t, err, "depth")
	assert.Equal(t, "null", string(appendSharedJSON(nested(100000), nil, false, nil)))
}

func TestMapWriteToCount(t *testing.T) {
	m := NewMap(NewString(), New[uint64]())
	m.Append(map[string]uint64{"a": 1, "bc": 2})
	var b bytes.Buffer
	n, err := m.WriteTo(&b)
	require.NoError(t, err)
	assert.Equal(t, int64(b.Len()), n)
}

func TestJSONAppendRollback(t *testing.T) {
	j := NewJSON()
	n := int64(7)
	require.NoError(t, j.AppendAny(map[string]any{"i": 1, "u": uint(2), "p": &n, "nil": (*int64)(nil)}))
	paths := len(j.dynamicPaths)
	for range 20 {
		require.Error(t, j.AppendAny(map[string]any{"i": 2, "new": int64(1), "bad": struct{}{}}))
	}
	assert.Len(t, j.dynamicPaths, paths)
	assert.Len(t, j.dynamicPathIndex, paths)
	require.NoError(t, j.ValidateInsert())
	out := NewJSON()
	roundTripDynamicJSON(t, j, out)
	assert.Equal(t, []any{map[string]any{"i": int64(1), "u": uint64(2), "p": int64(7)}}, out.Data())
}

func TestJSONPathDepth(t *testing.T) {
	path := strings.Repeat(".", 1<<20)
	j := NewJSON()
	require.NoError(t, j.AppendAny(&JSONValue{valuesByPath: map[string]any{path: int64(1)}}))
	out := NewJSON()
	roundTripDynamicJSON(t, j, out)
	assert.Equal(t, map[string]any{path: int64(1)}, out.Row(0))
	assert.JSONEq(t, `{"`+path+`":"1"}`, string(out.ToJSON(0, false, nil)))
}

func TestSharedJSONTypedPathsLimit(t *testing.T) {
	b := binary.AppendUvarint([]byte{byte(helper.BinaryTypeIndexJSON), 0, 0, 0}, sharedMaxTypedPaths+1)
	b = append(b, make([]byte, 4*sharedMaxTypedPaths)...)
	_, err := decodeSharedValue(b, nil)
	require.ErrorContains(t, err, "typed paths")
}

func TestJSONKeysBound(t *testing.T) {
	keys := newJSONKeys(maxJSONDynamicPaths) // of the 10,000 values of a row
	total := 0
	for i := range 1000 {
		total += len(keys.split(strings.Repeat(".", 500) + strconv.Itoa(i)))
	}
	assert.LessOrEqual(t, total, 40_000)
	assert.Equal(t, []string{"a", "b"}, keys.split("a.b"))
}

// Any sequence of calls leaves the column with exactly the rows of the model,
// or refuses to insert them.
func TestJSONRandomCalls(t *testing.T) {
	refused, inserted := 0, 0
	for seed := range uint64(3000) {
		maxPaths := int(seed % 4)
		typed := fmt.Sprintf("JSON(max_dynamic_paths=%d, a Int64, s String)", maxPaths)
		rnd := rand.New(rand.NewPCG(seed, 0))
		var calls []string
		var model []any
		j := NewJSON()
		mixed := false // rows appended before the type was set are left
		known := false
		for n := range int64(20) {
			switch op := rnd.IntN(10); op {
			case 0, 1, 2, 3:
				calls = append(calls, "append")
				d := "d" + strconv.Itoa(rnd.IntN(3))
				if len(model) == 0 {
					mixed = false
				}
				mixed = mixed || !known
				require.NoError(t, j.AppendAny(map[string]any{"a": n, "s": "x", d: n}))
				model = append(model, map[string]any{"a": n, "s": "x", d: n})
			case 4, 5:
				calls = append(calls, "bad")
				require.Error(t, j.AppendAny(map[string]any{"a": int64(99), "s": "bad", "new": struct{}{}}))
			case 6:
				k := rnd.IntN(len(model) + 1)
				calls = append(calls, "remove "+strconv.Itoa(k))
				j.Remove(k)
				model = model[:k]
			case 7:
				a := rnd.IntN(len(model) + 1)
				b := a + rnd.IntN(len(model)-a+1)
				calls = append(calls, fmt.Sprintf("delete %d %d", a, b))
				j.Delete(a, b)
				model = slices.Delete(model, a, b)
			case 8:
				calls = append(calls, "deleteFunc")
				odd := rnd.IntN(2)
				j.DeleteFunc(func(row int) bool { return row%2 == odd })
				var kept []any
				for i, row := range model {
					if i%2 != odd {
						kept = append(kept, row)
					}
				}
				model = kept
			case 9:
				calls = append(calls, "insert")
				require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte(typed)}))
				known = true
				if err := j.ValidateInsert(); err != nil {
					refused++
					require.True(t, mixed, "%v: %v", calls, err)
					if rnd.IntN(2) == 0 {
						calls = append(calls, "reset")
						j.Reset()
						model = nil
					}
					continue
				}
				inserted++
				require.False(t, mixed && len(model) > 0, "%v", calls)
				var b bytes.Buffer
				w := readerwriter.NewWriter()
				j.HeaderWriter(w)
				_, err := w.WriteTo(&b)
				require.NoError(t, err)
				_, err = j.WriteTo(&b)
				require.NoError(t, err)
				assert.NotContains(t, j.dynamicPaths, "a", "%v", calls)
				out := NewJSON()
				require.NoError(t, out.SetColumnHeader(ColumnHeader{ChType: []byte(typed)}))
				require.NoError(t, out.ReadHeader(readerwriter.NewReader(&b), &shared.ServerInfo{}))
				require.NoError(t, out.ReadRaw(len(model)))
				require.Zero(t, b.Len())
				require.LessOrEqual(t, len(out.dynamicPaths), maxPaths)
				require.Equal(t, append([]any{}, model...), out.Data(), "%v", calls)
			}
			require.Equal(t, len(model), j.NumRow(), "%v", calls)
		}
	}
	assert.Greater(t, refused, 500)
	assert.Greater(t, inserted, 500)
}

func TestJSONStringsAndObjectsReuse(t *testing.T) {
	str, obj := NewJSON(), NewJSON()
	str.AppendMulti("{}", "{}")
	obj.Append(map[string]any{"a": int64(1)})

	j := NewJSON()
	roundTripDynamicJSON(t, str, j)
	roundTripDynamicJSON(t, obj, j)
	j.Reset()
	require.NoError(t, j.AppendAny("{}"))
	assert.Equal(t, []any{"{}"}, j.Data())

	roundTripDynamicJSON(t, str, j)
	j.Remove(0)
	require.NoError(t, j.AppendAny(map[string]any{"a": int64(1)}))
	assert.Equal(t, 1, j.NumRow())
}

func TestJSONTypedPathsParse(t *testing.T) {
	typed, n, err := jsonTypedPaths([]byte(
		"JSON(max_dynamic_paths=8, a Enum8('x)\\'' = 1, 'b\\\\' = 2, 'c, d' = 3), `SKIP` Int64, SKIP e, SKIP REGEXP 'f, g(')"))
	require.NoError(t, err)
	require.NotNil(t, n)
	assert.Equal(t, uint64(8), *n)
	require.Len(t, typed, 2)
	assert.Equal(t, "a", string(typed[1].Name))
	assert.Equal(t, "Enum8('x)\\'' = 1, 'b\\\\' = 2, 'c, d' = 3)", string(typed[1].ChType))
	assert.Equal(t, "SKIP", string(typed[0].Name))
	assert.Equal(t, "Int64", string(typed[0].ChType))
}

func TestJSONModeSwitchForgetsOldRows(t *testing.T) {
	str, obj := NewJSON(), NewJSON()
	str.AppendMulti("{}", "{}")
	obj.AppendMulti(map[string]any{"a": int64(1)}, map[string]any{"a": int64(2)})

	// Strings, then objects, then no rows and a string.
	j := NewJSON()
	roundTripDynamicJSON(t, str, j)
	roundTripDynamicJSON(t, obj, j)
	j.Remove(0)
	require.NoError(t, j.AppendAny("{}"))
	assert.Equal(t, []any{"{}"}, j.Data())

	// Objects, then strings, then no rows and an object.
	j = NewJSON()
	roundTripDynamicJSON(t, obj, j)
	roundTripDynamicJSON(t, str, j)
	j.Remove(0)
	require.NoError(t, j.AppendAny(map[string]any{"b": int64(3)}))
	out := NewJSON()
	roundTripDynamicJSON(t, j, out)
	assert.Equal(t, []any{map[string]any{"b": int64(3)}}, out.Data())
}

func TestJSONRefusedTypeKeepsDeferred(t *testing.T) {
	j := NewJSON()
	require.NoError(t, j.AppendAny(map[string]any{"a": int64(1)}))
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(a Int64)")}))
	require.Error(t, j.ValidateInsert())
	require.Error(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(b Nullable(JSON))")}))
	require.Error(t, j.ValidateInsert())
}

// sharedArrayOfObjects is [{"s": "x", "m": <DateTime64(3)>, "n": <DateTime64(6)>, "i": {"k": 7}}].
func sharedArrayOfObjects(milli, micro int64) []byte {
	b := []byte{
		byte(helper.BinaryTypeIndexArray), byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0, 1, 4,
		1, 's', byte(helper.BinaryTypeIndexString), 1, 'x',
		1, 'm', byte(helper.BinaryTypeIndexDateTime64UTC), 3,
	}
	b = binary.LittleEndian.AppendUint64(b, uint64(milli))
	b = append(b, 1, 'n', byte(helper.BinaryTypeIndexDateTime64UTC), 6)
	b = binary.LittleEndian.AppendUint64(b, uint64(micro))
	return append(b, 3, 'i', '.', 'k', byte(helper.BinaryTypeIndexInt64), 7, 0, 0, 0, 0, 0, 0, 0)
}

func TestScanSharedObjects(t *testing.T) {
	// 2290 is past what UnixNano holds.
	far := time.Date(2290, 1, 1, 0, 0, 0, 123e6, time.UTC)
	data := sharedArrayOfObjects(far.UnixMilli(), 1_700_000_000_123_456)
	type item struct {
		S string           `json:"s"`
		M types.DateTime64 `json:"m"`
		N types.DateTime64 `json:"n"`
		I struct {
			K int64 `json:"k"`
		} `json:"i"`
		Missing *string `json:"missing"`
	}
	var dest struct {
		Items []item
		Maps  []map[string]any
		Any   any
		Ticks []map[string]types.DateTime64
	}
	v := reflect.ValueOf(&dest).Elem()
	require.NoError(t, scanShared(v.Field(0), data, newJSONKeys(1), nil))
	require.Len(t, dest.Items, 1)
	assert.Equal(t, "x", dest.Items[0].S)
	assert.Equal(t, types.DateTime64(far.UnixMilli()), dest.Items[0].M)
	assert.Equal(t, types.DateTime64(1_700_000_000_123_456), dest.Items[0].N)
	assert.Equal(t, int64(7), dest.Items[0].I.K)

	want, err := decodeSharedValue(data, nil)
	require.NoError(t, err)
	require.NoError(t, scanShared(v.Field(1), data, newJSONKeys(1), nil))
	assert.Equal(t, want.([]any)[0], any(dest.Maps[0]))
	require.NoError(t, scanShared(v.Field(2), data, newJSONKeys(1), nil))
	assert.Equal(t, want, dest.Any)
	require.Error(t, scanShared(v.Field(3), data, newJSONKeys(1), nil))
}

func TestJSONScanIntoOtherMap(t *testing.T) {
	src, j := NewJSON(), NewJSON()
	src.Append(map[string]any{"a": int64(1), "b": "x"})
	roundTripDynamicJSON(t, src, j)
	m := map[string]string{"kept": "yes"}
	require.Error(t, j.Scan(0, &m))
	assert.Equal(t, map[string]string{"kept": "yes"}, m)
	var ints map[int]any
	require.Error(t, j.Scan(0, &ints))
}

// Row and ToJSON split the paths of a row at the same places.
func TestJSONKeysSameForRowAndToJSON(t *testing.T) {
	deep := strings.Repeat("k.", 998)
	inner := []byte{byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0}
	inner = binary.AppendUvarint(inner, 130)
	for i := range 130 {
		name := deep + strconv.Itoa(i)
		inner = binary.AppendUvarint(inner, uint64(len(name)))
		inner = append(inner, name...)
		inner = append(inner, byte(helper.BinaryTypeIndexBool), 1)
	}
	src, j := NewJSON(), NewJSON()
	src.Append(map[string]any{"a": true})
	src.serializationVersion = jsonObjectV2SerializationVersion
	data := NewMap(NewString(), NewString())
	data.Append(map[string]string{strings.Repeat("o.", 998) + "p": string(inner), "q": string(inner)})
	src.sharedData = data
	roundTripDynamicJSON(t, src, j)
	want, err := json.Marshal(j.Row(0))
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(j.ToJSON(0, false, nil)))
}

// The output of a nested object counts once against the limit of the whole.
func TestSharedJSONNestedOutputLimit(t *testing.T) {
	// Array(Enum8('LL...' = 1)) of 10,000 values: 10 MB of JSON.
	label := strings.Repeat("L", 1000)
	value := []byte{byte(helper.BinaryTypeIndexArray), byte(helper.BinaryTypeIndexEnum8), 1}
	value = binary.AppendUvarint(value, uint64(len(label)))
	value = append(value, label...)
	value = append(value, 1)
	value = binary.AppendUvarint(value, 10_000)
	value = append(value, bytes.Repeat([]byte{1}, 10_000)...)
	for range 8 {
		object := []byte{byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0, 2, 1, 'a'}
		object = append(object, value...)
		object = append(object, 1, 'z', byte(helper.BinaryTypeIndexBool), 1)
		value = object
	}
	out := string(appendSharedJSON(value, nil, false, nil))
	assert.Greater(t, len(out), 10_000_000)
	assert.True(t, strings.HasSuffix(out, `],"z":true}`+strings.Repeat(`,"z":true}`, 7)))
}

func TestJSONFailedReadHasNoRows(t *testing.T) {
	src, j := NewJSON(), NewJSON()
	src.Append(map[string]any{"a": int64(1)})
	roundTripDynamicJSON(t, src, j)
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(a Int64)")}))
	require.Error(t, j.ReadHeader(readerwriter.NewReader(strings.NewReader("")), &shared.ServerInfo{}))
	assert.Zero(t, j.NumRow())
	assert.Empty(t, j.Data())
}

// Typed paths are read and written in the order of their names, as the server
// has them, however the type lists them.
func TestJSONTypedPathsOrder(t *testing.T) {
	header := func(j *JSON, typ string) *JSON {
		require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte(typ)}))
		return j
	}
	src := header(NewJSON(), "JSON(b UInt8, a UInt8)")
	require.NoError(t, src.AppendAny(map[string]any{"a": uint8(1), "b": uint8(2)}))
	header(src, "JSON(a UInt8, b UInt8)")
	require.NoError(t, src.ValidateInsert())
	var b bytes.Buffer
	_, err := src.WriteTo(&b)
	require.NoError(t, err)
	assert.Equal(t, []byte{1, 2}, b.Bytes()[:2])
	dst := header(NewJSON(), "JSON(b UInt8, a UInt8)")
	roundTripDynamicJSON(t, src, dst)
	assert.Equal(t, map[string]any{"a": uint8(1), "b": uint8(2)}, dst.Row(0))
	assert.Equal(t, uint8(1), dst.typedColumns[0].RowAny(0))
}

func TestJSONInVariantAndDynamic(t *testing.T) {
	row := map[string]any{"x": uint8(7)}
	for _, outer := range []ColumnCore{NewDynamic(NewJSON()), NewVariant(NewJSON(), NewString())} {
		require.NoError(t, outer.AppendAny(row))
		require.NoError(t, outer.AppendAny(nil))
		require.NoError(t, outer.AppendAny(row))
		assert.Equal(t, 3, outer.NumRow())
		require.NoError(t, outer.ValidateInsert())
		require.Error(t, outer.AppendAny(map[string]any{"x": struct{}{}}))
		assert.Equal(t, 3, outer.NumRow())
		require.NoError(t, outer.ValidateInsert())
	}
	j := NewJSON()
	d := NewDynamic(j)
	require.NoError(t, d.AppendAny(row))
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(x UInt8)")}))
	require.Error(t, d.ValidateInsert())
}

func TestJSONRowBeforeInsert(t *testing.T) {
	j := NewJSON()
	j.AppendMulti(map[string]any{"a": int64(1)}, map[string]any{"a": "x", "b": 2}, map[string]any{"a": int64(3)})
	assert.Equal(t, []any{
		map[string]any{"a": int64(1)}, map[string]any{"a": "x", "b": int64(2)}, map[string]any{"a": int64(3)},
	}, j.Data())
	assert.JSONEq(t, `{"a":"x","b":"2"}`, string(j.ToJSON(1, false, nil)))
	require.Error(t, j.AppendAny((*JSONValue)(nil)))
	assert.Equal(t, 3, j.NumRow())
}

func sharedJSONRow(t *testing.T, typ string, row map[string]any, sharedData map[string]string) *JSON {
	t.Helper()
	src, j := NewJSON(), NewJSON()
	require.NoError(t, src.SetColumnHeader(ColumnHeader{ChType: []byte(typ)}))
	require.NoError(t, src.AppendAny(row))
	data := NewMap(NewString(), NewString())
	data.Append(sharedData)
	src.sharedData = data
	roundTripDynamicJSON(t, src, j)
	return j
}

func TestJSONValueAndPathBelowIt(t *testing.T) {
	x := string([]byte{byte(helper.BinaryTypeIndexString), 1, 'x'})
	j := sharedJSONRow(t, "JSON(a Nullable(String))", map[string]any{}, map[string]string{"a.b": x})
	want := map[string]any{"a": map[string]any{"b": "x"}}
	assert.Equal(t, want, j.Row(0))
	assert.JSONEq(t, `{"a":{"b":"x"}}`, string(j.ToJSON(0, false, nil)))

	// Both are kept, whichever is read first, and can be appended again.
	want = map[string]any{"k": map[string]any{"a": "x", "a.b": "x", "a.b.c": "x", "a.d.e": "x"}}
	paths := []string{"k.a", "k.a.b", "k.a.b.c", "k.a.d.e"}
	for i := range 1 << len(paths) {
		dynamic, sharedData := map[string]any{}, map[string]string{}
		for bit, path := range paths {
			if i&(1<<bit) != 0 {
				dynamic[path] = "x"
			} else {
				sharedData[path] = x
			}
		}
		j = sharedJSONRow(t, "JSON", dynamic, sharedData)
		assert.Equal(t, want, j.Row(0), "%b", i)
		text := j.ToJSON(0, false, nil)
		var got map[string]any
		require.NoError(t, json.Unmarshal(text, &got))
		assert.Equal(t, want, got, "%b", i)
		assert.Len(t, text, len(`{"k":{"a":"x","a.b":"x","a.b.c":"x","a.d.e":"x"}}`))
		again, out := NewJSON(), NewJSON()
		require.NoError(t, again.AppendAny(j.Row(0)))
		roundTripDynamicJSON(t, again, out)
		assert.Equal(t, want, out.Row(0))
	}
}

func TestJSONScanDecodeError(t *testing.T) {
	bad := string([]byte{byte(helper.BinaryTypeIndexString), 2, 'x'})
	j := sharedJSONRow(t, "JSON", map[string]any{"ok": int64(1)}, map[string]string{"bad": bad})
	var s string
	var b []byte
	var m map[string]any
	for _, dest := range []any{&s, &b, &m} {
		require.ErrorIs(t, j.Scan(0, dest), io.ErrUnexpectedEOF)
	}
	assert.JSONEq(t, `{"ok":"1","bad":null}`, s)
	x := string([]byte{byte(helper.BinaryTypeIndexString), 1, 'x'})
	require.ErrorIs(t, sharedJSONRow(t, "JSON", map[string]any{}, map[string]string{"bad": bad, "bad.b": x}).Scan(0, &s), io.ErrUnexpectedEOF)
}

func TestJSONStructScannerFields(t *testing.T) {
	type row struct {
		S sql.NullString `json:"s"`
		N sql.NullString `json:"n"`
	}
	src, j := NewJSON(), NewJSON()
	require.NoError(t, src.AppendAny(row{S: sql.NullString{String: "x", Valid: true}}))
	roundTripDynamicJSON(t, src, j)
	assert.Equal(t, map[string]any{"s": "x"}, j.Row(0))
	var r row
	require.NoError(t, j.Scan(0, &r))
	assert.Equal(t, row{S: sql.NullString{String: "x", Valid: true}}, r)
	x := string([]byte{byte(helper.BinaryTypeIndexString), 1, 'y'})
	require.NoError(t, sharedJSONRow(t, "JSON", map[string]any{}, map[string]string{"s": x}).Scan(0, &r))
	assert.Equal(t, "y", r.S.String)
	// A row without the path clears the last row's value.
	require.NoError(t, sharedJSONRow(t, "JSON", map[string]any{}, map[string]string{"other": x}).Scan(0, &r))
	assert.Equal(t, row{}, r)

	type pointers struct {
		S *sql.NullString `json:"s"`
		V *pointerValuer  `json:"v"`
	}
	src, j = NewJSON(), NewJSON()
	require.NoError(t, src.AppendAny(pointers{V: &pointerValuer{n: 5}}))
	roundTripDynamicJSON(t, src, j)
	assert.Equal(t, map[string]any{"v": int64(5)}, j.Row(0))
	p := pointers{S: &sql.NullString{String: "old", Valid: true}}
	require.NoError(t, sharedJSONRow(t, "JSON", map[string]any{}, map[string]string{"other": x}).Scan(0, &p))
	assert.Nil(t, p.S)
}

type pointerValuer struct{ n int64 }

func (v *pointerValuer) Value() (driver.Value, error) { return v.n, nil }

// The error of a value that was cut moves with its row.
func TestFixedStringErrorAfterDelete(t *testing.T) {
	for name, del := range map[string]func(c *FixedString){
		"Delete":     func(c *FixedString) { c.Delete(0, 1) },
		"DeleteFunc": func(c *FixedString) { c.DeleteFunc(func(row int) bool { return row == 0 }) },
		"batch": func(c *FixedString) {
			c.startBatchDelete()
			c.batchDeleteKeep(1, 3)
			c.endBatchDelete()
		},
		"gather": func(c *FixedString) { c.gather([]int{1, 2}) },
	} {
		c := NewFixedString(1)
		c.AppendMulti("x", "long", "z")
		del(c)
		c.Remove(1)
		require.ErrorContains(t, c.AppendErr(), "row 0", name)
		c.Remove(0)
		require.NoError(t, c.AppendErr(), name)
	}
}

func TestDynamicRowsBeforeInsert(t *testing.T) {
	d := NewDynamic()
	var want []any
	for i := range 100_000 {
		switch i % 3 {
		case 0:
			want = append(want, int64(i))
		case 1:
			want = append(want, strconv.Itoa(i))
		default:
			want = append(want, nil)
		}
		require.NoError(t, d.AppendAny(want[i]))
		if i%1000 == 0 {
			require.Equal(t, want[i], d.RowAny(i))
		}
	}
	check := func() {
		t.Helper()
		require.Equal(t, len(want), d.NumRow())
		for i, w := range slices.Backward(want) {
			if got := d.RowAny(i); got != w {
				t.Fatalf("row %d is %v, want %v", i, got, w)
			}
		}
	}
	check()
	assert.Equal(t, want, d.Data())
	d.Delete(10, 20)
	want = slices.Delete(want, 10, 20)
	check()
	d.Remove(500)
	want = want[:500]
	require.NoError(t, d.AppendAny("last"))
	want = append(want, "last")
	check()
}

func TestJSONRollbackOfFixedString(t *testing.T) {
	j := NewJSON()
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(a FixedString(1), f Array(FixedString(1)), z UInt8)")}))
	ok := map[string]any{"a": "x", "f": []string{"y"}, "z": uint8(1)}
	require.NoError(t, j.AppendAny(ok))
	require.Error(t, j.AppendAny(map[string]any{"a": "long"}))
	require.Error(t, j.AppendAny(map[string]any{"a": "x", "f": []string{"y", "long"}}))
	require.NoError(t, j.ValidateInsert())
	// A row that is only refused later keeps its error, until it is removed.
	require.NoError(t, j.AppendAny(map[string]any{"a": "x", "f": []string{"y", "long"}, "z": uint8(1)}))
	require.Error(t, j.ValidateInsert())
	j.Remove(1)
	require.NoError(t, j.ValidateInsert())
	assert.Equal(t, 1, j.NumRow())
}

func TestJSONTypeSetAsTextIsRefused(t *testing.T) {
	j := NewJSON()
	j.SetType([]byte("JSON(a UInt8)"))
	d := NewDynamic(j)
	require.NoError(t, d.AppendAny(map[string]any{"a": uint8(1)}))
	require.ErrorContains(t, d.ValidateInsert(), "SetColumnHeader")
}

// The same row, whatever the order of its paths and wherever they are kept:
// Row, ToJSON and the row inside an Array(JSON) agree.
func TestJSONRowOrder(t *testing.T) {
	null, object, nan := []byte{byte(helper.BinaryTypeIndexNothing)},
		[]byte{byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0, 1, 1, 'q', byte(helper.BinaryTypeIndexBool), 1},
		binary.LittleEndian.AppendUint64([]byte{byte(helper.BinaryTypeIndexFloat64)}, math.Float64bits(math.NaN()))
	empty := object[:7:7]
	empty = append(empty, 0)
	text := []byte{byte(helper.BinaryTypeIndexString), 1, 'x'}
	for _, tc := range []struct {
		row  map[string][]byte
		want string
	}{
		{map[string][]byte{"a": empty, "a.b": text}, `{"a":{},"a.b":"x"}`},
		{map[string][]byte{"a": object, "a.q": text}, `{"a":{"q":true},"a.q":"x"}`},
		{map[string][]byte{"a": text, "a.b": null, "a.b.c": text}, `{"a":"x","a.b":null,"a.b.c":"x"}`},
		{map[string][]byte{"a": null, "a.b": text, "a b": text}, `{"a":{"b":"x"},"a b":"x"}`},
		{map[string][]byte{"a": nan, "a.b": text}, `{"a":null,"a.b":"x"}`},
		{map[string][]byte{"a.b": empty, "a": text}, `{"a":"x","a.b":{}}`},
		{map[string][]byte{"": text, ".b": text, "b": text}, `{"":"x",".b":"x","b":"x"}`},
	} {
		paths := slices.Sorted(maps.Keys(tc.row))
		for range 20 {
			rand.Shuffle(len(paths), func(i, j int) { paths[i], paths[j] = paths[j], paths[i] })
			nested := []byte{byte(helper.BinaryTypeIndexArray), byte(helper.BinaryTypeIndexJSON), 0, 0, 0, 0, 0, 0, 1, byte(len(paths))}
			keys, values := NewString(), NewString()
			data := NewMapBase(keys, values)
			data.AppendLen(len(paths))
			for _, path := range paths {
				keys.Append(path)
				values.Append(string(tc.row[path]))
				nested = append(append(nested, byte(len(path))), path...)
				nested = append(nested, tc.row[path]...)
			}
			src, j := NewJSON(), NewJSON()
			require.NoError(t, src.AppendAny(map[string]any{}))
			src.sharedData = data
			roundTripDynamicJSON(t, src, j)
			for _, text := range []string{
				string(j.ToJSON(0, false, nil)),
				strings.Trim(string(appendSharedJSON(nested, nil, false, nil)), "[]"),
			} {
				assert.JSONEq(t, tc.want, text, "%q", paths)
			}
			inArray, err := decodeSharedValue(nested, nil)
			require.NoError(t, err)
			for _, row := range []any{j.Row(0), inArray.([]any)[0]} {
				got, err := json.Marshal(noNaN(row))
				require.NoError(t, err)
				assert.JSONEq(t, tc.want, string(got), "%q", paths)
			}
		}
	}
	flat := map[string]any{}
	require.NoError(t, NewJSON().flattenMap(map[string]any{"": map[string]any{"b": 1}, "b": 2}, flat))
	assert.Equal(t, map[string]any{".b": 1, "b": 2}, flat)
	j := NewJSON()
	require.ErrorContains(t, j.AppendAny(map[string]any{"a": map[string]any{"b": 1}, "a.b": 2}), "twice")
	cyclic := map[string]any{}
	cyclic["a"] = cyclic
	require.ErrorContains(t, j.AppendAny(cyclic), "deep")
	assert.Equal(t, 0, j.NumRow())
}

// noNaN returns v, a row, with nil for a NaN, as JSON has it.
func noNaN(v any) any {
	row, ok := v.(map[string]any)
	if !ok {
		return v
	}
	for k, val := range row {
		if f, ok := val.(float64); ok && math.IsNaN(f) {
			row[k] = nil
		}
	}
	return row
}
