package column

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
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
	v, err := decodeSharedValue(sharedJSONValue)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"t": uint8(5), "o": map[string]any{"s": "x"}, "n": nil}, v)
	assert.JSONEq(t, `{"t":5,"o":{"s":"x"},"n":null}`, string(appendSharedJSON(sharedJSONValue, false, nil)))

	for n := 1; n < len(sharedJSONValue); n++ {
		_, err := decodeSharedValue(sharedJSONValue[:n])
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "%d bytes", n)
		assert.Equal(t, "null", string(appendSharedJSON(sharedJSONValue[:n], false, nil)))
	}
	bad := bytes.Clone(sharedJSONValue)
	bad[1] = 1
	_, err = decodeSharedValue(bad)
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
	_, err := decodeSharedValue(nested(sharedMaxDepth - 1))
	require.NoError(t, err)
	_, err = decodeSharedValue(nested(100000))
	require.ErrorContains(t, err, "depth")
	assert.Equal(t, "null", string(appendSharedJSON(nested(100000), false, nil)))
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
	_, err := decodeSharedValue(b)
	require.ErrorContains(t, err, "typed paths")
}

func TestJSONKeysBound(t *testing.T) {
	keys := newJSONKeys(1)
	total := 0
	for i := range 1000 {
		total += len(keys.split(strings.Repeat(".", 500) + strconv.Itoa(i)))
	}
	assert.LessOrEqual(t, total, 140_000)
	assert.Equal(t, []string{"a", "b"}, keys.split("a.b"))
}

// Any sequence of calls leaves the column with exactly the rows of the model,
// or refuses to insert them.
func TestJSONRandomCalls(t *testing.T) {
	const typed = "JSON(a Int64, s String)"
	refused, inserted := 0, 0
	for seed := range uint64(3000) {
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
	assert.Equal(t, "a", string(typed[0].Name))
	assert.Equal(t, "Enum8('x)\\'' = 1, 'b\\\\' = 2, 'c, d' = 3)", string(typed[0].ChType))
	assert.Equal(t, "SKIP", string(typed[1].Name))
	assert.Equal(t, "Int64", string(typed[1].ChType))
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
	require.Error(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(b Array(JSON))")}))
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
	require.NoError(t, scanShared(v.Field(0), data, newJSONKeys(1)))
	require.Len(t, dest.Items, 1)
	assert.Equal(t, "x", dest.Items[0].S)
	assert.Equal(t, types.DateTime64(far.UnixMilli()), dest.Items[0].M)
	assert.Equal(t, types.DateTime64(1_700_000_000_123_456), dest.Items[0].N)
	assert.Equal(t, int64(7), dest.Items[0].I.K)

	want, err := decodeSharedValue(data)
	require.NoError(t, err)
	require.NoError(t, scanShared(v.Field(1), data, newJSONKeys(1)))
	assert.Equal(t, want.([]any)[0], any(dest.Maps[0]))
	require.NoError(t, scanShared(v.Field(2), data, newJSONKeys(1)))
	assert.Equal(t, want, dest.Any)
	require.Error(t, scanShared(v.Field(3), data, newJSONKeys(1)))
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
