package column

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// jsonWithMember is a JSON with max_dynamic_paths=0 that was read with the
// dynamic path p, whose one row is the first row of col, of the type typ.
func jsonWithMember(t *testing.T, typ string, col ColumnCore) *JSON {
	t.Helper()
	v := NewVariant(col, NewSharedVariant())
	v.discriminators.Append(col.getLocationInParent())
	var data bytes.Buffer
	h := readerwriter.NewWriter()
	h.Uint64(jsonObjectV1SerializationVersion)
	h.Uvarint(1)
	h.Uvarint(1)
	h.String("p")
	h.Uint64(2)
	h.Uvarint(1)
	h.String(typ)
	v.HeaderWriter(h)
	_, err := h.WriteTo(&data)
	require.NoError(t, err)
	_, err = v.WriteTo(&data)
	require.NoError(t, err)
	data.Write(make([]byte, 8)) // no shared data
	j := jsonOfType(t, "JSON(max_dynamic_paths=1)")
	require.NoError(t, j.ReadHeader(readerwriter.NewReader(&data), &shared.ServerInfo{Timezone: "UTC"}))
	require.NoError(t, j.ReadRaw(1))
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(max_dynamic_paths=0)")}))
	return j
}

func columnWithRow(t *testing.T, typ string, value any) ColumnCore {
	t.Helper()
	c, err := ColumnByType([]byte(typ), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte(typ)}))
	require.NoError(t, c.AppendAny(value))
	return c
}

// A value that shared data cannot hold, or that could not be read from it, is
// refused before anything is written.
func TestJSONSharedValueLimits(t *testing.T) {
	const tupleOfDynamic = "Tuple(Dynamic)"
	nested := func(n int) *JSON {
		c := columnWithRow(t, tupleOfDynamic, []any{int64(1)})
		for range n - 1 {
			d := NewDynamic(c)
			d.variant.AppendDiscriminators(c.getLocationInParent())
			c = NewTuple(d)
			c.SetType([]byte(tupleOfDynamic))
		}
		return jsonWithMember(t, tupleOfDynamic, c)
	}
	// What is not refused is read back.
	refused := 0
	for n := 1; n <= sharedMaxDepth+1; n++ {
		j := nested(n)
		if err := j.ValidateInsert(); err != nil {
			require.ErrorContains(t, err, `path "p" is past max_dynamic_paths: shared variant: type nesting`)
			refused++
			continue
		}
		require.Zero(t, refused, n)
		out := jsonOfType(t, "JSON(max_dynamic_paths=0)")
		roundTripDynamicJSON(t, j, out)
		assert.Equal(t, string(j.ToJSON(0, false, nil)), string(out.ToJSON(0, false, nil)))
	}
	require.Positive(t, refused)

	nothings := func(n int) *JSON {
		c, err := ColumnByType([]byte("Array(Nothing)"), 0, false, false, "UTC")
		require.NoError(t, err)
		w := readerwriter.NewWriter()
		w.Uint64(uint64(n))
		var data bytes.Buffer
		_, err = w.WriteTo(&data)
		require.NoError(t, err)
		data.Write(make([]byte, n))
		require.NoError(t, c.ReadHeader(readerwriter.NewReader(&data), &shared.ServerInfo{}))
		require.NoError(t, c.ReadRaw(1))
		return jsonWithMember(t, "Array(Nothing)", c)
	}
	require.NoError(t, nothings(100).ValidateInsert())
	require.ErrorContains(t, nothings(sharedMaxEmptyElements+10).ValidateInsert(),
		`path "p" is past max_dynamic_paths: shared variant: more values`)

	text := jsonWithMember(t, "Tuple(JSON)", columnWithRow(t, "Tuple(JSON)", []any{`{"x":1}`}))
	require.ErrorContains(t, text.ValidateInsert(), "a JSON string has no binary encoding")
}

// A long list is read back: it is within the limits.
func TestJSONSharedLongList(t *testing.T) {
	long := make([]int64, 200_000)
	long[7] = 7
	j := jsonOfType(t, "JSON(max_dynamic_paths=0)", map[string]any{"p": long})
	require.NoError(t, j.ValidateInsert())
	out := jsonOfType(t, "JSON(max_dynamic_paths=0)")
	roundTripDynamicJSON(t, j, out)
	assert.Equal(t, string(j.ToJSON(0, false, nil)), string(out.ToJSON(0, false, nil)))
}

func TestJSONManyDeepSharedPaths(t *testing.T) {
	row := make(map[string]any)
	for i := range 1100 {
		row[fmt.Sprintf("k%d.%sleaf", i, strings.Repeat("x.", 129))] = int64(i)
	}
	j := jsonOfType(t, "JSON(max_dynamic_paths=0)", row)
	out := jsonOfType(t, "JSON(max_dynamic_paths=0)")
	roundTripDynamicJSON(t, j, out)
	for key := range out.Row(0).(map[string]any) {
		require.NotContains(t, key, ".")
	}
}

func TestJSONWriteAfterRowsChanged(t *testing.T) {
	const typ = "JSON(max_dynamic_paths=1, t Int64)"
	// b comes first, so it is the dynamic path.
	rows := []map[string]any{{"t": int64(1), "b": "x"}, {"t": int64(2), "a": int64(1), "b": "y"}}
	for name, change := range map[string]func(j *JSON) error{
		"append": func(j *JSON) error { return j.AppendAny(map[string]any{"t": int64(3), "c": int64(1)}) },
		"remove": func(j *JSON) error { j.Remove(1); return nil },
		"swap":   func(j *JSON) error { j.Remove(1); return j.AppendAny(map[string]any{"t": int64(3), "b": int64(1)}) },
		"delete": func(j *JSON) error { j.Delete(0, 1); return nil },
		"type": func(j *JSON) error {
			return j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(max_dynamic_paths=0, t Int64)")})
		},
		"reset": func(j *JSON) error { j.Reset(); return j.AppendAny(map[string]any{"t": int64(3), "z": "x"}) },
	} {
		j := jsonOfType(t, typ, rows...)
		require.NoError(t, j.ValidateInsert())
		j.HeaderWriter(readerwriter.NewWriter())
		require.NoError(t, change(j))
		_, err := j.WriteTo(io.Discard)
		require.ErrorContains(t, err, "after the header was written", name)
		out := jsonOfType(t, typ)
		roundTripDynamicJSON(t, j, out)
		assert.Equal(t, j.Data(), out.Data(), name)
	}

	// Rows deleted from a block that was read are fine: its header stays right.
	j := jsonOfType(t, typ)
	roundTripDynamicJSON(t, jsonOfType(t, typ, rows...), j)
	var b bytes.Buffer
	h := readerwriter.NewWriter()
	j.HeaderWriter(h)
	_, err := h.WriteTo(&b)
	require.NoError(t, err)
	j.Delete(0, 1)
	_, err = j.WriteTo(&b)
	require.NoError(t, err)
	out := jsonOfType(t, typ)
	require.NoError(t, out.ReadHeader(readerwriter.NewReader(&b), &shared.ServerInfo{}))
	require.NoError(t, out.ReadRaw(1))
	assert.Equal(t, j.Data(), out.Data())
}

// A path appended to a column that was read is not sent as a dynamic one when
// the shared data of its rows has it.
func TestJSONAppendPathOfSharedData(t *testing.T) {
	const typ = "JSON(max_dynamic_paths=1)"
	j := jsonOfType(t, typ)
	roundTripDynamicJSON(t, jsonOfType(t, typ, map[string]any{"a": int64(1)}, map[string]any{"b": int64(2)}), j)
	require.Equal(t, 1, j.sharedPathCount(1))
	require.NoError(t, j.AppendAny(map[string]any{"b": int64(3), "c": int64(4)}))
	out := jsonOfType(t, typ)
	roundTripDynamicJSON(t, j, out)
	assert.Equal(t, []string{"a"}, out.dynamicPaths)
	assert.Equal(t, j.Data(), out.Data())
}

func headerBytes(c ColumnCore) []byte {
	w := readerwriter.NewWriter()
	c.HeaderWriter(w)
	return w.Output().Bytes()
}

// The choice of what to send is made again after every change.
func TestJSONChoosesAgain(t *testing.T) {
	const noPaths = "JSON(max_dynamic_paths=0)"
	j := jsonOfType(t, "JSON(max_dynamic_paths=1)", map[string]any{"p": int64(7)})
	require.NoError(t, j.ValidateInsert())
	j.SetType([]byte(noPaths))
	require.NoError(t, j.ValidateInsert())
	assert.Empty(t, j.write.dynamic, "SetType")

	j = jsonOfType(t, "JSON", map[string]any{"p": int64(7)})
	require.NoError(t, j.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(p Int64)")}))
	j.Remove(0)
	headerBytes(j)
	require.NoError(t, j.ValidateInsert())
	assert.NotPanics(t, func() { headerBytes(j) }, "the typed paths of the new type")

	j = jsonOfType(t, noPaths, map[string]any{"p": int64(7)}, map[string]any{"p": int64(8)})
	j.DeleteFunc(func(row int) bool {
		require.NoError(t, j.ValidateInsert())
		return row == 0
	})
	require.NoError(t, j.ValidateInsert())
	assert.Equal(t, 1, j.write.shared.NumRow(), "DeleteFunc")
}

// The rows of a Dynamic that was read must still be of the types in the header.
func TestDynamicReadChangedAfterHeader(t *testing.T) {
	read := func() *Dynamic {
		src := NewDynamic()
		src.AppendMulti(int64(7), int64(8))
		data := bytes.NewBuffer(headerBytes(src))
		_, err := src.WriteTo(data)
		require.NoError(t, err)
		d := NewDynamic()
		require.NoError(t, d.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
		require.NoError(t, d.ReadHeader(readerwriter.NewReader(data), &shared.ServerInfo{Timezone: "UTC"}))
		require.NoError(t, d.ReadRaw(2))
		return d
	}
	d := read()
	headerBytes(d)
	d.Remove(1)
	_, err := d.WriteTo(io.Discard)
	require.NoError(t, err)
	d.Append(1.5)
	_, err = d.WriteTo(io.Discard)
	require.ErrorContains(t, err, "changed after the header")
	headerBytes(d)
	_, err = d.WriteTo(io.Discard)
	require.NoError(t, err)

	d = read()
	headerBytes(d)
	d.Reset()
	n, err := d.WriteTo(io.Discard)
	require.NoError(t, err)
	assert.Zero(t, n)
}
