package column

import (
	"bytes"
	"io"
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

// A value that shared data cannot hold is refused before anything is written.
func TestJSONSharedTextRefused(t *testing.T) {
	text := jsonWithMember(t, "Tuple(JSON)", columnWithRow(t, "Tuple(JSON)", []any{`{"x":1}`}))
	require.ErrorContains(t, text.ValidateInsert(), "a JSON string has no binary encoding")
}
