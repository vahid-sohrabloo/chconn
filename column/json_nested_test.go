package column

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// The server writes version 4 only into the parts of a MergeTree table. Its
// shared data is not a plain Map there.
func TestJSONPartVersionRefused(t *testing.T) {
	header := binary.LittleEndian.AppendUint64(nil, 4)
	header = append(header, 0, 1, 1, 0) // no paths, shared data of version 1 in one bucket, no statistics
	col := NewJSON()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("JSON")}))
	err := col.ReadHeader(readerwriter.NewReader(bytes.NewReader(append(header, make([]byte, 16)...))), &shared.ServerInfo{})
	require.EqualError(t, err, "json: unsupported serialization version 4")
}

func typedJSON(t *testing.T, chType string) *JSON {
	t.Helper()
	col := NewJSON()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	return col
}

// An object at a typed path is the value of that path, unless paths below it
// are typed too: then it is made of paths, as in ClickHouse 26.3.
func TestJSONObjectAtTypedPath(t *testing.T) {
	type object = map[string]any
	type nested struct {
		A int64          `json:"a"`
		N sql.NullString `json:"n"`
		K struct {
			B string `json:"b"`
		} `json:"k"`
	}
	type row struct {
		J nested `json:"j"`
		X int64  `json:"x"`
	}
	rowValue := row{X: 1}
	rowValue.J.A, rowValue.J.K.B = 7, "b"
	rowValue.J.N = sql.NullString{String: "n", Valid: true}
	wantRow := object{"j": object{"a": int64(7), "n": "n", "k": object{"b": "b"}}, "x": int64(1)}

	for _, tc := range []struct {
		chType string
		value  any
		want   object
		typed  any // at j, when it is not the value in want
	}{
		{chType: "JSON(j JSON)", value: object{"j": object{"a": int64(7)}}},
		{chType: "JSON(j JSON)", value: object{"j": object{}}},
		{chType: "JSON(j JSON)", value: object{"j": object{"a": int64(7)}, "j.a": int64(8)}, typed: object{"a": int64(7)}},
		{chType: "JSON(j JSON(a Int64))", value: object{"j": object{"a": int64(7), "k": object{"b": "b"}}}},
		{chType: "JSON(k.j JSON)", value: object{"k": object{"j": object{"a": int64(7)}, "b": "b"}}},
		{chType: "JSON(j JSON)", value: rowValue, want: wantRow},
		{chType: "JSON(j Variant(Int64, JSON))", value: rowValue, want: wantRow},
		{chType: "JSON(j JSON)", value: &row{X: 1}, want: object{"j": object{}, "x": int64(1)}},
		{chType: "JSON(j Map(String, Int64))", value: object{"j": object{"a": int64(7), "b.c": int64(8)}},
			want: object{"j": map[any]any{"a": int64(7), "b.c": int64(8)}}},
		{chType: "JSON(j Map(String, JSON))", value: object{"j": object{"a": object{"b": int64(8)}}},
			want: object{"j": map[any]any{"a": object{"b": int64(8)}}}},
		{chType: "JSON(j Variant(Int64, JSON))", value: object{"j": object{"a": int64(7)}}},
		// Paths below the typed one are typed too.
		{chType: "JSON(j JSON, j.a Int64)", value: object{"j": object{"a": int64(7), "b": "b"}},
			want: object{"j": object{}, "j.a": int64(7), "j.b": "b"}},
		{chType: "JSON(j JSON, j.a Int64)", value: object{"j": object{}, "j.a": int64(7), "j.b": "b"}, typed: object{}},
		{chType: "JSON(j JSON, j.k JSON)", value: object{"j": object{"k": object{"b": "b"}}},
			want: object{"j": object{}, "j.k": object{"b": "b"}}},
		{chType: "JSON(j JSON, j.a Int64)", value: rowValue,
			want: object{"j": object{}, "j.a": int64(7), "j.n": "n", "j.k.b": "b", "x": int64(1)}},
		// These have no object: NULL, and the paths below it.
		{chType: "JSON(j Nullable(Int64))", value: object{"j": object{"a": int64(7)}}},
		{chType: "JSON(j Dynamic)", value: object{"j": object{"a": int64(7)}}},
		{chType: "JSON(j Variant(Int64, String))", value: rowValue, want: wantRow},
	} {
		col := typedJSON(t, tc.chType)
		require.NoError(t, col.AppendAny(tc.value), "%s %v", tc.chType, tc.value)
		want := tc.want
		if want == nil {
			want = tc.value.(object)
		}
		require.Equal(t, any(want), col.RowAny(0), tc.chType)
		if tc.typed != nil {
			require.Equal(t, tc.typed, col.typedColumns[0].RowAny(0), tc.chType)
		}
		read := typedJSON(t, tc.chType)
		roundTripDynamicJSON(t, col, read)
		require.Equal(t, any(want), read.RowAny(0), tc.chType)
		if _, ok := tc.value.(row); ok {
			var got row
			require.NoError(t, read.Scan(0, &got), tc.chType)
			require.Equal(t, tc.value, got, tc.chType)
		}
	}

	for chType, value := range map[string]any{
		"JSON(j Tuple(a Int64))":     object{"j": object{"a": int64(7)}},
		"JSON(j Int64)":              object{"j": object{"a": int64(7)}},
		"JSON(j Map(String, Int64))": object{"j": object{"a": "x"}},
		"JSON(j String)":             rowValue,
		"JSON(j JSON(a Int64))":      object{"j": object{"b": int64(7)}},
	} {
		col := typedJSON(t, chType)
		require.ErrorContains(t, col.AppendAny(value), `append to typed path "j"`, chType)
		require.Zero(t, col.NumRow())
		require.Zero(t, col.typedColumns[0].NumRow(), chType)
	}
}

// The JSON in an array has its type, with the typed paths, too.
func TestJSONInArraysType(t *testing.T) {
	for level, chType := range []string{"JSON(a Int64)", "Array(JSON(a Int64))", "Array(Array(JSON(a Int64)))", "Array(Array(Array(JSON(a Int64))))"} {
		col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err)
		require.Equal(t, chType, col.FullType())
		// Only SetColumnHeader takes the typed paths.
		value := any(map[string]any{"a": int64(7)})
		switch level {
		case 1:
			value = []any{value}
		case 2:
			value = [][]any{{value}}
		case 3:
			value = [][][]any{{{value}}}
		}
		require.NoError(t, col.AppendAny(value))
		require.ErrorContains(t, col.ValidateInsert(), "set it with SetColumnHeader", chType)
	}
}

// A refused version is not the version of the rows appended after it.
func TestJSONAppendAfterRefusedVersion(t *testing.T) {
	col, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	version4 := binary.LittleEndian.AppendUint64(nil, 4)
	require.Error(t, col.ReadHeader(readerwriter.NewReader(bytes.NewReader(version4)), &shared.ServerInfo{}))
	col.Reset()
	require.NoError(t, col.AppendAny(map[string]any{"a": int64(7)}))
	roundTripDynamicJSON(t, col, dst)
	require.Equal(t, map[string]any{"a": int64(7)}, dst.RowAny(0))
}
