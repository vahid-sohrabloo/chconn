package column

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"reflect"
	"strings"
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
		{chType: "JSON(j JSON)", value: &row{X: 1},
			want: object{"j": object{"a": int64(0), "k": object{"b": ""}}, "x": int64(1)}},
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
	for level := range 4 {
		chType := strings.Repeat("Array(", level) + "JSON(a Int64)" + strings.Repeat(")", level)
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

// A refused row adds no path, and no type of a path, to a JSON at any depth.
func TestJSONRefusedRowAddsNoPath(t *testing.T) {
	type object = map[string]any
	header := func(col ColumnCore) string {
		require.NoError(t, col.ValidateInsert())
		w := readerwriter.NewWriter()
		w.Server = &shared.ServerInfo{}
		col.HeaderWriter(w)
		return w.Output().String()
	}
	for _, tc := range []struct {
		chType    string
		good, bad any // of j
	}{
		{"JSON", object{"a": int64(1)}, object{"b": "x", "a": "x"}},
		{"JSON(k JSON)", object{"k": object{"a": int64(1)}}, object{"k": object{"b": "x", "a": "x"}}},
		{"Array(JSON)", []any{object{"a": int64(1)}, object{}}, []any{object{"a": "x"}, object{"b": "x"}}},
		{"Map(String, JSON)", object{"m": object{"a": int64(1)}}, object{"m": object{"a": "x", "b": "x"}}},
		{"Variant(Int64, JSON)", object{"a": int64(1)}, object{"b": "x", "a": "x"}},
		{"Dynamic", int64(1), "x"},
	} {
		col := typedJSON(t, "JSON(j "+tc.chType+", z Int64)")
		good, bad := object{"j": tc.good, "z": int64(2), "p": int64(3)}, object{"j": tc.bad, "p": "x", "q": "x"}
		require.NoError(t, col.AppendAny(good), tc.chType)
		require.NoError(t, col.AppendAny(good), tc.chType)
		want := header(col)
		require.ErrorContains(t, col.AppendAny(bad), `append nil to typed path "z"`, tc.chType)
		require.Equal(t, want, header(col), tc.chType)
		require.NoError(t, col.AppendAny(good), tc.chType)
		require.Equal(t, want, header(col), tc.chType)
		require.Equal(t, 3, col.NumRow())
		require.Equal(t, col.RowAny(0), col.RowAny(2), tc.chType)

		// Paths that rows have stay, also when those rows moved.
		moved := object{"j": tc.bad, "p": "x", "q": "x", "z": int64(4)}
		require.NoError(t, col.AppendAny(moved), tc.chType)
		row := col.RowAny(3)
		col.Delete(0, 3)
		require.Error(t, col.AppendAny(bad), tc.chType)
		require.Equal(t, 1, col.NumRow())
		require.Equal(t, row, col.RowAny(0), tc.chType)
		col.Reset()
		require.NoError(t, col.AppendAny(moved), tc.chType)
		require.Error(t, col.AppendAny(bad), tc.chType)
		require.Equal(t, row, col.RowAny(0), tc.chType)
	}

	// Nor do they to a block read.
	src, read := typedJSON(t, "JSON(z Int64)"), typedJSON(t, "JSON(z Int64)")
	good := object{"a": int64(1), "z": int64(2)}
	require.NoError(t, src.AppendAny(good))
	roundTripDynamicJSON(t, src, read)
	want := header(read)
	require.Error(t, read.AppendAny(object{"a": "x", "b": "x"}))
	require.Equal(t, want, header(read))
	require.NoError(t, read.AppendAny(object{"a": "x", "z": int64(3)}))
	require.Error(t, read.AppendAny(object{"a": 1.5}))
	require.Equal(t, any(good), read.RowAny(0))
	require.Equal(t, any(object{"a": "x", "z": int64(3)}), read.RowAny(1))
	require.NoError(t, read.ValidateInsert())

	// A value that the column of its type refuses adds no type either.
	d := NewDynamic()
	want = header(d)
	require.Error(t, d.AppendAny((*int64)(nil)))
	require.Equal(t, want, header(d))
}

func TestJSONTypedBelow(t *testing.T) {
	col := typedJSON(t, "JSON(j Int64, j-x Int64, j.a Int64, j.b.c Int64, `j/` Int64, k Int64, l.a Int64, jj Int64)")
	for path, want := range map[string]bool{
		"j": true, "j.b": true, "l": true, "j.a": false, "j-x": false, "k": false, "jj": false, "": false, "a": false, "z": false, "j.b.c": false,
	} {
		require.Equal(t, want, col.typedBelow(path), path)
	}
}

// wrappedRow has its Value and Scan on the pointer.
type wrappedRow struct{ s string }

func (w *wrappedRow) Value() (driver.Value, error) { return w.s, nil }

func (w *wrappedRow) Scan(v any) error {
	w.s, _ = v.(string)
	return nil
}

func TestJSONNestedPointerValuer(t *testing.T) {
	type nested struct {
		V wrappedRow `json:"v"`
	}
	type row struct {
		J nested `json:"j"`
	}
	value := row{nested{wrappedRow{"x"}}}
	for _, chType := range []string{"JSON", "JSON(j JSON)", "JSON(j JSON(v String))", "JSON(j Variant(Int64, JSON))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(&value), chType)
		roundTripDynamicJSON(t, src, dst)
		require.Equal(t, map[string]any{"j": map[string]any{"v": "x"}}, dst.RowAny(0), chType)
		var got row
		require.NoError(t, dst.Scan(0, &got), chType)
		require.Equal(t, value, got, chType)
	}
}

// Scan fills a pointer to a struct from a typed path as it does a struct.
func TestJSONScanNestedPointer(t *testing.T) {
	type nested struct {
		A int64               `json:"a"`
		K *struct{ B string } `json:"k"`
	}
	type row struct {
		J *nested `json:"j"`
	}
	for _, chType := range []string{"JSON(j JSON)", "JSON(j JSON(a Int64))", "JSON(j Variant(Int64, JSON))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"j": map[string]any{"a": int64(7)}}))
		roundTripDynamicJSON(t, src, dst)
		for _, got := range []row{{}, {&nested{A: 1}}} {
			require.NoError(t, dst.Scan(0, &got), chType)
			require.Equal(t, int64(7), got.J.A, chType)
		}
		var top *row
		require.NoError(t, dst.Scan(0, &top), chType)
		require.Equal(t, int64(7), top.J.A, chType)
	}
	src := typedJSON(t, "JSON(j JSON(k JSON))")
	require.NoError(t, src.AppendAny(map[string]any{"j": map[string]any{"k": map[string]any{"B": "x"}}}))
	var got row
	require.NoError(t, src.Scan(0, &got))
	require.Equal(t, "x", got.J.K.B)
	var number *int64
	require.ErrorContains(t, src.Scan(0, &number), "unsupported scan destination")
	require.Nil(t, number)
}

// A Dynamic can have the object at a typed path in its shared data.
func TestJSONScanSharedDynamicObject(t *testing.T) {
	const chType = "JSON(j Dynamic(max_types=0))"
	type nested struct {
		T uint8 `json:"t"`
	}
	read := func(data string) *JSON {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		shared := NewSharedVariant()
		src.typedColumns[0] = NewDynamic(shared)
		require.NoError(t, src.AppendAny(map[string]any{}))
		src.typedColumns[0].Remove(0) // for the encoded value
		require.NoError(t, shared.AppendAny(data))
		roundTripDynamicJSON(t, src, dst)
		return dst
	}
	object := read(string(sharedJSONValue))
	var got struct {
		J nested `json:"j"`
	}
	require.NoError(t, object.Scan(0, &got))
	require.Equal(t, uint8(5), got.J.T)
	var pointer struct {
		J *nested `json:"j"`
	}
	require.NoError(t, object.Scan(0, &pointer))
	require.Equal(t, &nested{5}, pointer.J)

	var wrong struct {
		J struct {
			T []int64 `json:"t"`
		} `json:"j"`
	}
	require.ErrorContains(t, object.Scan(0, &wrong), `"j"`)
	require.ErrorContains(t, read(string(sharedJSONValue[:len(sharedJSONValue)-1])).Scan(0, &got), `"j"`)

	number := read("\x02\x05") // a UInt16 needs another byte
	require.ErrorContains(t, number.Scan(0, &got), `"j"`)
	got.J.T = 1
	require.NoError(t, read("\x01\x05").Scan(0, &got)) // a UInt8 is not an object, so there is no j.t
	require.Zero(t, got.J.T)
}

// Whatever holds an object, its typed paths get their values.
func TestJSONObjectWithTypedPathsBelow(t *testing.T) {
	type object = map[string]any
	type nested struct {
		A int64  `json:"a"`
		B string `json:"b"`
	}
	type pointer struct {
		J *nested `json:"j"`
	}
	type mapped struct {
		J object `json:"j"`
	}
	type deep struct {
		D *mapped `json:"d"`
	}
	for _, tc := range []struct {
		chType string
		value  any
	}{
		{"JSON(j JSON, j.a Nullable(Int64))", pointer{&nested{7, "b"}}},
		{"JSON(j JSON, j.a Nullable(Int64))", &pointer{&nested{7, "b"}}},
		{"JSON(j JSON, j.a Int64)", mapped{object{"a": int64(7), "b": "b"}}},
		{"JSON(j JSON, j.a Nullable(Int64))", object{"j": nested{7, "b"}}},
		{"JSON(j JSON, j.a Nullable(Int64))", object{"j": &nested{7, "b"}}},
		{"JSON(j JSON, j.a Nullable(Int64))", object{"j": &JSONValue{map[string]any{"a": int64(7), "b": "b"}}}},
		{"JSON(j.a Nullable(Int64))", pointer{&nested{7, "b"}}},
		{"JSON(j.a Int64)", mapped{object{"a": int64(7), "b": "b"}}},
		{"JSON(j Dynamic, j.a Int64)", mapped{object{"a": int64(7), "b": "b"}}},
		{"JSON(d JSON, d.j JSON, d.j.a Int64)", deep{&mapped{object{"a": int64(7), "b": "b"}}}},
	} {
		inner := object{"j": object{"a": int64(7), "b": "b"}}
		if _, ok := tc.value.(deep); ok {
			inner = object{"d": inner}
		}
		want, src, dst := typedJSON(t, tc.chType), typedJSON(t, tc.chType), typedJSON(t, tc.chType)
		require.NoError(t, want.AppendAny(inner))
		require.NoError(t, src.AppendAny(tc.value), "%s %T", tc.chType, tc.value)
		require.Equal(t, want.RowAny(0), src.RowAny(0), "%s %T", tc.chType, tc.value)
		roundTripDynamicJSON(t, src, dst)

		// Scan puts the paths together again.
		if reflect.TypeOf(tc.value).Kind() == reflect.Struct {
			got := reflect.New(reflect.TypeOf(tc.value))
			require.NoError(t, dst.Scan(0, got.Interface()), tc.chType)
			require.Equal(t, tc.value, got.Elem().Interface(), tc.chType)
		}
	}

	// A row without the object keeps the pointer and the map nil.
	col := typedJSON(t, "JSON(j.a Nullable(Int64))")
	require.NoError(t, col.AppendAny(object{"x": "y"}))
	var p pointer
	require.NoError(t, col.Scan(0, &p))
	require.Nil(t, p.J)
	var m mapped
	require.NoError(t, col.Scan(0, &m))
	require.Nil(t, m.J)

	require.ErrorContains(t, col.AppendAny(struct {
		J object `json:"j"`
		A int64  `json:"j.a"`
	}{object{"a": int64(1)}, 2}), `path "j.a" is given twice`)
	require.Equal(t, 1, col.NumRow())
}
