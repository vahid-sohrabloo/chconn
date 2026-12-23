package column

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// A zero field is what AppendAny makes of its value, unless the Enum has no 0.
func TestJSONZeroFieldAsAppendAny(t *testing.T) {
	type (
		n8  int8
		n64 int64
	)
	for _, tc := range []struct {
		chType string
		value  any
		want   string // "" when it is refused
	}{
		{"Nullable(Int64)", struct{ A n64 }{}, `"0"`},
		{"Nullable(Int64)", struct{ A time.Duration }{}, `"0"`},
		{"Nullable(Decimal(9, 2))", struct{ A int32 }{}, `"0"`},
		{"Nullable(Decimal(18, 2))", struct{ A int64 }{}, `"0"`},
		{"Nullable(Decimal(18, 2))", struct{ A string }{}, `null`},
		{"Nullable(Enum8('ok' = 0))", struct{ A n8 }{}, `"ok"`},
		{"Nullable(Enum8('a' = 1))", struct{ A n8 }{}, `null`},
		{"Enum8('a' = 1)", struct{ A n8 }{}, ``},
		{"Enum8('a' = 1)", struct{ A int8 }{}, ``},
		{"Enum8('a\\' = 0,' = 1)", struct{ A int8 }{}, ``},
		{"Nullable(Enum16('b' = 1, 'a\\\\' = 0))", struct{ A int16 }{}, `not null`},
		{"Nullable(Enum8('b'=1,'a'=0))", struct{ A int8 }{}, `not null`},
		{"Nullable(Enum8('a' = +0))", struct{ A int8 }{}, `not null`},
		{"Variant(Enum16('bad' = 1), Int8)", struct{ A int8 }{}, `0`},
		{"Variant(Enum8('bad' = 1), String)", struct{ A int8 }{}, `null`},
		{"Variant(Enum8('a' = 0), String)", struct{ A int8 }{}, `"a"`},
	} {
		col := typedJSON(t, "JSON(A "+tc.chType+")")
		err := col.AppendAny(tc.value)
		if tc.want == "" {
			require.Error(t, err, tc.chType)
			require.Zero(t, col.NumRow(), tc.chType)
			continue
		}
		require.NoError(t, err, tc.chType)
		if tc.want == "not null" {
			require.False(t, isNilPointer(col.typedColumns[0].RowAny(0)), tc.chType)
			continue
		}
		require.JSONEq(t, tc.want, string(col.typedColumns[0].ToJSON(0, false, nil)), tc.chType)
	}
}

// The paths below a NULL are read into a map or a pointer to a struct.
func TestJSONScanBelowNull(t *testing.T) {
	type nested struct {
		A int64 `json:"a"`
	}
	for _, parent := range []string{"Nullable(Int64)", "Variant(Int64, String)", "Dynamic"} {
		col := typedJSON(t, "JSON(j "+parent+", j.a Int64)")
		require.NoError(t, col.AppendAny(map[string]any{"j": map[string]any{"a": int64(7)}}), parent)
		var m struct {
			J map[string]any `json:"j"`
		}
		require.NoError(t, col.Scan(0, &m), parent)
		require.Equal(t, map[string]any{"a": int64(7)}, m.J, parent)
		var p struct {
			J *nested `json:"j"`
		}
		require.NoError(t, col.Scan(0, &p), parent)
		require.Equal(t, &nested{7}, p.J, parent)
		require.NoError(t, col.AppendAny(map[string]any{"j": int64(5), "j.a": int64(8)}), parent)
		require.Error(t, col.Scan(1, &p), parent) // the row has a number there
	}
}

// Paths that are all NULL make no object, at any depth. One that is there stays.
func TestJSONScanOnlyNullsBelow(t *testing.T) {
	type k struct {
		A *int64 `json:"a"`
	}
	type j struct {
		K *k `json:"k"`
	}
	type row struct {
		J *j             `json:"j"`
		M map[string]any `json:"m"`
	}
	col := typedJSON(t, "JSON(j.k.a Nullable(Int64), m.k.a Nullable(Int64))")
	require.NoError(t, col.AppendAny(map[string]any{}))
	var got row
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, row{}, got)

	col = typedJSON(t, "JSON(j JSON, j.k.a Nullable(Int64), m JSON)")
	require.NoError(t, col.AppendAny(map[string]any{"j": map[string]any{}, "m": map[string]any{}}))
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, row{J: &j{}, M: map[string]any{}}, got)
}

type pointerCycle *pointerCycle

func TestJSONPointerCycles(t *testing.T) {
	var v any
	v = &v
	var p pointerCycle
	p = &p
	for _, chType := range []string{"JSON", "JSON(A.X Nullable(Int64))", "JSON(A Dynamic)", "JSON(A Int64)"} {
		for _, value := range []any{
			struct{ A any }{v}, map[string]any{"A": v}, struct{ A pointerCycle }{p}, map[string]any{"A": p},
		} {
			done := make(chan error, 1)
			go func() { done <- typedJSON(t, chType).AppendAny(value) }()
			select {
			case err := <-done:
				require.Error(t, err, chType)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: append of %T does not return", chType, value)
			}
		}
	}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
		src, col := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"A": int64(1)}))
		roundTripDynamicJSON(t, src, col)
		var dest pointerCycle
		require.Error(t, col.Scan(0, &dest), chType)
		var field struct{ A pointerCycle }
		require.Error(t, col.Scan(0, &field), chType)
		for _, dest := range []any{
			(*any)(nil), (*string)(nil), (*[]byte)(nil), (*map[string]any)(nil), (**map[string]any)(nil), (*struct{})(nil), nil,
		} {
			require.Error(t, col.Scan(0, dest), "%T", dest)
		}
	}
}

// A refused value leaves the types that the header has named.
func TestDynamicRefusedAfterHeader(t *testing.T) {
	for _, read := range []bool{true, false} {
		d := NewDynamic()
		require.NoError(t, d.AppendAny(int64(11)))
		if read {
			dst := NewDynamic()
			roundTripDynamicJSON(t, d, dst)
			d = dst
		}
		require.NoError(t, d.AppendAny(2.5))
		d.Delete(1, 2)
		list := NewArrayBase(d)
		d.HeaderWriter(readerwriter.NewWriter())
		refused := []any{"new", func() {}}
		if read {
			refused = []any{int64(9), "new", func() {}}
		}
		require.Error(t, list.AppendAny(refused))
		require.Equal(t, 1, d.NumRow())
		_, err := d.WriteTo(&bytes.Buffer{})
		require.NoError(t, err, "read %v", read)
	}
}

// After a refused object, a JSON with no rows takes text again.
func TestVariantAfterRefusedJSON(t *testing.T) {
	list := typedJSON(t, "JSON(A Int64)").Array()
	v := NewVariant(list, NewString().Array(), New[int64]())
	require.NoError(t, v.AppendAny(int64(1)))
	require.Error(t, v.AppendAny([]any{map[string]any{"A": int64(1)}, map[string]any{"A": "bad"}}))
	require.NoError(t, v.AppendAny([]any{`{"A":2}`}))
	require.Equal(t, 1, list.NumRow())
}
