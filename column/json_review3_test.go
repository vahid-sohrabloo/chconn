package column

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A JSONValue field is an object of paths, as a value and as a pointer.
func TestJSONValueField(t *testing.T) {
	type object = map[string]any
	type value struct {
		ID int64     `json:"id"`
		J  JSONValue `json:"j"`
	}
	type pointer struct {
		ID int64      `json:"id"`
		J  *JSONValue `json:"j"`
	}
	jv := func(a int64, b string) JSONValue {
		return JSONValue{object{"a": a, "k.b": b}}
	}
	want := []string{`{"a":1,"k":{"b":"x"}}`, `{"a":2,"k":{"b":"y"}}`}
	text := func(v any) string { // a Nullable gives a pointer
		b, err := json.Marshal(v)
		require.NoError(t, err)
		return string(b)
	}
	for _, chType := range []string{
		"JSON", "JSON(max_dynamic_paths=0)", "JSON(id Int64)", "JSON(j.a Nullable(Int64))", "JSON(j.a Nullable(Int64), j.k.b Nullable(String))",
		"JSON(j JSON)", "JSON(j JSON, j.a Nullable(Int64))", "JSON(j JSON, j.a Nullable(Int64), max_dynamic_paths=0)",
	} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		one, two := jv(1, "x"), jv(2, "y")
		require.NoError(t, src.AppendAny(value{1, one}), chType)
		require.NoError(t, src.AppendAny(pointer{2, &two}), chType)
		require.NoError(t, src.AppendAny(value{ID: 3}), chType)
		require.NoError(t, src.AppendAny(value{4, *NewJSONValue()}), chType)
		roundTripDynamicJSON(t, src, dst)
		for _, col := range []*JSON{src, dst} {
			var v value // reused
			var p pointer
			for i, w := range want {
				var j object
				require.NoError(t, json.Unmarshal([]byte(w), &j))
				j["a"] = int64(i + 1)
				byMap := typedJSON(t, chType)
				require.NoError(t, byMap.AppendAny(object{"id": int64(i + 1), "j": j}), chType)
				require.JSONEq(t, text(byMap.RowAny(0)), text(col.RowAny(i)), chType)
				require.NoError(t, col.Scan(i, &v), chType)
				require.JSONEq(t, w, text(v.J.NestedMap()), chType)
				require.NoError(t, col.Scan(i, &p), chType)
				require.NotNil(t, p.J, chType)
				require.JSONEq(t, w, text(p.J.NestedMap()), chType)
			}
			for i := 2; i < 4; i++ {
				require.NoError(t, col.Scan(i, &v), chType)
				require.NotContains(t, v.J.ValuesByPath(), "k.b", chType, "a value of another row")
			}
			var all JSONValue
			require.NoError(t, col.Scan(0, &all), chType)
			again := typedJSON(t, chType)
			require.NoError(t, again.AppendAny(all), chType)
			require.Equal(t, col.RowAny(0), again.RowAny(0), chType)
		}
	}
}

// A dotted path next to a whole object is not in its JSONValue, and a value that is
// no object is an error.
func TestJSONValueFieldOther(t *testing.T) {
	type row struct {
		J JSONValue `json:"j"`
	}
	col := typedJSON(t, "JSON(j JSON)")
	require.NoError(t, col.AppendAny(map[string]any{"j": map[string]any{"a": int64(7)}, "j.a": int64(8)}))
	var got row
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, map[string]any{"a": int64(7)}, got.J.ValuesByPath())

	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(j Int64)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"j": int64(7)}), chType)
		roundTripDynamicJSON(t, src, dst)
		require.Error(t, dst.Scan(0, &got), chType)
	}

	shared := NewSharedVariant()
	require.NoError(t, shared.AppendAny(string(sharedJSONValue)))
	var v JSONValue
	require.NoError(t, shared.Scan(0, &v))
	require.Equal(t, shared.RowAny(0), any(v.NestedMap()))
}

// A key that is refused leaves no value of it.
func TestMapRefusedKey(t *testing.T) {
	for name, values := range map[string]Column[any]{
		"Dynamic": NewDynamic(), "Variant": NewVariant(New[int64](), NewString()),
	} {
		keys := NewDynamic(New[int64]())
		col := NewMap[any, any](keys, values)
		require.NoError(t, col.AppendAny(map[any]any{int64(1): int64(1)}), name)
		require.Error(t, col.AppendAny(map[any]any{true: int64(1)}), name)
		require.Error(t, col.AppendAny(map[any]any{int64(2): int64(1), true: int64(1)}), name)
		require.Equal(t, []int{1, 1, 1}, []int{col.NumRow(), keys.NumRow(), values.NumRow()}, name)
		require.NoError(t, col.ValidateInsert(), name)
	}
	keys, values := NewDynamic(New[int64]()), New[int64]()
	col := NewMap[any, int64](keys, values)
	require.Error(t, col.AppendAny(map[any]int64{true: 1}))
	require.Equal(t, []int{0, 0, 0}, []int{col.NumRow(), keys.NumRow(), values.NumRow()})
	require.NoError(t, col.AppendAny(map[any]int64{int64(1): 1}))
}

// A NULL in the shared data makes no object, whatever its type.
func TestJSONScanSharedNullTypes(t *testing.T) {
	for name, null := range map[string][]byte{
		"LowCardinality(Nullable(String))": {0x26, 0x23, 0x15, 1},
		"Dynamic":                          {0x2b, 32, 0},
	} {
		v, err := decodeSharedKeys(null, newJSONKeys(1), nil)
		require.NoError(t, err, name)
		require.Nil(t, v, name)
		src, dst := typedJSON(t, "JSON(j.a Nullable(Int64))"), typedJSON(t, "JSON(j.a Nullable(Int64))")
		require.NoError(t, src.AppendAny(map[string]any{}), name)
		shared := NewMap(NewString(), NewString())
		shared.Append(map[string]string{"j.b": string(null)})
		src.sharedData = shared
		roundTripDynamicJSON(t, src, dst)
		var got struct {
			J map[string]any `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &got), name)
		require.Nil(t, got.J, name)
	}
}
