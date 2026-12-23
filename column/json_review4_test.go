package column

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// Value of a field's pointer is found below a pointer to a struct, too.
func TestJSONPointerValuerBelowPointer(t *testing.T) {
	type nested struct {
		V wrappedRow `json:"v"`
	}
	type row struct {
		J *nested `json:"j"`
	}
	value := row{&nested{wrappedRow{"x"}}}
	for _, chType := range []string{"JSON(j JSON)", "JSON(j JSON(v String))", "JSON(j Variant(Int64, JSON))", "JSON(j.v String)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(value), chType)
		roundTripDynamicJSON(t, src, dst)
		require.Equal(t, map[string]any{"j": map[string]any{"v": "x"}}, dst.RowAny(0), chType)
	}
}

// A Map with string keys at a typed path fills a struct and a pointer to one.
func TestJSONScanMapIntoStruct(t *testing.T) {
	type object = map[string]any
	type inner struct {
		A int64 `json:"a"`
		B int64 `json:"b"`
	}
	type value struct {
		J inner `json:"j"`
	}
	type pointer struct {
		J *inner `json:"j"`
	}
	for _, chType := range []string{
		"JSON(j Map(String, Int64))", "JSON(j Map(LowCardinality(String), Int64))", "JSON(j Variant(Int64, Map(String, Int64)))",
	} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(object{"j": map[string]int64{"z": 1}}), chType)
		require.NoError(t, src.AppendAny(object{"j": map[string]int64{"a": 7, "z": 1}}), chType)
		roundTripDynamicJSON(t, src, dst)
		var v value
		require.NoError(t, dst.Scan(1, &v), chType)
		require.Equal(t, inner{A: 7}, v.J, chType)
		var p pointer
		require.NoError(t, dst.Scan(1, &p), chType)
		require.Equal(t, &inner{A: 7}, p.J, chType)
	}

	// The struct in a value, and a dotted key.
	type deep struct {
		J struct {
			K inner `json:"k"`
		} `json:"j"`
	}
	for chType, j := range map[string]any{
		"JSON(j Map(String, Map(String, Int64)))": map[string]map[string]int64{"k": {"a": 7}},
		"JSON(j Map(String, JSON))":               map[string]any{"k": object{"a": int64(7)}},
		"JSON(j Map(String, Int64))":              map[string]int64{"k.a": 7},
	} {
		col := typedJSON(t, chType)
		require.NoError(t, col.AppendAny(object{"j": j}), chType)
		var got deep
		require.NoError(t, col.Scan(0, &got), chType)
		require.Equal(t, inner{A: 7}, got.J.K, chType)
	}

	// A Scanner is told of a key that is not there.
	col := typedJSON(t, "JSON(j Map(String, Int64))")
	require.NoError(t, col.AppendAny(object{"j": map[string]int64{}}))
	var null struct {
		J struct {
			A sql.NullInt64 `json:"a"`
		} `json:"j"`
	}
	null.J.A = sql.NullInt64{Int64: 5, Valid: true}
	require.NoError(t, col.Scan(0, &null))
	require.False(t, null.J.A.Valid)

	for chType, j := range map[string]any{
		"JSON(j Map(Int64, Int64))":   map[int64]int64{1: 7},
		"JSON(j Map(String, String))": map[string]string{"a": "x"},
	} {
		col := typedJSON(t, chType)
		require.NoError(t, col.AppendAny(object{"j": j}), chType)
		require.ErrorContains(t, col.Scan(0, new(value)), `"j"`, chType)
		require.ErrorContains(t, col.Scan(0, new(pointer)), `"j"`, chType)
	}
}

// A Scanner that refuses a NULL is not given one for a key that is there.
func TestJSONScanMapIntoScannerWithoutNull(t *testing.T) {
	type inner struct {
		A noNullScanner `json:"a"`
	}
	type outer struct {
		K inner `json:"k"`
	}
	col := typedJSON(t, "JSON(j Map(String, String))")
	require.NoError(t, col.AppendAny(map[string]any{"j": map[string]string{"a": "x"}}))
	require.NoError(t, col.AppendAny(map[string]any{"j": map[string]string{"b": "x"}}))
	var got struct {
		J inner `json:"j"`
	}
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, "x", got.J.A.value)
	require.ErrorContains(t, col.Scan(1, &got), "no NULL")

	col = typedJSON(t, "JSON(j Map(String, Map(String, String)))")
	require.NoError(t, col.AppendAny(map[string]any{"j": map[string]map[string]string{"k": {"a": "x"}}}))
	var deep struct {
		J outer `json:"j"`
	}
	require.NoError(t, col.Scan(0, &deep))
	require.Equal(t, "x", deep.J.K.A.value)
}
