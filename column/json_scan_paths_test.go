package column

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Scan fills a field that holds an object from the paths of the object, whether
// they are dynamic, typed or in the shared data.
func TestJSONScanObjectOfPaths(t *testing.T) {
	type object = map[string]any
	type nested struct {
		A int64 `json:"a"`
		K *struct {
			B string `json:"b"`
		} `json:"k"`
	}
	type named map[string]any
	type row struct {
		J *nested           `json:"j"`
		M object            `json:"m"`
		N named             `json:"n"`
		P *object           `json:"p"`
		S map[string]string `json:"s"`
		I any               `json:"i"`
		X int64             `json:"x"`
	}
	value := object{
		"j": object{"a": int64(7), "k": object{"b": "x"}},
		"m": object{"a": int64(1), "o": object{"b": "y"}},
		"n": object{"a": "z"},
		"p": object{"a": "p"},
		"s": object{"a": "s"},
		"i": object{"a": "i"},
		"x": int64(3), "jj": object{"a": int64(9)},
	}
	want := row{
		J: &nested{A: 7}, M: value["m"].(object), N: named{"a": "z"}, P: &object{"a": "p"},
		S: map[string]string{"a": "s"}, I: object{"a": "i"}, X: 3,
	}
	want.J.K = &struct {
		B string `json:"b"`
	}{"x"}
	for _, chType := range []string{
		"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=3)", "JSON(j.a Int64, m.o.b String)", "JSON(j JSON, m JSON)",
		"JSON(i JSON, i.a String)",
	} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(value), chType)
		if !strings.Contains(chType, ".") && !strings.Contains(chType, "j ") { // those need a value in every row
			require.NoError(t, src.AppendAny(object{"x": int64(4)}), chType)
		}
		roundTripDynamicJSON(t, src, dst)
		for _, col := range []*JSON{src, dst} {
			var got row
			require.NoError(t, col.Scan(0, &got), chType)
			require.Equal(t, want, got, chType)
			if col.NumRow() > 1 {
				got = row{} // a row without the objects leaves the fields as they are
				require.NoError(t, col.Scan(1, &got), chType)
				require.Equal(t, row{X: 4}, got, chType)
			}
		}
	}

	col := typedJSON(t, "JSON")
	require.NoError(t, col.AppendAny(object{"i": object{"a": int64(1)}}))
	require.NoError(t, col.AppendAny(object{"i": object{"b": int64(2)}}))
	var reused row
	require.NoError(t, col.Scan(0, &reused))
	require.NoError(t, col.Scan(1, &reused))
	require.Equal(t, object{"b": int64(2)}, reused.I)

	col.Reset()
	require.NoError(t, col.AppendAny(object{"s": object{"a": int64(1)}}))
	var got row
	require.ErrorContains(t, col.Scan(0, &got), `"s.a"`)

	// A type that has itself ends with the paths.
	type list struct {
		V    int64 `json:"v"`
		Next *list `json:"next"`
	}
	require.NoError(t, col.AppendAny(object{"v": int64(1), "next": object{"v": int64(2), "next": object{"v": int64(3)}}}))
	var l list
	require.NoError(t, col.Scan(1, &l))
	require.Equal(t, list{1, &list{2, &list{V: 3}}}, l)
}

// A dotted path next to a whole object is not in the map of that object.
func TestJSONScanWholeObjectIntoMap(t *testing.T) {
	type object = map[string]any
	for _, chType := range []string{"JSON(j JSON)", "JSON(j JSON, max_dynamic_paths=0)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(object{"j": object{"a": int64(7)}, "j.a": int64(8), "j.b": int64(9)}), chType)
		roundTripDynamicJSON(t, src, dst)
		var m struct {
			J object `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &m), chType)
		require.Equal(t, object{"a": int64(7)}, m.J, chType)
		var v struct {
			J any `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &v), chType)
		require.Equal(t, any(object{"a": int64(7)}), v.J, chType)
	}
}

// An object whose own typed path takes a NULL and not the object is in the paths
// below it.
func TestJSONScanObjectBelowNull(t *testing.T) {
	type object = map[string]any
	type nested struct {
		A int64 `json:"a"`
	}
	for _, chType := range []string{"JSON(j Nullable(Int64))", "JSON(j Dynamic)", "JSON(j Variant(Int64, String))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(object{"j": object{"a": int64(7)}}), chType)
		roundTripDynamicJSON(t, src, dst)
		var p struct {
			J *nested `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &p), chType)
		require.Equal(t, &nested{7}, p.J, chType)
		var m struct {
			J object `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &m), chType)
		require.Equal(t, object{"a": int64(7)}, m.J, chType)
		var i struct {
			J any `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &i), chType)
		require.Equal(t, any(object{"a": int64(7)}), i.J, chType)
		var v struct {
			J JSONValue `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &v), chType)
		require.Equal(t, object{"a": int64(7)}, v.J.NestedMap(), chType)
	}
}
