package column

import (
	"database/sql"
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
				got = row{}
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

// A map or pointer field filled from one row is not that of the next.
func TestJSONScanRowsShareNoField(t *testing.T) {
	type object map[string]any
	type nested struct {
		A int64 `json:"a"`
		B int64 `json:"b"`
	}
	type row struct {
		M map[string]any     `json:"m"`
		N map[string]float64 `json:"n"`
		O object             `json:"o"`
		P *nested            `json:"p"`
		Q *map[string]any    `json:"q"`
		R map[string]any     `json:"r"`
	}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(r JSON, r.a Int64)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		for i, key := range []string{"a", "b"} {
			v := map[string]any{key: int64(i)}
			require.NoError(t, src.AppendAny(map[string]any{
				"m": v, "n": map[string]any{key: float64(i)}, "o": v, "p": v, "q": v, "r": map[string]any{"a": int64(i), key + "2": int64(i)},
			}), chType)
		}
		roundTripDynamicJSON(t, src, dst)
		var got row // reused
		var rows []row
		for i := range 2 {
			require.NoError(t, dst.Scan(i, &got), chType)
			rows = append(rows, got)
		}
		q0, q1 := map[string]any{"a": int64(0)}, map[string]any{"b": int64(1)}
		require.Equal(t, []row{
			{q0, map[string]float64{"a": 0}, object(q0), &nested{A: 0}, &q0, map[string]any{"a": int64(0), "a2": int64(0)}},
			{q1, map[string]float64{"b": 1}, object(q1), &nested{B: 1}, &q1, map[string]any{"a": int64(1), "b2": int64(1)}},
		}, rows, chType)

		var top map[string]any
		var named object
		for i := range 2 {
			require.NoError(t, dst.Scan(i, &top), chType)
			require.NoError(t, dst.Scan(i, &named), chType)
			require.Equal(t, object(top), named, chType)
		}
	}
}

// The paths below a map or pointer add to what the object above has for it.
func TestJSONScanAddsToObjectAbove(t *testing.T) {
	type object = map[string]any
	type nested struct {
		X int64 `json:"x"`
		Y int64 `json:"y"`
	}
	col := typedJSON(t, "JSON(j JSON, j.m.x Int64, j.p.x Int64)")
	require.NoError(t, col.AppendAny(object{"j": object{"m": object{"x": int64(2)}, "p": object{"x": int64(3)}}}))
	col.typedColumns[0].Remove(0)
	require.NoError(t, col.typedColumns[0].AppendAny(object{"m": object{"y": int64(1)}, "p": object{"y": int64(1)}}))
	old := &nested{X: 9, Y: 9}
	var got struct {
		J struct {
			M object  `json:"m"`
			P *nested `json:"p"`
		} `json:"j"`
	}
	got.J.P = old
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, object{"x": int64(2), "y": int64(1)}, got.J.M)
	require.Equal(t, &nested{X: 3, Y: 1}, got.J.P)
	require.Equal(t, &nested{X: 9, Y: 9}, old)

	type above struct {
		X int64          `json:"x"`
		N sql.NullString `json:"n"`
		M object         `json:"m"`
		P *nested        `json:"p"`
	}
	col = typedJSON(t, "JSON(j JSON, j.p.x Int64)")
	require.NoError(t, col.AppendAny(object{"j": object{"p": object{"x": int64(3)}}}))
	col.typedColumns[0].Remove(0)
	require.NoError(t, col.typedColumns[0].AppendAny(object{
		"x": int64(5), "n": "n", "m": object{"k": "v"}, "p": object{"y": int64(1)},
	}))
	var pointer struct {
		J *above `json:"j"`
	}
	require.NoError(t, col.Scan(0, &pointer))
	require.Equal(t, &above{
		5, sql.NullString{String: "n", Valid: true}, object{"k": "v"}, &nested{X: 3, Y: 1},
	}, pointer.J)
}

// A field whose path has no value in the row does not keep that of another row.
func TestJSONScanNoStaleField(t *testing.T) {
	type object = map[string]any
	type inner struct {
		B int64   `json:"b"`
		C *string `json:"c"`
	}
	type outer struct {
		I inner  `json:"i"`
		P *inner `json:"p"`
		S string `json:"s"`
	}
	type row struct {
		N       int64          `json:"n"`
		D       *int64         `json:"d"`
		V       string         `json:"v"`
		L       []int64        `json:"l"`
		M       object         `json:"m"`
		A       any            `json:"a"`
		O       outer          `json:"o"`
		P       *outer         `json:"p"`
		Null    sql.NullString `json:"null"`
		X       int64          `json:"x"`
		Skipped int64          `json:"skipped"` // no row has it
		private int64
	}
	inners := object{"b": int64(2), "c": "c"}
	outers := object{"i": inners, "p": inners, "s": "s"}
	full := object{
		"n": int64(1), "d": int64(4), "v": "v", "l": []int64{1}, "m": object{"k": "v"}, "a": int64(1),
		"o": outers, "p": outers, "null": "x", "x": int64(1),
	}
	for _, chType := range []string{
		"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=3)",
		"JSON(d Dynamic, v Variant(Int64, String), n Nullable(Int64), a Dynamic)",
		"JSON(d Dynamic(max_types=0), n Dynamic, p Dynamic, o Dynamic, l Dynamic)",
		"JSON(o.i.b Nullable(Int64), o.p.b Nullable(Int64), p.i.b Nullable(Int64), p.s Nullable(String))",
	} {
		for _, null := range []bool{false, true} {
			src, dst := typedJSON(t, chType), typedJSON(t, chType)
			require.NoError(t, src.AppendAny(full), chType)
			last := object{"x": int64(2)}
			if null {
				for key := range full {
					last[key] = nil
				}
				last["x"] = int64(2)
			}
			require.NoError(t, src.AppendAny(last), chType)
			roundTripDynamicJSON(t, src, dst)
			for _, col := range []*JSON{src, dst} {
				got := row{private: 5, Skipped: 5}
				require.NoError(t, col.Scan(0, &got), chType)
				require.Equal(t, int64(2), got.O.P.B, chType)
				first := got.P
				require.NoError(t, col.Scan(1, &got), chType)
				require.Equal(t, row{X: 2, private: 5}, got, "%s null %v", chType, null)
				require.Equal(t, "s", first.S, chType) // the caller may have kept it
			}
		}
	}

	// The fields of an object at a typed path, and of one in shared data.
	for _, chType := range []string{"JSON(o JSON)", "JSON(o Dynamic(max_types=0))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(object{"o": object{"s": "s"}}), chType)
		roundTripDynamicJSON(t, src, dst)
		got := row{O: outer{I: inner{B: 3}, P: &inner{}, S: "old"}}
		require.NoError(t, dst.Scan(0, &got), chType)
		require.Equal(t, row{O: outer{S: "s"}}, got, chType)
	}
}

// A Map at a typed path fills the fields of its keys, and no others.
func TestJSONScanMapNoStaleField(t *testing.T) {
	const chType = "JSON(j Map(String, Int64))"
	src, dst := typedJSON(t, chType), typedJSON(t, chType)
	require.NoError(t, src.AppendAny(map[string]any{"j": map[string]int64{"a": 1}}))
	roundTripDynamicJSON(t, src, dst)
	type nested struct {
		A  int64 `json:"a"`
		AB int64 `json:"a.b"`
		C  int64 `json:"c"`
	}
	got := struct {
		J nested `json:"j"`
	}{nested{A: 5, AB: 5, C: 5}}
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, nested{A: 1}, got.J)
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
