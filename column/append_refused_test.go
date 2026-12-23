package column

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A value that a column inside refuses is an error of AppendAny, and the column
// is as it was.
func TestAppendAnyRefusedInside(t *testing.T) {
	type object = map[string]any
	type refused struct{ F func() }
	good, bad := object{"a": int64(7)}, object{"a": "bad"}
	json := func() *JSON { return typedJSON(t, "JSON(a Int64)") }
	variant := func() *Variant { return NewVariant(New[int64](), NewString()) }
	type pair = types.Tuple2[int64, any]

	mapOf := func() *Map[string, any] { return NewMap(NewString(), NewDynamic()) }

	for name, tc := range map[string]struct {
		col       ColumnCore
		good, bad any
	}{
		"Array(JSON)":            {json().Array(), []any{good}, []any{good, bad}},
		"Array2(JSON)":           {json().Elem(2, false), [][]any{{good}, {}}, [][]any{{good}, {good, bad}}},
		"Array3(JSON)":           {json().Elem(3, false), [][][]any{{{good}, {}}}, [][][]any{{{good}}, {{good}, {good, bad}}}},
		"Array(Dynamic)":         {NewDynamic().Array(), []any{int64(1), "x"}, []any{int64(1), refused{}}},
		"Array(Variant)":         {variant().Array(), []any{int64(1), "x"}, []any{int64(1), refused{}}},
		"Array(Map(Dynamic))":    {mapOf().Array(), []object{{"a": int64(1)}}, []object{{"a": int64(1)}, {"b": refused{}}}},
		"Map(JSON)":              {NewMap(NewString(), json()), object{"a": good}, object{"a": good, "b": bad}},
		"Map(Array(Variant))":    {NewMap(NewString(), variant().Array()), map[string][]any{"a": {"x"}}, map[string][]any{"a": {"x", refused{}}}},
		"Variant(Array(JSON))":   {NewVariant(json().Array(), New[int64]()), []any{good}, []any{good, bad}},
		"Tuple2":                 {NewTuple2[pair](New[int64](), NewDynamic()), pair{Col1: 1, Col2: "x"}, pair{Col1: 1, Col2: refused{}}},
		"Tuple2 of a slice":      {NewTuple2[pair](New[int64](), NewDynamic()), []any{int64(1), "x"}, []any{int64(1), refused{}}},
		"Array(Tuple2)":          {NewTuple2[pair](New[int64](), NewDynamic()).Array(), []pair{{Col1: 1}}, []pair{{Col1: 1}, {Col2: refused{}}}},
		"Tuple1":                 {NewTuple1(NewDynamic().Array()), []any{"x"}, []any{"x", refused{}}},
		"Tuple":                  {NewTuple(New[int64](), json()), []any{int64(1), good}, []any{int64(1), bad}},
		"JSON of an Array(JSON)": {typedJSON(t, "JSON(j Array(JSON(a Int64)))"), object{"j": []any{good}}, object{"j": []any{good, bad}}},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, tc.col.AppendAny(tc.bad))
			require.Zero(t, tc.col.NumRow())
			require.NoError(t, tc.col.AppendAny(tc.good))
			want := string(tc.col.ToJSON(0, false, nil))
			require.Error(t, tc.col.AppendAny(tc.bad))
			require.Equal(t, 1, tc.col.NumRow())
			require.NoError(t, tc.col.AppendAny(tc.good))
			require.Equal(t, 2, tc.col.NumRow())
			require.NoError(t, tc.col.ValidateInsert())
			require.Equal(t, want, string(tc.col.ToJSON(0, false, nil)))
			require.Equal(t, want, string(tc.col.ToJSON(1, false, nil)))
		})
	}
}
