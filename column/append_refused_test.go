package column

import (
	"fmt"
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

// twoRows is a column of the user that adds two rows for a value.
type twoRows struct{ *String }

func (c twoRows) Append(v string) { c.AppendMulti(v, v) }

// A typed tuple is as it was, whichever of its elements refuses the value.
func TestTypedTupleRefusedElement(t *testing.T) {
	type refused struct{ F func() }
	elements := func(n int) []Column[any] {
		return []Column[any]{
			NewVariant(New[int64](), NewString()), NewDynamic(), typedJSON(t, "JSON(a Int64)"), NewVariant(NewString()), NewDynamic(),
		}[:n]
	}
	good := func() []any { return []any{int64(7), "x", map[string]any{"a": int64(1)}, "y", int64(8)} }
	for n, tc := range map[int]struct {
		col   func(c []Column[any]) ColumnCore
		value func(v []any) any
	}{
		2: {
			func(c []Column[any]) ColumnCore { return NewTuple2[types.Tuple2[any, any]](c[0], c[1]) },
			func(v []any) any { return types.Tuple2[any, any]{Col1: v[0], Col2: v[1]} },
		},
		3: {
			func(c []Column[any]) ColumnCore { return NewTuple3[types.Tuple3[any, any, any]](c[0], c[1], c[2]) },
			func(v []any) any { return types.Tuple3[any, any, any]{Col1: v[0], Col2: v[1], Col3: v[2]} },
		},
		4: {
			func(c []Column[any]) ColumnCore {
				return NewTuple4[types.Tuple4[any, any, any, any]](c[0], c[1], c[2], c[3])
			},
			func(v []any) any {
				return types.Tuple4[any, any, any, any]{Col1: v[0], Col2: v[1], Col3: v[2], Col4: v[3]}
			},
		},
		5: {
			func(c []Column[any]) ColumnCore {
				return NewTuple5[types.Tuple5[any, any, any, any, any]](c[0], c[1], c[2], c[3], c[4])
			},
			func(v []any) any {
				return types.Tuple5[any, any, any, any, any]{Col1: v[0], Col2: v[1], Col3: v[2], Col4: v[3], Col5: v[4]}
			},
		},
	} {
		for bad := range n {
			t.Run(fmt.Sprintf("Tuple%d/%d", n, bad+1), func(t *testing.T) {
				columns := elements(n)
				c := tc.col(columns)
				badRow := good()
				badRow[bad] = refused{}
				if bad == 2 {
					badRow[bad] = map[string]any{"a": "bad"}
				}
				requireRows := func(want int) {
					t.Helper()
					for _, col := range columns {
						require.Equal(t, want, col.NumRow())
					}
				}
				for rows := range 3 {
					require.ErrorContains(t, c.AppendAny(tc.value(badRow)), fmt.Sprintf("col%d", bad+1))
					requireRows(rows)
					require.NoError(t, c.AppendAny(tc.value(good())))
					requireRows(rows + 1)
				}
				require.NoError(t, c.ValidateInsert())
				require.Equal(t, c.ToJSON(0, false, nil), c.ToJSON(2, false, nil))
			})
		}
	}

	type row = types.Tuple2[string, any]
	names := NewString()
	c := NewTuple2[row](twoRows{names}, NewVariant(New[int64]()))
	require.Error(t, c.AppendAny(row{Col1: "a", Col2: refused{}}))
	require.Zero(t, names.NumRow())
}
