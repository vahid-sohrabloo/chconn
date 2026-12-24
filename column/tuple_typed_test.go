package column

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type (
	typedTuple2 = types.Tuple2[int64, string]
	typedTuple3 = types.Tuple3[int64, string, int8]
	typedTuple4 = types.Tuple4[int64, string, int8, float64]
	typedTuple5 = types.Tuple5[int64, string, int8, float64, int16]
)

func newTypedTuple2() *Tuple2[typedTuple2, int64, string] {
	return NewTuple2[typedTuple2](New[int64](), NewString())
}

func newTypedTuple3() *Tuple3[typedTuple3, int64, string, int8] {
	return NewTuple3[typedTuple3](New[int64](), NewString(), New[int8]())
}

func newTypedTuple4() *Tuple4[typedTuple4, int64, string, int8, float64] {
	return NewTuple4[typedTuple4](New[int64](), NewString(), New[int8](), New[float64]())
}

func newTypedTuple5() *Tuple5[typedTuple5, int64, string, int8, float64, int16] {
	return NewTuple5[typedTuple5](New[int64](), NewString(), New[int8](), New[float64](), New[int16]())
}

var typedRow = []any{int64(1), "a", int8(2), 1.5, int16(3)}

// A Variant takes a list for a typed tuple only with a value for each element.
func TestTypedTupleListInVariant(t *testing.T) {
	for n, newTuple := range map[int]func() ColumnCore{
		2: func() ColumnCore { return newTypedTuple2() },
		3: func() ColumnCore { return newTypedTuple3() },
		4: func() ColumnCore { return newTypedTuple4() },
		5: func() ColumnCore { return newTypedTuple5() },
	} {
		for size := range 7 {
			t.Run(fmt.Sprintf("Tuple%d/%d", n, size), func(t *testing.T) {
				list := append(append([]any{}, typedRow...), int64(4))[:size]
				col := newTuple()
				c := NewVariant(New[int64](), col)
				err := c.AppendAny(list)
				if size != n {
					require.Error(t, err)
					require.Zero(t, c.NumRow())
					require.Zero(t, col.NumRow())
					return
				}
				require.NoError(t, err)
				require.Equal(t, 1, col.NumRow())
				require.NoError(t, c.ValidateInsert())
				for i, v := range list {
					require.Equal(t, v, col.(interface{ Columns() []ColumnCore }).Columns()[i].RowAny(0))
				}
			})
		}
	}
}

// testTypedTuple checks that the struct of a typed tuple goes to the tuple and
// not to a JSON next to it, and that Scan gives it back.
func testTypedTuple[T any](t *testing.T, newColumn func() Column[T], v T) {
	t.Helper()
	t.Run(fmt.Sprintf("%T", v), func(t *testing.T) {
		col := newColumn()
		c := NewVariant(NewJSON(), col)
		require.NoError(t, c.AppendAny(v))
		require.Equal(t, 1, col.NumRow())
		require.Equal(t, v, col.Row(0))

		list := newColumn()
		c = NewVariant(NewJSON().Array(), NewArray(list))
		require.NoError(t, c.AppendAny([]T{v, v}))
		require.Equal(t, 2, list.NumRow())

		var got T
		require.NoError(t, col.Scan(0, &got))
		assert.Equal(t, v, got)
		require.Error(t, col.Scan(0, (*T)(nil)))
		require.Error(t, col.Scan(0, v))
	})
}

func TestTypedTupleStruct(t *testing.T) {
	testTypedTuple(t, func() Column[typedTuple2] { return newTypedTuple2() }, typedTuple2{Col1: 1, Col2: "a"})
	testTypedTuple(t, func() Column[typedTuple3] { return newTypedTuple3() }, typedTuple3{Col1: 1, Col2: "a", Col3: 2})
	testTypedTuple(t, func() Column[typedTuple4] { return newTypedTuple4() }, typedTuple4{Col1: 1, Col2: "a", Col3: 2, Col4: 1.5})
	testTypedTuple(t, func() Column[typedTuple5] { return newTypedTuple5() },
		typedTuple5{Col1: 1, Col2: "a", Col3: 2, Col4: 1.5, Col5: 3})
}

// A typed tuple takes its struct only if its columns take every field; another
// member of the Variant gets the others.
func TestTypedTupleRefusedStruct(t *testing.T) {
	type (
		withAny  = types.Tuple2[int64, any]
		withText = types.Tuple2[string, int64]
		nested   = types.Tuple3[withText, int8, int8]
	)
	newAny := func() ColumnCore { return NewTuple2[withAny](New[int64](), NewDynamic(NewString())) }
	newAuto := func() ColumnCore { return NewTuple2[withAny](New[int64](), NewDynamic()) }
	newVariant := func() ColumnCore { return NewTuple2[withAny](New[int64](), NewVariant(NewFixedString(2), New[int8]())) }
	newText := func() *Tuple2[withText, string, int64] { return NewTuple2[withText](NewFixedString(2), New[int64]()) }
	for name, tc := range map[string]struct {
		col   ColumnCore
		value any
		takes bool
	}{
		"Dynamic/other type":    {newAny(), withAny{Col1: 1, Col2: int64(9)}, false},
		"Dynamic/its type":      {newAny(), withAny{Col1: 1, Col2: "a"}, true},
		"Dynamic/nil":           {newAny(), withAny{Col1: 1, Col2: nil}, true},
		"Dynamic/any type":      {newAuto(), withAny{Col1: 1, Col2: int64(9)}, true},
		"Variant/too long":      {newVariant(), withAny{Col1: 1, Col2: "abc"}, false},
		"Variant/fits":          {newVariant(), withAny{Col1: 1, Col2: "ab"}, true},
		"FixedString/too long":  {newText(), withText{Col1: "abcd", Col2: 1}, false},
		"FixedString/fits":      {newText(), withText{Col1: "ab", Col2: 1}, true},
		"FixedString/short":     {newText(), withText{Col1: "", Col2: 1}, true},
		"FixedString/in a list": {newText().Array(), []withText{{Col1: "ab", Col2: 1}, {Col1: "abcd", Col2: 2}}, false},
		"FixedString/list fits": {newText().Array(), []withText{{Col1: "ab", Col2: 1}, {Col1: "cd", Col2: 2}}, true},
		"FixedString/nested": {
			NewTuple3[nested](newText(), New[int8](), New[int8]()), nested{Col1: withText{Col1: "abcd", Col2: 1}, Col2: 2, Col3: 3}, false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var json ColumnCore = NewJSON()
			if _, ok := tc.col.(*Array[withText]); ok {
				json = NewJSON().Array()
			}
			c := NewVariant(json, tc.col)
			require.NoError(t, c.AppendAny(tc.value))
			require.NoError(t, c.ValidateInsert())
			require.Equal(t, 1, c.NumRow())
			want := json
			if tc.takes {
				want = tc.col
			}
			require.Equal(t, 1, want.NumRow())
			var got any
			require.NoError(t, c.Scan(0, &got))
		})
	}
}

func TestTypedTupleRefusedMap(t *testing.T) {
	type pair = types.Tuple2[int64, map[string]string]
	newTuple := func(size int) *Tuple2[pair, int64, map[string]string] {
		return NewTuple2[pair](New[int64](), NewMap[string, string](NewFixedString(1), NewFixedString(size)))
	}
	short, long := newTuple(2), newTuple(3)
	c := NewVariant(short, long)
	rows := []pair{
		{Col1: 1, Col2: map[string]string{"a": "abc"}},
		{Col1: 2, Col2: map[string]string{"a": "ab"}},
		{Col1: 3, Col2: map[string]string{}},
	}
	for _, v := range rows {
		require.NoError(t, c.AppendAny(v))
	}
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, 2, short.NumRow())
	require.Equal(t, 1, long.NumRow())
	require.Error(t, c.AppendAny(pair{Col2: map[string]string{"ab": "a"}}))
	require.Equal(t, 3, c.NumRow())
}

// No column can hold the struct in the Dynamic.
func TestTypedTupleUnsupportedStruct(t *testing.T) {
	type pair = types.Tuple2[int64, any]
	col := NewTuple2[pair](New[int64](), NewDynamic())
	c := NewVariant(New[int64](), col)
	require.Error(t, c.AppendAny(pair{Col1: 1, Col2: struct{ A int }{1}}))
	require.Zero(t, c.NumRow())
	require.Zero(t, col.NumRow())
	require.NoError(t, c.AppendAny(pair{Col1: 1, Col2: "a"}))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, pair{Col1: 1, Col2: "a"}, c.Row(0))
}

// A Dynamic of given columns does not take a list for a Tuple in a Variant when
// it has no column for the value.
func TestTypedTupleListWithDynamic(t *testing.T) {
	type triple = types.Tuple3[any, string, int8]
	member := NewTuple3[triple](NewDynamic(NewString()), NewString(), New[int8]())
	other := NewTuple(New[int64](), NewString(), New[int8]())
	c := NewVariant(other, member)
	list := []any{int64(1), "a", int8(2)}
	require.NoError(t, c.AppendAny(list))
	require.Equal(t, 1, other.NumRow())
	require.Zero(t, member.NumRow())
	require.Equal(t, list, c.Row(0))

	require.NoError(t, c.AppendAny([]any{"b", "a", int8(2)}))
	require.Equal(t, 1, member.NumRow())
	require.Equal(t, triple{Col1: "b", Col2: "a", Col3: 2}, c.Row(1))
}

// Scan into the struct of a typed tuple goes by the names, if all are those of the fields.
func TestTypedTupleScanNames(t *testing.T) {
	type pair = types.Tuple2[int64, int64]
	for chType, want := range map[string]pair{
		"Tuple(Int64, Int64)":            {Col1: 10, Col2: 20},
		"Tuple(Col1 Int64, Col2 Int64)":  {Col1: 10, Col2: 20},
		"Tuple(Col2 Int64, Col1 Int64)":  {Col1: 20, Col2: 10},
		"Tuple(Col1 Int64, other Int64)": {Col1: 10, Col2: 20},
		"Tuple(Col2 Int64, other Int64)": {Col1: 10, Col2: 20},
		"Tuple(Col3 Int64, Col1 Int64)":  {Col1: 10, Col2: 20},
		"Tuple(one Int64, other Int64)":  {Col1: 10, Col2: 20},
	} {
		t.Run(chType, func(t *testing.T) {
			c := NewTuple2[pair](New[int64](), New[int64]())
			require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
			c.Append(pair{Col1: 10, Col2: 20})
			got := pair{Col1: 99, Col2: 99}
			require.NoError(t, c.Scan(0, &got))
			require.Equal(t, want, got)
		})
	}
}

// A field of type any gets what Scan of its column gives, or its error.
func TestTypedTupleScanAny(t *testing.T) {
	type pair = types.Tuple2[any, int64]
	for _, names := range [][2]string{{"", ""}, {"Col1 ", "Col2 "}} {
		c := NewTuple2[pair](NewVariant(New[types.Decimal64]()), New[int64]())
		require.NoError(t, c.SetColumnHeader(ColumnHeader{
			ChType: []byte("Tuple(" + names[0] + "Variant(Decimal(18, 2)), " + names[1] + "Int64)"),
		}))
		c.Append(pair{Col1: types.Decimal64(123), Col2: 42})
		var got pair
		require.NoError(t, c.Scan(0, &got))
		require.Equal(t, pair{Col1: 1.23, Col2: 42}, got)

		shared := NewSharedVariant()
		number := New[int64]()
		c = NewTuple2[pair](NewDynamic(shared), number)
		require.NoError(t, c.SetColumnHeader(ColumnHeader{
			ChType: []byte("Tuple(" + names[0] + "Dynamic, " + names[1] + "Int64)"),
		}))
		shared.Append("\xff")
		number.Append(42)
		require.NoError(t, c.ValidateInsert())
		require.ErrorContains(t, c.Scan(0, &got), "tuple: scan ")
	}
}

func TestTypedTupleScanNoRows(t *testing.T) {
	got := typedTuple2{Col1: 7}
	require.NoError(t, newTypedTuple2().Scan(0, &got))
	require.Equal(t, typedTuple2{Col1: 7}, got)
}

// An empty map has no value that could be refused, whatever its Go type can hold.
func TestVariantTupleTakesEmptyMap(t *testing.T) {
	for _, m := range []any{map[string]any{}, map[any]any{}, map[string]int64{}} {
		for _, key := range []string{"String", "FixedString(2)"} {
			col, err := ColumnByType([]byte("Variant(Tuple(FixedString(2), Map("+key+", Int64)), Int64)"), 0, false, false, "UTC")
			require.NoError(t, err)
			assert.NoError(t, col.AppendAny([]any{"ab", m}), "%T with %s keys", m, key)
		}
	}
}

// Of tuples of one struct, a Variant takes the one with the shortest FixedStrings
// that hold its strings, also in arrays.
func TestTypedTupleFixedStringSize(t *testing.T) {
	type pair = types.Tuple2[string, []map[string]string]
	newTuple := func(size int) *Tuple2[pair, string, []map[string]string] {
		return NewTuple2[pair](NewFixedString(size), NewMap[string, string](NewString(), NewFixedString(size)).Array())
	}
	row := func(s, inMap string) pair {
		return pair{Col1: s, Col2: []map[string]string{{"k": "a"}, {"k": inMap}}}
	}
	test := func(name string, wrap func(*Tuple2[pair, string, []map[string]string]) ColumnCore, value func(...pair) any) {
		t.Run(name, func(t *testing.T) {
			c10, c2, c4 := wrap(newTuple(10)), wrap(newTuple(2)), wrap(newTuple(4))
			c := NewVariant(c10, c2, c4)
			for _, rows := range [][]pair{
				{row("a", "b")},
				{row("a", "b"), row("abc", "b")},
				{row("a", "b"), row("a", "abc")},
				{row("a", "b"), row("a", "abcde")},
			} {
				require.NoError(t, c.AppendAny(value(rows...)))
			}
			require.Error(t, c.AppendAny(value(row("a", "b"), row("12345678901", "b"))))
			require.NoError(t, c.ValidateInsert())
			require.Equal(t, 1, c2.NumRow())
			require.Equal(t, 2, c4.NumRow())
			require.Equal(t, 1, c10.NumRow())
		})
	}
	test("row", func(c *Tuple2[pair, string, []map[string]string]) ColumnCore { return c },
		func(rows ...pair) any { return rows[len(rows)-1] })
	test("Array", func(c *Tuple2[pair, string, []map[string]string]) ColumnCore { return c.Array() },
		func(rows ...pair) any { return rows })
	test("Array2", func(c *Tuple2[pair, string, []map[string]string]) ColumnCore { return c.Array().Array() },
		func(rows ...pair) any { return [][]pair{rows[:1], {}, rows[1:]} })
	test("Array3", func(c *Tuple2[pair, string, []map[string]string]) ColumnCore { return c.Array().Array().Array() },
		func(rows ...pair) any { return [][][]pair{{rows[:1]}, {}, {rows[1:]}} })
}

// An empty list has no struct that could be refused, though its zero one is.
func TestTypedTupleEmptyList(t *testing.T) {
	type pair = types.Tuple2[any, string]
	newTuple := func() *Tuple2[pair, any, string] { return NewTuple2[pair](NewJSON(), NewString()) }
	c := NewVariant(New[int64](), newTuple().Array())
	require.NoError(t, c.AppendAny([]pair{}))
	require.NoError(t, c.AppendAny([]pair{{Col1: map[string]any{"a": int64(1)}}}))
	require.Equal(t, 2, c.NumRow())
	c = NewVariant(New[int64](), newTuple().Array().Array().Array())
	require.NoError(t, c.AppendAny([][][]pair{}))
	require.NoError(t, c.AppendAny([][][]pair{{}, {{}}}))
	require.Equal(t, 2, c.NumRow())
}

// Scan into an any takes a Map too, so it does not fail the Scan of a struct.
func TestTypedTupleScanMapInVariant(t *testing.T) {
	type pair = types.Tuple2[any, int64]
	m, err := ColumnByType([]byte("Map(String, Int64)"), 0, false, false, "UTC")
	require.NoError(t, err)
	c := NewTuple2[pair](NewVariant(m), New[int64]())
	require.NoError(t, c.AppendAny(pair{Col1: map[string]int64{"a": 1}, Col2: 2}))
	var got pair
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, c.Row(0), got)
	require.NotNil(t, got.Col1)
}

// A Dynamic without given columns takes only what the column for the Go type takes.
func TestTypedTupleDynamicValues(t *testing.T) {
	type pair = types.Tuple2[int64, any]
	type text string
	n := int64(1)
	for _, tt := range []struct {
		value any
		takes bool
	}{
		{&n, false},
		{text("a"), false},
		{[]text{"a"}, false},
		{int64(1), true},
		{"a", true},
		{[]string{"a"}, true},
		{[]*int64{&n, nil}, true},
		{[]**int64{nil}, true},
		{[]text{}, true},
		{[]string(nil), true},
		{nil, true},
	} {
		for _, filled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%T/%v", tt.value, filled), func(t *testing.T) {
				dynamic := NewDynamic()
				col := NewTuple2[pair](New[int64](), dynamic)
				c := NewVariant(NewJSON(), col)
				rows := 0
				if filled {
					require.NoError(t, c.AppendAny(pair{Col2: int64(5)}))
					require.NoError(t, c.AppendAny(pair{Col2: "b"}))
					rows = 2
				}
				require.Equal(t, NewDynamic().AppendAny(tt.value) == nil, tt.takes)
				_ = c.AppendAny(pair{Col1: 1, Col2: tt.value}) // JSON refuses some too
				if tt.takes {
					rows++
				}
				require.Equal(t, rows, col.NumRow())
				require.Equal(t, rows, dynamic.NumRow())
				require.NoError(t, col.ValidateInsert())
			})
		}
	}
}

// A Tuple1 has the values of its column and not a list of one.
func TestTypedTupleScanTuple1(t *testing.T) {
	type row = types.Tuple3[any, time.Time, []any]
	c := NewTuple3[row](NewTuple1(NewDynamic()), NewTuple1(NewDate[types.DateTime]()), NewTuple1(NewDynamic().Array()))
	when := time.Unix(1700000000, 0).UTC()
	c.Append(row{Col1: int64(5), Col2: when, Col3: []any{"a"}})
	var got row
	require.NoError(t, c.Scan(0, &got))
	got.Col2 = got.Col2.UTC()
	require.Equal(t, row{Col1: int64(5), Col2: when, Col3: []any{"a"}}, got)
}

// A member whose FixedString is too short is not the one of the Go type.
func TestVariantArrayOfMapFixedString(t *testing.T) {
	newList := func(size int) ColumnCore {
		return NewMap[string, string](NewString(), NewFixedString(size)).Array()
	}
	c10, c2 := newList(10), newList(2)
	c := NewVariant(c10, c2)
	require.NoError(t, c.AppendAny([]map[string]string{{"k": "abc"}}))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, 1, c10.NumRow())
	require.NoError(t, c.AppendAny([]map[string]string{{"k": "ab"}, {"k": "a"}}))
	require.Equal(t, 1, c2.NumRow())

	type pair = types.Tuple2[int64, []map[string]string]
	tuple := NewTuple2[pair](New[int64](), NewMap[string, string](NewFixedString(1), NewFixedString(2)).Array())
	c = NewVariant(New[int64](), tuple)
	require.Error(t, c.AppendAny(pair{Col2: []map[string]string{{"a": "abcd"}}}))
	require.Error(t, c.AppendAny(pair{Col2: []map[string]string{{"a": "a"}, {"ab": "a"}}}))
	require.Zero(t, tuple.NumRow())
	require.NoError(t, c.AppendAny(pair{Col2: []map[string]string{{"a": "ab"}}}))
	require.NoError(t, c.ValidateInsert())
}

// After a Reset a JSON takes text again, also when it had objects.
func TestTypedTupleJSONAfterReset(t *testing.T) {
	type pair = types.Tuple2[int64, any]
	col := NewTuple2[pair](New[int64](), NewJSON())
	c := NewVariant(New[int64](), col)
	require.NoError(t, c.AppendAny(pair{Col2: map[string]any{"a": int64(1)}}))
	require.Error(t, c.AppendAny(pair{Col2: `{"a":1}`}))
	c.Reset()
	require.NoError(t, c.AppendAny(pair{Col2: `{"a":1}`}))
	require.Equal(t, 1, col.NumRow())
	require.NoError(t, c.ValidateInsert())
}

// The keys that Row gives for a Map of lists are lists again.
func TestVariantMapListKeys(t *testing.T) {
	m, err := ColumnByType([]byte("Map(Array(FixedString(2)), FixedString(2))"), 0, false, false, "UTC")
	require.NoError(t, err)
	c := NewVariant(m)
	require.NoError(t, c.AppendAny(map[any]any{[1]string{"ab"}: "cd"}))
	require.Error(t, c.AppendAny(map[any]any{[1]string{"abc"}: "cd"}))
	require.Equal(t, 1, m.NumRow())
}

// The error of a value in a Map is not lost, and an empty Map is as from RowAny.
func TestMapScanAnyError(t *testing.T) {
	shared := NewSharedVariant()
	keys := NewString()
	m := NewMapBase(keys, NewDynamic(shared))
	require.NoError(t, m.SetColumnHeader(ColumnHeader{ChType: []byte("Map(String, Dynamic)")}))
	keys.AppendMulti("a", "b")
	shared.AppendMulti("\x15\x01x", "\xff")
	m.AppendLen(1)
	m.AppendLen(1)
	m.AppendLen(0)
	require.NoError(t, m.ValidateInsert())
	got := any("old")
	require.ErrorContains(t, m.Scan(1, &got), "scan value: ")
	require.Equal(t, "old", got)
	for _, row := range []int{0, 2} {
		require.NoError(t, m.Scan(row, &got))
		require.Equal(t, m.RowAny(row), got)
	}
}

// Scan keeps nothing of the row before.
func TestTypedTupleScanReused(t *testing.T) {
	type inner = types.Tuple2[int64, int64]
	type row = types.Tuple2[inner, any]
	c := NewTuple2[row](NewTuple2[inner](New[int64](), New[int64]()), NewVariant(NewString()))
	require.NoError(t, c.SetColumnHeader(ColumnHeader{
		ChType: []byte("Tuple(Tuple(Col1 Int64, other Int64), Variant(String))"),
	}))
	c.Append(row{Col1: inner{Col1: 1, Col2: 2}, Col2: "a"})
	c.Append(row{Col1: inner{Col1: 3, Col2: 4}})
	got := row{Col1: inner{Col2: 9}}
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, row{Col1: inner{Col1: 1, Col2: 2}, Col2: "a"}, got)
	require.NoError(t, c.Scan(1, &got))
	require.Equal(t, row{Col1: inner{Col1: 3, Col2: 4}}, got)
}

// A Tuple1 is looked through for the size of a FixedString.
func TestTypedTupleSizeInTuple1(t *testing.T) {
	type inner = types.Tuple2[string, map[string]string]
	type pair = types.Tuple2[inner, int64]
	newInner := func(size int) *Tuple2[inner, string, map[string]string] {
		return NewTuple2[inner](NewFixedString(size), NewTuple1(NewMap[string, string](NewString(), NewFixedString(size))))
	}
	long := NewTuple2[pair](NewTuple1(newInner(10)), New[int64]())
	short := NewTuple2[pair](newInner(2), New[int64]())
	c := NewVariant(long, short)
	require.NoError(t, c.AppendAny(pair{Col1: inner{Col1: "ab", Col2: map[string]string{"k": "ab"}}}))
	require.Equal(t, 1, short.NumRow())
	require.NoError(t, c.AppendAny(pair{Col1: inner{Col1: "ab", Col2: map[string]string{"k": "abcd"}}}))
	require.Equal(t, 1, long.NumRow())
	require.NoError(t, c.ValidateInsert())
}
