package column

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// putBelowNull puts 99 below the only row of c, a NULL.
func putBelowNull(t *testing.T, c *BaseNullable[int64]) {
	t.Helper()
	require.Equal(t, 1, c.NumRow())
	require.True(t, c.RowIsNil(0))
	c.dataColumn.values[0] = 99
}

// The server can have any value below a NULL. Scan into a field that has no NULL gives
// the zero value, as Scan of the Nullable does.
func TestTupleScanValueBelowNull(t *testing.T) {
	type pair = types.Tuple2[int64, int64]
	newNull := func() *BaseNullable[int64] { return New[int64]().Nullable() }
	row := []any{nil, int64(7)}

	for _, chType := range []string{
		"Tuple(Nullable(Int64), Int64)", "Tuple(Col1 Nullable(Int64), Col2 Int64)", "Tuple(a Nullable(Int64), b Int64)",
	} {
		null := newNull()
		c := withType(t, NewTuple2[pair](null, New[int64]()), chType, row)
		putBelowNull(t, null)
		got := pair{Col1: 5, Col2: 5}
		require.NoError(t, c.Scan(0, &got))
		assert.Equal(t, pair{Col2: 7}, got, chType)
	}

	null := newNull()
	one := withType(t, NewTuple2[pair](NewTuple1(null), New[int64]()), "Tuple(Tuple(Nullable(Int64)), Int64)", row)
	putBelowNull(t, null)
	requireScan(t, one, pair{Col2: 7})

	type outer = types.Tuple2[pair, int64]
	null = newNull()
	two := withType(t, NewTuple2[outer](NewTuple2[pair](null, New[int64]()), New[int64]()),
		"Tuple(Tuple(Nullable(Int64), Int64), Int64)", []any{row, int64(1)})
	putBelowNull(t, null)
	requireScan(t, two, outer{Col1: pair{Col2: 7}, Col2: 1})

	type fields struct {
		Skip string `db:"-"`
		A    int64
		P    *int64
		In   pair
		List []int64
		M    map[string]int64
	}
	nulls := []*BaseNullable[int64]{newNull(), newNull(), newNull(), newNull(), newNull()}
	of := NewTupleOf[fields](nulls[0], nulls[1], NewTuple2[pair](nulls[2], New[int64]()), nulls[3].Array(),
		NewMap[string, int64](NewString(), nulls[4]))
	withType(t, of, "Tuple(Nullable(Int64), Nullable(Int64), Tuple(Nullable(Int64), Int64), "+
		"Array(Nullable(Int64)), Map(String, Nullable(Int64)))",
		[]any{nil, nil, row, []*int64{nil}, map[string]*int64{"k": nil}})
	for _, null := range nulls {
		putBelowNull(t, null)
	}
	want := fields{In: pair{Col2: 7}, List: []int64{0}, M: map[string]int64{"k": 0}}
	requireScan(t, of, want)
	requireScan[any](t, of, want)
}

// The same for the elements of an Array and the values of a Map, also in a tuple.
func TestListScanValueBelowNull(t *testing.T) {
	type pair = types.Tuple2[int64, int64]
	const chPair = "Tuple(Nullable(Int64), Int64)"
	want := pair{Col2: 7}
	row := []any{nil, int64(7)}
	for _, tt := range []struct {
		name string
		col  func(null *BaseNullable[int64]) ColumnCore
		typ  string
		row  any
		scan func(t *testing.T, c ColumnCore)
	}{
		{
			"Array of a Nullable", func(n *BaseNullable[int64]) ColumnCore { return NewArray[int64](n) },
			"Array(Nullable(Int64))", []*int64{nil},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, []int64{0}); requireScan[any](t, c, []int64{0}) },
		},
		{
			"Nested", func(n *BaseNullable[int64]) ColumnCore { return NewNested2[pair](n, New[int64]()) },
			"Array(" + chPair + ")", []any{row},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, []pair{want}) },
		},
		{
			"Array2", func(n *BaseNullable[int64]) ColumnCore { return NewNested2[pair](n, New[int64]()).Array() },
			"Array(Array(" + chPair + "))", []any{[]any{row}},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, [][]pair{{want}}) },
		},
		{
			"Array3", func(n *BaseNullable[int64]) ColumnCore { return NewNested2[pair](n, New[int64]()).Array().Array() },
			"Array(Array(Array(" + chPair + ")))", []any{[]any{[]any{row}}},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, [][][]pair{{{want}}}) },
		},
		{
			"Map", func(n *BaseNullable[int64]) ColumnCore {
				return NewMap[string, pair](NewString(), NewTuple2[pair](n, New[int64]()))
			},
			"Map(String, " + chPair + ")", map[string]any{"k": row},
			func(t *testing.T, c ColumnCore) {
				type named map[string]pair
				requireScan(t, c, map[string]pair{"k": want})
				requireScan(t, c, named{"k": want})
			},
		},
		{
			"MapNullable", func(n *BaseNullable[int64]) ColumnCore { return NewMapNullable[string, int64](NewString(), n) },
			"Map(String, Nullable(Int64))", map[string]*int64{"k": nil},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, map[string]int64{"k": 0}) },
		},
		{
			"Tuple into a slice", func(n *BaseNullable[int64]) ColumnCore { return NewTuple(NewTuple2[pair](n, New[int64]())) },
			"Tuple(" + chPair + ")", []any{row},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, []pair{want}) },
		},
		{
			"Tuple1 in a Tuple into a slice", func(n *BaseNullable[int64]) ColumnCore { return NewTuple(NewTuple1(n)) },
			"Tuple(Tuple(Nullable(Int64)))", []any{nil},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, []int64{0}); requireScan(t, c, []any{int64(0)}) },
		},
		{
			"Tuple1 of an Array in a Tuple into a slice", func(n *BaseNullable[int64]) ColumnCore {
				return NewTuple(NewTuple1(n.Array()))
			},
			"Tuple(Tuple(Array(Nullable(Int64))))", []any{[]*int64{nil}},
			func(t *testing.T, c ColumnCore) { requireScan(t, c, [][]int64{{0}}) },
		},
		{
			"Tuple1 in a Map", func(n *BaseNullable[int64]) ColumnCore { return NewMap[string, int64](NewString(), NewTuple1(n)) },
			"Map(String, Tuple(Nullable(Int64)))", map[string]any{"k": nil},
			func(t *testing.T, c ColumnCore) {
				type named map[string]int64
				requireScan(t, c, named{"k": 0})
			},
		},
		{
			"Nested in Tuple2", func(n *BaseNullable[int64]) ColumnCore {
				return NewTuple2[types.Tuple2[[]pair, int64]](NewNested2[pair](n, New[int64]()), New[int64]())
			},
			"Tuple(Array(" + chPair + "), Int64)", []any{[]any{row}, int64(1)},
			func(t *testing.T, c ColumnCore) {
				requireScan(t, c, types.Tuple2[[]pair, int64]{Col1: []pair{want}, Col2: 1})
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			null := New[int64]().Nullable()
			c := withType(t, tt.col(null), tt.typ, tt.row)
			putBelowNull(t, null)
			tt.scan(t, c)
		})
	}
}

// The same for a NULL inside the key of a Map.
func TestMapScanKeyBelowNull(t *testing.T) {
	type (
		pair  = types.Tuple2[int64, int64]
		named map[pair]string
		outer = types.Tuple2[map[pair]string, int64]
	)
	null := New[int64]().Nullable()
	m := NewMap[pair, string](NewTuple2[pair](null, New[int64]()), NewString())
	c := withType(t, NewTuple2[outer](m, New[int64]()), "Tuple(Map(Tuple(Nullable(Int64), Int64), String), Int64)")
	require.NoError(t, m.KeyColumn().AppendAny([]any{nil, int64(7)}))
	m.ValueColumn().Append("v")
	m.AppendLen(1)
	require.NoError(t, c.Columns()[1].AppendAny(int64(1)))
	putBelowNull(t, null)

	want := map[pair]string{{Col2: 7}: "v"}
	requireScan(t, m, want)
	requireScan[any](t, m, want)
	requireScan(t, m, named(want))
	requireScan(t, c, outer{Col1: want, Col2: 1})
}

// The values of the Map stay pointers.
func TestMapNullableScanKeyBelowNull(t *testing.T) {
	type (
		pair   = types.Tuple2[int64, int64]
		fields struct{ M map[pair]*int64 }
	)
	null, values := New[int64]().Nullable(), New[int64]().Nullable()
	m := NewMapNullable[pair, int64](NewTuple2[pair](null, New[int64]()), values)
	c := withType(t, NewTupleOf[fields](m), "Tuple(Map(Tuple(Nullable(Int64), Int64), Nullable(Int64)))")
	require.NoError(t, m.KeyColumn().AppendAny([]any{nil, int64(7)}))
	putBelowNull(t, null)
	require.NoError(t, m.KeyColumn().AppendAny([]any{int64(1), int64(2)}))
	values.Append(3)
	values.AppendNil()
	m.AppendLen(2)

	three := int64(3)
	want := fields{M: map[pair]*int64{{Col2: 7}: &three, {Col1: 1, Col2: 2}: nil}}
	requireScan(t, c, want)
	requireScan[any](t, c, want)
}

// The same for a LowCardinality(Nullable), where a NULL is the first value of the
// dictionary.
func TestScanLowCardinalityNullInside(t *testing.T) {
	type pair = types.Tuple2[int64, int64]
	value := int64(7)
	newNull := func() *LowCardinalityNullable[int64] { return NewLCNullable(New[int64]()) }
	putBelow := func(c *LowCardinalityNullable[int64]) {
		require.True(t, c.RowIsNil(0))
		c.readDict[0] = 99
		c.dictColumn.(*Base[int64]).values[0] = 99
	}

	null := newNull()
	tuple := withType(t, NewTuple2[pair](null, New[int64]()), "Tuple(LowCardinality(Nullable(Int64)), Int64)", []any{nil, value})
	putBelow(null)
	requireScan(t, tuple, pair{Col2: 7})
	requireScan(t, tuple, []int64{0, 7})
	requireScan(t, tuple, types.Tuple2[*int64, int64]{Col2: 7})

	null = newNull()
	list := withType(t, NewArray[int64](null), "Array(LowCardinality(Nullable(Int64)))", []*int64{nil, &value})
	putBelow(null)
	requireScan(t, list, []int64{0, 7})
	requireScan[any](t, list, []int64{0, 7})
	requireScan(t, list, []*int64{nil, &value})

	null = newNull()
	nested := withType(t, NewNested2[pair](null, New[int64]()),
		"Array(Tuple(LowCardinality(Nullable(Int64)), Int64))", []any{[]any{nil, value}})
	putBelow(null)
	requireScan(t, nested, []pair{{Col2: 7}})
}

// The entries of a row do not share the memory of their values.
func TestMapScanEntriesOwnTheirValues(t *testing.T) {
	seven, eight := int64(7), int64(8)
	nulls := New[int64]().Nullable()
	lists := withType(t, NewMap[string, []int64](NewString(), NewArray[int64](nulls)), "Map(String, Array(Nullable(Int64)))",
		map[string]any{"a": []*int64{nil, &seven}, "b": []*int64{&eight, nil}}, map[string]any{"a": []*int64{&eight}})
	for i := range nulls.NumRow() {
		if nulls.RowIsNil(i) {
			nulls.dataColumn.values[i] = 99
		}
	}
	want := map[string][]int64{"a": {0, 7}, "b": {8, 0}}
	var got, next map[string][]int64
	require.NoError(t, lists.Scan(0, &got))
	require.Equal(t, want, got)
	got["a"][0], got["a"][1] = 1, 2
	require.Equal(t, []int64{8, 0}, got["b"])
	require.NoError(t, lists.Scan(1, &next))
	require.Equal(t, map[string][]int64{"a": {8}}, next)
	require.Equal(t, map[string][]int64{"a": {1, 2}, "b": {8, 0}}, got)
	requireScan(t, lists, want)

	type pair = types.Tuple2[int64, []int64]
	nulls = New[int64]().Nullable()
	tuples := withType(t, NewMap[string, pair](NewString(), NewTuple2[pair](nulls, New[int64]().Array())),
		"Map(String, Tuple(Nullable(Int64), Array(Int64)))",
		map[string]any{"a": []any{nil, []int64{1, 2}}, "b": []any{int64(7), []int64{3}}})
	for i := range nulls.NumRow() {
		if nulls.RowIsNil(i) {
			nulls.dataColumn.values[i] = 99
		}
	}
	wantPairs := map[string]pair{"a": {Col2: []int64{1, 2}}, "b": {Col1: 7, Col2: []int64{3}}}
	var gotPairs map[string]pair
	require.NoError(t, tuples.Scan(0, &gotPairs))
	require.Equal(t, wantPairs, gotPairs)
	gotPairs["a"].Col2[0] = 5
	require.Equal(t, []int64{3}, gotPairs["b"].Col2)
	requireScan(t, tuples, wantPairs)
}

// A key that Go cannot hash is an error of Scan, however deep the interface with it is.
func TestMapScanKeyNotHashable(t *testing.T) {
	type (
		in    struct{ V any }
		inner struct {
			Name string
			In   [1]in
		}
		hidden struct{ in }
		plain  struct {
			A int64
			P *any
		}
	)
	for typ, want := range map[reflect.Type]bool{
		reflect.TypeFor[string](): false, reflect.TypeFor[[2]int64](): false, reflect.TypeFor[plain](): false,
		reflect.TypeFor[any](): true, reflect.TypeFor[in](): true, reflect.TypeFor[inner](): true,
		reflect.TypeFor[hidden](): true, reflect.TypeFor[[2]any](): true, reflect.TypeFor[fmt.Stringer](): true,
	} {
		for range 2 { // the second is from the cache
			require.Equal(t, want, canHoldInterface(typ), typ)
		}
	}

	type key struct{ A any }
	c := NewMapBase(NewTuple(NewVariant(New[int64](), New[int64]().Array())), New[int64]())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Map(Tuple(A Variant(Array(Int64), Int64)), Int64)")}))
	for _, a := range []any{int64(1), []int64{1, 2}} {
		require.NoError(t, c.KeyColumn().AppendAny([]any{a}))
		require.NoError(t, c.ValueColumn().AppendAny(int64(7)))
		c.AppendLen(1)
	}
	requireScan(t, c, map[key]int64{{int64(1)}: 7})
	var got map[key]int64
	require.ErrorContains(t, c.Scan(1, &got), "cannot be the key of a Go map")
	require.Nil(t, got)
}
