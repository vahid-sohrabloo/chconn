package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A list for a TupleOf is refused as a struct is: with nothing left in the columns.
func TestTupleOfAppendAnyListRefused(t *testing.T) {
	type row struct {
		ID   int64
		List []any
		Map  map[string]any
	}
	newRow := func() *TupleOf[row] {
		return NewTupleOf[row](
			New[int64](),
			NewVariant(NewString(), New[int8]()).Array(),
			NewMap[string, any](NewString(), NewDynamic(NewString())),
		)
	}
	c := newRow()
	good := []any{int64(1), []any{"a", int8(2)}, map[string]any{"k": "v"}}
	require.NoError(t, c.AppendAny(good))
	for _, bad := range [][]any{
		{int64(2), []any{"a", 1.5}, map[string]any{"k": "v"}},
		{int64(2), []any{1.5, "a"}, map[string]any{"k": "v"}},
		{int64(2), []any{"a"}, map[string]any{"k": 1.5}},
		{"2", []any{"a"}, map[string]any{"k": "v"}},
		{int64(2), []any{"a"}, 3},
	} {
		require.Error(t, c.AppendAny(bad))
		require.Equal(t, 1, c.NumRow())
	}
	require.NoError(t, c.AppendAny(good))
	require.NoError(t, c.ValidateInsert())
	want := row{1, []any{"a", int8(2)}, map[string]any{"k": "v"}}
	require.Equal(t, []row{want, want}, c.Data())

	// An error from before is not one of this row, and stays for the insert.
	c = newRow()
	c.columns[1].(*Array[any]).dataColumn.(*Variant).Append(1.5)
	require.NoError(t, c.AppendAny(good))
	require.Error(t, c.ValidateInsert())
}

// An empty list has no struct that could be refused, though its zero one is.
func TestTupleOfEmptyList(t *testing.T) {
	type row struct{ Payload any }
	list := NewTupleOf[row](NewJSON()).Array()
	c := NewVariant(New[int64](), list)
	require.NoError(t, c.AppendAny([]row{}))
	require.NoError(t, c.AppendAny([]*row{}))
	require.NoError(t, c.AppendAny([]row{{map[string]any{"a": int64(1)}}}))
	require.Error(t, c.AppendAny([]row{{nil}}))
	require.Equal(t, 3, list.NumRow())
	c = NewVariant(New[int64](), NewTupleOf[row](NewJSON()).Array().Array().Array())
	require.NoError(t, c.AppendAny([][][]row{}))
	require.NoError(t, c.AppendAny([][][]row{{}, {{}}}))
	require.Equal(t, 2, c.NumRow())
}

// Of tuples of one struct, a Variant takes the one with the shortest FixedStrings
// that hold its strings, also in arrays and in the maps of a field.
func TestTupleOfFixedStringSizes(t *testing.T) {
	type row struct {
		Text string
		Maps []map[string]string
	}
	newTuple := func(size int) *TupleOf[row] {
		return NewTupleOf[row](NewFixedString(size), NewMap[string, string](NewString(), NewFixedString(size)).Array())
	}
	newRow := func(s, inMap string) row { return row{s, []map[string]string{{"k": "a"}, {"k": inMap}}} }
	for name, tt := range map[string]struct {
		wrap  func(*TupleOf[row]) ColumnCore
		value func(...row) any
	}{
		"row":    {func(c *TupleOf[row]) ColumnCore { return c }, func(r ...row) any { return r[1] }},
		"Array":  {func(c *TupleOf[row]) ColumnCore { return c.Array() }, func(r ...row) any { return r }},
		"Array2": {func(c *TupleOf[row]) ColumnCore { return c.Array().Array() }, func(r ...row) any { return [][]row{r[:1], {}, r[1:]} }},
		"Array3": {
			func(c *TupleOf[row]) ColumnCore { return c.Array().Array().Array() },
			func(r ...row) any { return [][][]row{{r[:1]}, {}, {r[1:]}} },
		},
	} {
		t.Run(name, func(t *testing.T) {
			c10, c2, c4 := tt.wrap(newTuple(10)), tt.wrap(newTuple(2)), tt.wrap(newTuple(4))
			c := NewVariant(c10, c2, c4)
			first := newRow("a", "b")
			for _, r := range []row{newRow("a", "b"), newRow("abc", "b"), newRow("a", "abc"), newRow("a", "abcde")} {
				require.NoError(t, c.AppendAny(tt.value(first, r)))
			}
			require.Error(t, c.AppendAny(tt.value(first, newRow("12345678901", "b"))))
			require.NoError(t, c.ValidateInsert())
			require.Equal(t, 1, c2.NumRow())
			require.Equal(t, 2, c4.NumRow())
			require.Equal(t, 1, c10.NumRow())
		})
	}
}

// A field of type any gets what Scan of its column gives, or its error.
func TestTupleOfScanAny(t *testing.T) {
	type inner struct{ Price any }
	type row struct {
		ID    int64
		Price any
		In    inner
		note  string
	}
	newRow := func(price, in ColumnCore) *TupleOf[row] {
		return NewTupleOf[row](New[int64](), price, NewTupleOf[inner](in))
	}
	c := newRow(NewVariant(New[types.Decimal64]()), NewVariant(New[types.Decimal64]()))
	const decimal = "Variant(Decimal(18, 2))"
	require.NoError(t, c.SetColumnHeader(ColumnHeader{
		ChType: []byte("Tuple(id Int64, price " + decimal + ", in Tuple(price " + decimal + "))"),
	}))
	c.Append(row{ID: 1, Price: types.Decimal64(123), In: inner{types.Decimal64(456)}})
	c.Append(row{ID: 2})
	got := row{ID: 9, Price: "old", note: "old"}
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, row{ID: 1, Price: 1.23, In: inner{4.56}}, got)
	require.Equal(t, types.Decimal64(123), c.Row(0).Price)
	require.NoError(t, c.Scan(1, &got))
	require.Equal(t, row{ID: 2}, got)

	outer, nested := NewSharedVariant(), NewSharedVariant()
	c = newRow(NewDynamic(outer), NewDynamic(nested))
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(id Int64, price Dynamic, in Tuple(price Dynamic))")}))
	c.columns[0].(*Base[int64]).AppendMulti(1, 2)
	str := "\x15\x01a" // a String
	outer.AppendMulti("\xff", str)
	nested.AppendMulti(str, "\xff")
	require.NoError(t, c.ValidateInsert())
	got = row{ID: 9}
	require.ErrorContains(t, c.Scan(0, &got), "tuple: scan Price: ")
	require.ErrorContains(t, c.Scan(1, &got), "tuple: scan In: tuple: scan Price: ")
	require.Equal(t, row{ID: 9}, got)
}

// The any in a Tuple2 is as the Tuple2 scans it. The elements are by order, also when
// they have names, which the fields of a Tuple2 do not.
func TestTupleOfScanAnyInTuple2(t *testing.T) {
	type pair = types.Tuple2[any, int64]
	type row struct {
		ID   int64
		Pair pair
		Deep types.Tuple2[string, pair]
		One  pair
		Of   struct{ Pair pair }
	}
	newRow := func(v any, n int64) pair { return pair{Col1: v, Col2: n} }
	newPair := func() *Tuple2[pair, any, int64] {
		return NewTuple2[pair](NewVariant(New[types.Decimal64]()), New[int64]())
	}
	one := func() ColumnCore {
		return NewTuple1(NewTuple2[pair](NewTuple1(NewVariant(New[types.Decimal64]())), New[int64]()))
	}
	const variant = "Variant(Decimal(18, 2))"
	for name, pairType := range map[string]string{
		"without names": "Tuple(" + variant + ", Int64)",
		"names":         "Tuple(price " + variant + ", n Int64)",
	} {
		t.Run(name, func(t *testing.T) {
			c := NewTupleOf[row](New[int64](), newPair(), NewTuple2[types.Tuple2[string, pair]](NewString(), newPair()),
				one(), NewTupleOf[struct{ Pair pair }](newPair()))
			require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(Int64, " + pairType +
				", Tuple(String, " + pairType + "), Tuple(Tuple(Tuple(" + variant + "), Int64)), Tuple(" + pairType + "))")}))
			raw := row{ID: 1, Pair: newRow(types.Decimal64(123), 2), Deep: types.Tuple2[string, pair]{Col1: "a"}}
			raw.Deep.Col2 = newRow(types.Decimal64(456), 3)
			raw.One, raw.Of.Pair = newRow(types.Decimal64(789), 4), newRow(types.Decimal64(12), 5)
			c.Append(raw)
			c.Append(row{ID: 2})
			want := row{ID: 1, Pair: newRow(1.23, 2), Deep: types.Tuple2[string, pair]{Col1: "a", Col2: newRow(4.56, 3)}}
			want.One, want.Of.Pair = newRow(7.89, 4), newRow(0.12, 5)
			got := row{Pair: pair{Col1: "old"}}
			require.NoError(t, c.Scan(0, &got))
			require.Equal(t, want, got)
			require.Equal(t, raw, c.Row(0))
			require.NoError(t, c.Scan(1, &got))
			require.Equal(t, row{ID: 2}, got)
		})
	}

	type outer struct{ Pair pair }
	shared := NewSharedVariant()
	c := NewTupleOf[outer](NewTuple2[pair](NewDynamic(shared), New[int64]()))
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(pair Tuple(Dynamic, Int64))")}))
	c.columns[0].(*Tuple2[pair, any, int64]).Columns()[1].(*Base[int64]).Append(1)
	shared.AppendMulti("\xff")
	require.NoError(t, c.ValidateInsert())
	got := outer{newRow("old", 9)}
	require.ErrorContains(t, c.Scan(0, &got), "tuple: scan Pair: tuple: scan Col1: ")
	require.Equal(t, outer{newRow("old", 9)}, got)
}

// A column inside that of an any field can refuse a value without an error.
func TestTupleOfAnyFieldRefusedInside(t *testing.T) {
	type row struct {
		ID    int64
		Value any
	}
	for name, tt := range map[string]struct {
		col       ColumnCore
		good, bad any
	}{
		"Array2": {NewArrayBase(NewVariant(NewString()).Array()), [][]any{{"a"}}, [][]any{{1}}},
		"Variant": {
			NewVariant(New[int64](), NewMap[string, any](NewString(), NewDynamic(NewString()))),
			map[string]any{"k": "a"}, map[string]any{"k": 1},
		},
		"Dynamic": {
			NewDynamic(New[int64](), NewMap[string, any](NewString(), NewVariant(NewString()))),
			map[string]any{"k": "a"}, map[string]any{"k": 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := NewTupleOf[row](New[int64](), tt.col)
			require.NoError(t, c.AppendAny(row{1, tt.good}))
			require.Error(t, c.AppendAny(row{2, tt.bad}))
			require.Error(t, c.AppendAny([]any{int64(2), tt.bad}))
			require.NoError(t, c.AppendAny([]any{int64(3), tt.good}))
			require.Equal(t, 2, c.NumRow())
			require.Equal(t, 2, tt.col.NumRow())
			require.NoError(t, c.ValidateInsert())
			require.Equal(t, c.Row(0).Value, c.Row(1).Value)
		})
	}
}

// A list goes to the tuple whose FixedStrings hold the strings in its maps.
func TestTupleOfListWithMapSizes(t *testing.T) {
	type row struct{ M map[string]string }
	newTuple := func(size int) *TupleOf[row] {
		return NewTupleOf[row](NewMap[string, string](NewString(), NewFixedString(size)))
	}
	c10, c2, c4 := newTuple(10), newTuple(2), newTuple(4)
	c := NewVariant(c10, c2, c4)
	for _, s := range []string{"a", "abc", "abcde"} {
		require.NoError(t, c.AppendAny([]any{map[string]string{"k": s}}))
	}
	require.Error(t, c.AppendAny([]any{map[string]string{"k": "12345678901"}}))
	require.NoError(t, c.ValidateInsert())
	for _, col := range []*TupleOf[row]{c10, c2, c4} {
		require.Equal(t, 1, col.NumRow())
	}
}
