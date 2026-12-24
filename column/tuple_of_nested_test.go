package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// Every level of nullable arrays and a nullable map can be a field, with and
// without pointers, and be read right after it was appended.
func TestTupleOfNullableLevels(t *testing.T) {
	type values struct {
		A2 [][]int8
		A3 [][][]int8
		M  map[string]int8
	}
	type pointers struct {
		A2 [][]*int8
		A3 [][][]*int8
		M  map[string]*int8
	}
	columns := func() []ColumnCore {
		return []ColumnCore{
			New[int8]().Nullable().Array().Array(),
			New[int8]().Nullable().Array().Array().Array(),
			NewMapNullable(NewString(), New[int8]().Nullable()),
		}
	}
	v := NewTupleOf[values](columns()...)
	row := values{[][]int8{{1}, {2, 3}}, [][][]int8{{{4}, {5}}, {{6}}}, map[string]int8{"a": 7}}
	p := NewTupleOf[pointers](columns()...)
	rowP := pointers{[][]*int8{{nil, new(int8(1))}}, [][][]*int8{{{new(int8(2)), nil}}}, map[string]*int8{"a": nil, "b": new(int8(3))}}
	for range 2 { // the columns are used again
		v.AppendMulti(row, values{}, row)
		require.Equal(t, row, v.Row(2))
		require.Equal(t, row, v.Data()[0])
		p.Append(rowP)
		require.Equal(t, rowP, p.Row(0))
		p.Append(rowP)
		require.Equal(t, rowP, p.Data()[1])
		v.Reset()
		p.Reset()
	}
}

func TestTupleOfColumnsAreCopied(t *testing.T) {
	type row struct{ A, B string }
	columns := []ColumnCore{NewString(), NewString()}
	a := columns[0]
	c := NewTupleOf[row](columns...)
	columns[0] = New[int64]()
	c.Append(row{"a", "b"})
	require.Equal(t, 1, c.NumRow())
	require.Same(t, a, c.Columns()[0])
	require.NoError(t, c.ValidateInsert())
}

// A value refused inside a list or map of a field adds nothing to any column.
func TestTupleOfRefusedInsideField(t *testing.T) {
	type inner struct{ Any any }
	type row struct {
		ID     int64
		List   []inner
		Lists  [][]inner
		Map    map[int8]inner
		Anys   []any
		Values map[int8]any
	}
	newInner := func() *TupleOf[inner] { return NewTupleOf[inner](NewVariant(New[int64](), NewString())) }
	anyColumn := func() Column[any] { return NewVariant(New[int64](), NewString()) }
	c := NewTupleOf[row](New[int64](), newInner().Array(), newInner().Array().Array(),
		NewMap(New[int8](), newInner()), NewArray(anyColumn()), NewMap(New[int8](), anyColumn()))
	good := row{1, []inner{{"a"}, {int64(1)}}, [][]inner{{{"b"}}, {{"c"}, {nil}}}, map[int8]inner{1: {"d"}}, []any{"e"}, map[int8]any{1: "f"}}
	bad := []row{
		{List: []inner{{"a"}, {1.5}, {"b"}}},
		{List: good.List, Lists: [][]inner{{{"a"}}, {{"b"}, {1.5}}}},
		{List: good.List, Lists: good.Lists, Map: map[int8]inner{1: {1.5}}},
		{List: good.List, Lists: good.Lists, Map: good.Map, Anys: []any{"a", 1.5}},
		{List: good.List, Lists: good.Lists, Map: good.Map, Anys: good.Anys, Values: map[int8]any{1: 1.5}},
	}
	rows := 0
	check := func() {
		t.Helper()
		for _, col := range c.columns {
			require.Equal(t, rows, col.NumRow())
		}
		for i := range rows {
			require.Equal(t, good, c.Row(i))
		}
	}
	add := func() {
		t.Helper()
		require.NoError(t, c.AppendAny(good))
		rows++
		check()
	}
	add()
	for _, v := range bad {
		require.ErrorContains(t, c.AppendAny(v), "could not append field")
		check()
		require.NoError(t, c.ValidateInsert())
		add()
	}
	got := NewTupleOf[row](New[int64](), newInner().Array(), newInner().Array().Array(),
		NewMap(New[int8](), newInner()), NewArray(anyColumn()), NewMap(New[int8](), anyColumn()))
	const v = "Variant(Int64, String)"
	readBack(t, c, got, "Tuple(Int64, Array(Tuple("+v+")), Array(Array(Tuple("+v+"))), "+
		"Map(Int8, Tuple("+v+")), Array("+v+"), Map(Int8, "+v+"))")
	require.Equal(t, good, got.Row(rows-1))

	// The error of a value refused before is not lost.
	list := c.columns[1].(*Array[inner])
	list.dataColumn.(*TupleOf[inner]).Append(inner{1.5})
	require.NoError(t, c.AppendAny(good))
	require.Error(t, c.ValidateInsert())
	c.Reset()
	rows = 0
	add()

	c.Append(bad[0])
	check()
	require.Error(t, c.ValidateInsert())
	c.Reset()
	require.NoError(t, c.ValidateInsert())
}

func TestTupleOfScanNil(t *testing.T) {
	type row struct{ A string }
	c := NewTupleOf[row](NewString())
	c.Append(row{"a"})
	for _, dest := range []any{(*row)(nil), (*any)(nil), (*[]any)(nil), (*map[string]any)(nil), nil} {
		require.Error(t, c.Scan(0, dest), "%T", dest)
	}
}

// A Variant puts a struct in the narrowest tuple whose FixedStrings hold its
// strings, as it does a string.
func TestTupleOfFixedStringInVariant(t *testing.T) {
	type code struct {
		ID   int64
		Code string
	}
	type codes struct{ Codes []string }
	type maybe struct{ Code *string }
	type anyCode struct{ Code any }
	sized := func(size int) *TupleOf[code] { return NewTupleOf[code](New[int64](), NewFixedString(size)) }
	t10, t2, t4 := sized(10), sized(2), sized(4)
	c := NewVariant(NewJSON(), t10, t2, t4)
	for _, tt := range []struct {
		code string
		col  *TupleOf[code]
	}{{"a", t2}, {"ab", t2}, {"abc", t4}, {"abcde", t10}, {"", t2}} {
		for _, v := range []any{code{1, tt.code}, &code{1, tt.code}, []any{int64(1), tt.code}} {
			rows := tt.col.NumRow()
			require.NoError(t, c.AppendAny(v))
			require.Equal(t, rows+1, tt.col.NumRow(), "%v", v)
		}
	}
	require.NoError(t, c.ValidateInsert())
	c = NewVariant(sized(2), sized(4))
	require.Error(t, c.AppendAny(code{1, "abcde"}))
	require.Zero(t, c.NumRow())

	list2, list4 := NewTupleOf[codes](NewFixedString(2).Array()), NewTupleOf[codes](NewFixedString(4).Array())
	c = NewVariant(list2, list4)
	require.NoError(t, c.AppendAny(codes{[]string{"a", "abc"}}))
	require.NoError(t, c.AppendAny(codes{}))
	require.Equal(t, 1, list2.NumRow())
	require.Equal(t, 1, list4.NumRow())

	null2, null4 := NewTupleOf[maybe](NewFixedString(2).Nullable()), NewTupleOf[maybe](NewFixedString(4).Nullable())
	c = NewVariant(null2, null4)
	require.NoError(t, c.AppendAny(maybe{new("abc")}))
	require.NoError(t, c.AppendAny(maybe{}))
	require.Equal(t, 1, null2.NumRow())
	require.Equal(t, 1, null4.NumRow())

	// The Variant in the tuple takes the string only as a FixedString.
	inside := NewTupleOf[anyCode](NewVariant(New[int64](), NewFixedString(2)))
	c = NewVariant(inside, New[int64]())
	require.NoError(t, c.AppendAny(anyCode{"ab"}))
	require.Error(t, c.AppendAny(anyCode{"abc"}))
	require.Equal(t, 1, inside.NumRow())

	// Every item of a list counts.
	array2, array4 := sized(2).Array(), sized(4).Array()
	c = NewVariant(array2, array4)
	require.NoError(t, c.AppendAny([]code{{1, "a"}, {2, "abc"}}))
	require.Equal(t, 1, array4.NumRow())

	// Direct use is as before: the insert has the error.
	direct := sized(2)
	require.NoError(t, direct.AppendAny(code{1, "abc"}))
	require.Error(t, direct.ValidateInsert())
}

func TestTupleOfPointerAndListInVariant(t *testing.T) {
	type row struct {
		ID   int64
		Name string
	}
	col := NewTupleOf[row](New[int64](), NewString())
	c := NewVariant(NewJSON(), col)
	require.NoError(t, c.AppendAny(row{1, "a"}))
	require.NoError(t, c.AppendAny(&row{2, "b"}))
	require.Equal(t, []row{{1, "a"}, {2, "b"}}, col.Data())
	require.Error(t, col.AppendAny((*row)(nil)))

	type one struct{ Code string }
	fixed := NewTupleOf[one](NewFixedString(2))
	c = NewVariant(fixed, New[int64]())
	require.NoError(t, c.AppendAny([]string{"x"}))
	require.Error(t, c.AppendAny([]string{"x", "y"}))
	require.Error(t, c.AppendAny([]string{"xyz"}))
	require.Equal(t, 1, fixed.NumRow())
}

// A list with a refused tuple adds no tuple and no row, at every level.
func TestNestedOfRefused(t *testing.T) {
	type row struct {
		ID  int64
		Any any
	}
	newList := func() *Array[row] { return NewNestedOf[row](New[int64](), NewVariant(NewString())) }
	good, bad := []row{{1, "a"}, {2, nil}}, []row{{3, "b"}, {4, 1.5}, {5, "c"}}
	testNestedRefused(t, newList(), good, bad)
	testNestedRefused(t, newList().Array(), [][]row{good, nil}, [][]row{good, bad, good})
	testNestedRefused(t, newList().Array().Array(), [][][]row{{good}, nil}, [][][]row{{good}, {good, bad}})

	list := newList()
	c := NewVariant(New[int64](), list)
	require.NoError(t, c.AppendAny(good))
	require.Error(t, c.AppendAny(bad))
	require.NoError(t, c.AppendAny(int64(1)))
	require.Equal(t, []any{good, int64(1)}, c.Data())
	require.NoError(t, c.ValidateInsert())
}

// A Map, and a list of a Tuple2, with a refused value adds nothing either.
func TestAppendRefusedInMapAndNested(t *testing.T) {
	type row struct{ Any any }
	newTuple := func() *TupleOf[row] { return NewTupleOf[row](NewVariant(NewString())) }
	type values = map[int8]row
	testNestedRefused(t, NewMap(New[int8](), newTuple()), values{1: {"a"}, 2: {nil}}, values{1: {"a"}, 2: {1.5}, 3: {"b"}})
	type keys = map[row]int8
	testNestedRefused(t, NewMap(newTuple(), New[int8]()), keys{{"a"}: 1, {nil}: 2}, keys{{"a"}: 1, {1.5}: 2, {"b"}: 3})
	testNestedRefused(t, NewMap(New[int8](), newTuple()).Array(), []values{{1: {"a"}}}, []values{{1: {"a"}}, {2: {1.5}}})

	type nested = types.Tuple2[int8, any]
	testNestedRefused(t, NewNested2[nested](New[int8](), NewVariant(NewString())),
		[]nested{{Col1: 1, Col2: "a"}, {Col1: 2}}, []nested{{Col1: 1, Col2: "a"}, {Col1: 2, Col2: 1.5}, {Col1: 3}})

	c := NewMapNullable(NewVariant(NewString()), New[int8]().Nullable())
	c.AppendP(map[any]*int8{"a": nil})
	c.AppendP(map[any]*int8{"a": nil, 1.5: nil})
	require.Equal(t, 1, c.NumRow())
	require.Equal(t, map[any]*int8{"a": nil}, c.RowP(0))
	require.Error(t, c.ValidateInsert())
}

func testNestedRefused[T any](t *testing.T, c Column[T], good, bad T) {
	t.Helper()
	check := func(rows int) {
		t.Helper()
		require.Equal(t, rows, c.NumRow())
		for i := range rows {
			require.Equal(t, good, c.Row(i))
		}
	}
	c.Append(good)
	require.Error(t, c.AppendAny(bad))
	check(1)
	require.NoError(t, c.ValidateInsert()) // AppendAny returned the error
	require.NoError(t, c.AppendAny(good))
	c.AppendMulti(bad, good)
	check(3)
	require.ErrorContains(t, c.ValidateInsert(), "could not append")
	c.Append(bad)
	c.Append(good)
	check(4)
	c.DeleteFunc(func(row int) bool { return row%2 == 0 })
	check(2)
	c.Reset()
	c.Append(good)
	check(1)
	require.NoError(t, c.ValidateInsert())
}

// An Array of typed arrays, which can be deeper than Array3, takes back a refused row too.
func TestNewArrayOfRefused(t *testing.T) {
	type row struct {
		ID  int64
		Any any
	}
	newList := func() *Array[row] { return NewNestedOf[row](New[int64](), NewVariant(NewString())) }
	good, bad := []row{{1, "a"}, {2, nil}}, []row{{3, "b"}, {4, 1.5}, {5, "c"}}
	testNestedRefused(t, NewArray(newList()), [][]row{good, nil}, [][]row{good, bad, good})
	level3 := func(l []row) [][][]row { return [][][]row{{good}, {l, good}} }
	level4 := NewArray(newList().Array().Array())
	testNestedRefused(t, level4, [][][][]row{level3(good), nil}, [][][][]row{level3(good), level3(bad)})
	level5 := NewArray(newList().Array().Array()).Array()
	testNestedRefused(t, level5, [][][][][]row{{level3(good)}}, [][][][][]row{{level3(good)}, {level3(good), level3(bad)}})
}
