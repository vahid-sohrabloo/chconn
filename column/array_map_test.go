package column_test

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A Map in any number of arrays is read, appended and inserted without a typed
// column.
func TestArrayOfMapOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	const table = "test_array_of_map"
	for _, tc := range []struct{ typ, value, json string }{
		{"Array(Map(String, Int64))", "[map('a',1),map(),map('b',2,'c',3)]", `[{"a":"1"},{},{"b":"2","c":"3"}]`},
		{"Array(Array(Map(String, Int64)))", "[[map('a',1),map('b',2)],[],[map()]]", `[[{"a":"1"},{"b":"2"}],[],[{}]]`},
		{"Array(Array(Array(Map(String, Int64))))", "[[[map('a',1)],[]],[],[[map('b',2)]]]", `[[[{"a":"1"}],[]],[],[[{"b":"2"}]]]`},
		{"Array(Map(String, Array(Nullable(Int64))))", "[map('a',[1,NULL]),map('b',[])]", `[{"a":["1",null]},{"b":[]}]`},
		{"Array(Map(LowCardinality(String), Map(String, Int64)))", "[map('a',map('b',1)),map()]", `[{"a":{"b":"1"}},{}]`},
		{"Map(String, Array(Map(String, Int64)))", "map('k',[map('a',1),map('b',2)])", `{"k":[{"a":"1"},{"b":"2"}]}`},
		{"Tuple(m Array(Map(String, Int64)), n String)", "([map('a',1)],'x')", `{"m":[{"a":"1"}],"n":"x"}`},
		{"Map(Tuple(Int64, String), String)", "map((1,'x'),'y')", `{"[1,x]":"y"}`},
		{"Array(Tuple(m Map(String, Int64), n String))", "[(map('a',1),'x')]", `[{"m":{"a":"1"},"n":"x"}]`},
	} {
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (i UInt8, d "+tc.typ+") ENGINE=Memory"))
		require.NoError(t, conn.Exec(ctx, "INSERT INTO "+table+" VALUES (0, "+tc.value+"), (1, "+tc.value+")"), tc.typ)

		read := selectJSON(t, conn, o, table, tc.typ, tc.json, 2)
		appended, err := column.ColumnByType([]byte(tc.typ), 0, false, false, "UTC")
		require.NoError(t, err)
		for i := range read.NumRow() {
			require.NoError(t, appended.AppendAny(read.RowAny(i)), tc.typ)
		}

		require.NoError(t, conn.Exec(ctx, "TRUNCATE TABLE "+table))
		for _, col := range []column.ColumnCore{read, appended} {
			i := column.New[uint8]()
			i.AppendMulti(0, 1)
			require.NoError(t, conn.Insert(ctx, "INSERT INTO "+table+" VALUES", i, col), tc.typ)
		}
		selectJSON(t, conn, o, table, tc.typ, tc.json, 4)
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
}

// selectJSON checks that table has the given number of rows, each with the
// value of the JSON text, and returns the column that read them.
func selectJSON(t *testing.T, conn chconn.Conn, o *chconn.QueryOptions, table, typ, json string, rows int) column.ColumnCore {
	t.Helper()
	stmt, err := conn.SelectWithOption(context.Background(), "SELECT d FROM "+table+" ORDER BY i SETTINGS max_threads = 1", o)
	require.NoError(t, err, typ)
	n := 0
	var last column.ColumnCore
	for stmt.Next() {
		last = stmt.Columns()[0]
		assert.Equal(t, typ, last.FullType()[len("d "):])
		for i := range last.NumRow() {
			assert.JSONEq(t, json, string(last.ToJSON(i, false, nil)), typ)
		}
		n += last.NumRow()
	}
	require.NoError(t, stmt.Err(), typ)
	require.Equal(t, rows, n, typ)
	return last
}

func TestArrayOfMapScan(t *testing.T) {
	col, err := column.ColumnByType([]byte("Array(Array(Map(String, Int64)))"), 0, false, false, "UTC")
	require.NoError(t, err)
	want := [][]map[string]int64{{{"a": 1}, {"b": 2, "c": 3}}, {}}
	require.NoError(t, col.AppendAny([][]map[string]int64{}))
	require.NoError(t, col.AppendAny(want))
	var got [][]map[string]int64
	require.NoError(t, col.Scan(1, &got))
	assert.Equal(t, want, got)

	for typ, value := range map[string]any{
		"Variant(Array(Map(String, Int64)), String)": []map[string]int64{{"a": 1}},
	} {
		col, err := column.ColumnByType([]byte(typ), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, col.AppendAny(value), typ)
		require.NoError(t, col.ValidateInsert(), typ)
	}
}

// Scan into a Go map makes values of its own types, and keeps a NULL.
func TestMapScanValues(t *testing.T) {
	for typ, value := range map[string]any{
		"Map(String, Array(Map(String, Int64)))": map[string][]map[string]int64{"k": {{"a": 1}}, "l": {}},
		"Map(String, Map(String, Int64))":        map[string]map[string]int64{"k": {"a": 1}},
		"Map(String, Array(Tuple(Int64)))":       map[string][][]any{"k": {{int64(1)}}},
		"Map(String, Int64)":                     map[any]any{"k": int64(1)},
		"Map(String, Dynamic)":                   map[string]any{"k": int64(1), "n": nil},
	} {
		col, err := column.ColumnByType([]byte(typ), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, col.AppendAny(value), typ)
		got := reflect.New(reflect.TypeOf(value))
		require.NoError(t, col.Scan(0, got.Interface()), typ)
		assert.Equal(t, value, got.Elem().Interface(), typ)
	}
	col := column.NewMapBase(column.NewString(), column.New[int64]())
	require.NoError(t, col.AppendAny(map[string]int64{"k": 1}))
	var wrong map[string]string
	require.ErrorContains(t, col.Scan(0, &wrong), "scan value")
}

// Scan of a Tuple into a list or a map of one type.
func TestTupleScanValues(t *testing.T) {
	col, err := column.ColumnByType([]byte("Tuple(a Nullable(String), b Nullable(String))"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny([]any{"x", nil}))
	var pointers []*string
	require.NoError(t, col.Scan(0, &pointers))
	x := "x"
	assert.Equal(t, []*string{&x, nil}, pointers)
	col, err = column.ColumnByType([]byte("Tuple(Int64, String)"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny([]any{int64(1), "x"}))
	var wrong []string
	require.ErrorContains(t, col.Scan(0, &wrong), "tuple: scan 0")
	var list []any
	require.NoError(t, col.Scan(0, &list))
	assert.Equal(t, []any{int64(1), "x"}, list)
	type name string
	var named map[name]any
	require.NoError(t, col.Scan(0, &named))
	assert.Equal(t, map[name]any{"0": int64(1), "1": "x"}, named)
}

// A variable scanned into for each row holds only that row, and the rows
// scanned before do not change.
func TestScanReplacesTheRowBefore(t *testing.T) {
	for typ, tc := range map[string]struct{ values, want []any }{
		"Map(String, Int64)": {
			[]any{map[string]int64{"a": 1}, map[string]int64{"b": 2}, map[string]int64{}},
			[]any{map[string]int64{"a": 1}, map[string]int64{"b": 2}, map[string]int64{}},
		},
		"Array(Map(String, Int64))": {
			[]any{[]map[string]int64{{"a": 1}}, []map[string]int64{{"b": 2}}},
			[]any{[]map[string]int64{{"a": 1}}, []map[string]int64{{"b": 2}}},
		},
		"Tuple(a String, b String)": {
			[]any{[]any{"x", "y"}, []any{"z", "w"}},
			[]any{map[string]string{"a": "x", "b": "y"}, map[string]string{"a": "z", "b": "w"}},
		},
		"Tuple(Int64, Int64)": {
			[]any{[]any{int64(1), int64(2)}, []any{int64(3), int64(4)}},
			[]any{[]int64{1, 2}, []int64{3, 4}},
		},
		"Tuple(m Map(String, Int64))": {
			[]any{[]any{map[string]int64{"a": 1}}, []any{map[string]int64{"b": 2}}},
			[]any{map[string]map[string]int64{"m": {"a": 1}}, map[string]map[string]int64{"m": {"b": 2}}},
		},
		"Map(String, Tuple(i Int64))": {
			[]any{map[string]any{"k": []any{int64(1)}}, map[string]any{"k": []any{int64(2)}}},
			[]any{map[string]map[string]int64{"k": {"i": 1}}, map[string]map[string]int64{"k": {"i": 2}}},
		},
		"Tuple(t Tuple(i Int64))": {
			[]any{[]any{[]any{int64(1)}}, []any{[]any{int64(2)}}},
			[]any{map[string]map[string]int64{"t": {"i": 1}}, map[string]map[string]int64{"t": {"i": 2}}},
		},
	} {
		col, err := column.ColumnByType([]byte(typ), 0, false, false, "UTC")
		require.NoError(t, err)
		for _, value := range tc.values {
			require.NoError(t, col.AppendAny(value), typ)
		}
		dest := reflect.New(reflect.TypeOf(tc.want[0]))
		var got []any
		for i := range tc.want {
			require.NoError(t, col.Scan(i, dest.Interface()), typ)
			got = append(got, dest.Elem().Interface())
		}
		assert.Equal(t, tc.want, got, typ)
	}
}

// The keys of a Map can be tuples and lists, which Go cannot hash.
func TestMapListKeys(t *testing.T) {
	for typ, tc := range map[string]struct {
		key  any
		want any
	}{
		"Array(Int64)":                 {[2]any{int64(1), int64(2)}, [2]int64{1, 2}},
		"Tuple(Int64, String)":         {[2]any{int64(1), "a"}, [2]any{int64(1), "a"}},
		"Tuple(Int64, Array(String))":  {[2]any{int64(1), [1]any{"a"}}, [2]any{int64(1), [1]string{"a"}}},
		"Array(Tuple(Int64, Dynamic))": {[1]any{[2]any{int64(1), nil}}, [1]any{[2]any{int64(1), nil}}},
	} {
		col, err := column.ColumnByType([]byte("Map("+typ+", Int64)"), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, col.AppendAny(map[any]any{tc.key: int64(7)}), typ)
		want := map[any]any{tc.want: int64(7)}
		assert.Equal(t, want, col.RowAny(0), typ)
		require.NoError(t, col.AppendAny(col.RowAny(0)), typ)
		var got map[any]any
		require.NoError(t, col.Scan(1, &got), typ)
		assert.Equal(t, want, got, typ)
		var wrong map[string]int64
		require.Error(t, col.Scan(0, &wrong), typ)

		nested, err := column.ColumnByType([]byte("Map(String, Map("+typ+", Int64))"), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, nested.AppendAny(map[string]any{"k": want}), typ)
		assert.Equal(t, map[any]any{"k": want}, nested.RowAny(0), typ)
	}

	col, err := column.ColumnByType([]byte("Map(String, Map(Tuple(I Int64), String))"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny(map[string]any{"k": map[any]any{[1]any{int64(1)}: "v"}}))
	type key struct{ I int64 }
	var got map[string]map[key]string
	require.NoError(t, col.Scan(0, &got))
	assert.Equal(t, map[string]map[key]string{"k": {{1}: "v"}}, got)
}

func TestScanEmptyTupleReplacesTheRowBefore(t *testing.T) {
	col, err := column.ColumnByType([]byte("Tuple()"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte("Tuple()")}))
	require.Error(t, col.Scan(0, (*[]int64)(nil)))
	list, m, v := []int64{1}, map[string]int64{"a": 1}, any("x")
	for _, dest := range []any{&list, &m, &v} {
		require.NoError(t, col.Scan(0, dest))
	}
	assert.Empty(t, list)
	assert.Empty(t, m)
	assert.Nil(t, v)
}

func TestMapKeysOfDynamicAndVariant(t *testing.T) {
	when := time.Date(2024, 1, 2, 12, 34, 56, 789e6, time.UTC)
	for typ, want := range map[string]map[any]any{
		"Variant(Array(Int64), Array(String))":              {[0]int64{}: int64(1), [0]string{}: int64(2), [1]string{"a"}: int64(3)},
		"Variant(Array(Date), Array(DateTime64(3, 'UTC')))": {[1]time.Time{when}: int64(1)},
		"Dynamic": {[2]int64{1, 2}: int64(1), "a": int64(2)},
	} {
		col, err := column.ColumnByType([]byte("Map("+typ+", Int64)"), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, col.AppendAny(want), typ)
		assert.Equal(t, want, col.RowAny(0), typ)
		require.NoError(t, col.AppendAny(col.RowAny(0)), typ)
		var got map[any]any
		require.NoError(t, col.Scan(1, &got), typ)
		assert.Equal(t, want, got, typ)
	}

	col := column.NewMap(column.NewDynamic(), column.New[int64]())
	want := map[any]int64{[2]int64{1, 2}: 1, "a": 2}
	col.Append(want)
	assert.Equal(t, want, col.Row(0))
	assert.Equal(t, []map[any]int64{want}, col.Data())
}

func TestMapNaNKeys(t *testing.T) {
	for typ, key := range map[string]any{"Float64": math.NaN(), "Tuple(Float64)": [1]any{math.NaN()}} {
		col, err := column.ColumnByType([]byte("Map("+typ+", Int64)"), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, col.AppendAny(map[any]any{key: int64(7)}), typ)
		require.NoError(t, col.AppendAny(col.RowAny(0)), typ)
		for _, v := range col.RowAny(1).(map[any]any) {
			assert.Equal(t, int64(7), v, typ)
		}
	}
}

type (
	nullKey[T any] = struct {
		V     T
		Valid bool
	}
	listKey = struct{ V any }
	byteKey = struct{ V byte }
)

// A key is equal in every read, and AppendAny takes it back into the same member.
func TestMapKeysAreEqualInEveryRead(t *testing.T) {
	s := func(v string) *string { return &v }
	i := func(v int64) *int64 { return &v }
	for _, tc := range []struct {
		typ        string
		value, key any
	}{
		{"Tuple(Nullable(Int64), Nullable(String))", []any{int64(1), nil}, [2]any{int64(1), nil}},
		{"Array(Nullable(Int64))", []*int64{i(1), nil}, [2]nullKey[int64]{{1, true}, {}}},
		{"Array(Nullable(String))", []*string{nil}, [1]nullKey[string]{{}}},
		{"Array(Int64)", []int64{1}, [1]int64{1}},
		{"Array(Array(Int64))", [][]int64{{1, 2}, {}}, [2]listKey{{[2]int64{1, 2}}, {[0]int64{}}}},
		{"Array(Array(Array(String)))", [][][]string{}, [0]struct{ V [0]struct{ V [0]string } }{}},
		{"Array(UInt8)", []byte("ab"), [2]byteKey{{'a'}, {'b'}}},
		{"Tuple(Map(String, Int64))", []any{map[string]int64{"b": 2, "a": 1}}, [1]any{[2][2]any{{"a", int64(1)}, {"b", int64(2)}}}},
		{"Array(Map(String, Int64))", []map[string]int64{{}, {"a": 1}}, nil},
		{"Map(Array(Int64), Array(Nullable(String)))", map[any]any{[1]int64{1}: []*string{s("a"), nil}},
			[1][2]any{{[1]int64{1}, [2]nullKey[string]{{"a", true}, {}}}}},
		{"Map(Variant(Float64, Int64), Int8)", map[any]any{int64(1): int8(1), 1.0: int8(2)}, nil},
		{"Tuple(FixedString(3))", []any{"abc"}, [1]any{"abc"}},
		{"Array(FixedString(3))", []string{"abc", "abd"}, [2]string{"abc", "abd"}},
		{"Tuple(Array(Tuple(FixedString(3))))", []any{[]any{[]any{"abc"}}}, nil},
		{"Dynamic", [][]int64{{1, 2}}, [1]listKey{{[2]int64{1, 2}}}},
		{"Dynamic", []*int64{nil, nil}, [2]nullKey[int64]{}},
		{"Dynamic", []*int64{i(1)}, [1]nullKey[int64]{{1, true}}},
		{"Dynamic", []byte{1}, [1]byteKey{{1}}},
		{"Dynamic", []byte{}, [0]byteKey{}},
		{"Dynamic", [][]*string{{}, {nil}}, [2]listKey{{[0]nullKey[string]{}}, {[1]nullKey[string]{}}}},
		{"Tuple(Dynamic, Dynamic)", []any{[]string{"a"}, [][]string{}}, nil},
		{"Array(Dynamic)", []any{[][]int64{{1}}, int64(2)}, nil},
		{"Variant(Array(Array(Int64)), Array(Array(String)))", [][]string{}, nil},
		{"Variant(Tuple(Array(Int64)), Array(String))", []any{[]int64{1}}, nil},
		{"Variant(Array(FixedString(3)), UInt8)", []string{"abc"}, [1]string{"abc"}},
		{"Variant(Array(UInt8), FixedString(2))", []byte("ab"), [2]byteKey{{'a'}, {'b'}}},
		{"Variant(Array(Nullable(Int64)), Tuple(Int64, Int64))", []*int64{i(1), i(2)}, [2]nullKey[int64]{{1, true}, {2, true}}},
	} {
		keys, err := column.ColumnByType([]byte(tc.typ), 0, false, false, "UTC")
		require.NoError(t, err, tc.typ)
		require.NoError(t, keys.AppendAny(tc.value), tc.typ)
		member := func(row int) string { return fmt.Sprintf("%T", keys.RowAny(row)) }
		want := member(0)
		col := column.NewMapBase(keys, column.New[int64]())
		col.ValueColumn().(*column.Base[int64]).Append(7)
		col.AppendLen(1)
		read := col.RowAny(0)
		if tc.key != nil {
			assert.Equal(t, map[any]any{tc.key: int64(7)}, read, tc.typ)
		}
		for range 20 { // the order of a Go map differs
			for k := range read.(map[any]any) {
				assert.Equal(t, int64(7), col.RowAny(0).(map[any]any)[k], tc.typ)
			}
		}
		require.NoError(t, col.AppendAny(read), tc.typ)
		assert.Equal(t, read, col.RowAny(1), tc.typ)
		assert.Equal(t, want, member(1), tc.typ)
		var got map[any]any
		require.NoError(t, col.Scan(1, &got), tc.typ)
		assert.Equal(t, read, got, tc.typ)
	}
}

// A Dynamic made with its columns takes keys for them.
func TestMapKeysOfDynamicWithColumns(t *testing.T) {
	col := column.NewMapBase(column.NewDynamic(column.NewTuple(column.New[int64](), column.NewString())), column.New[int64]())
	want := map[any]any{[2]any{int64(1), "a"}: int64(7)}
	require.NoError(t, col.AppendAny(want))
	assert.Equal(t, want, col.RowAny(0))
}

func TestMapKeysOfTypedTuples(t *testing.T) {
	type pair struct {
		Col1 any
		Col2 []int64
	}
	newPair := func() *column.Tuple2[pair, any, []int64] {
		return column.NewTuple2[pair](column.NewDynamic(), column.New[int64]().Array())
	}
	p := pair{[]string{"a"}, []int64{1, 2}}
	keys := newPair()
	keys.Append(p)
	pairs := column.NewMapBase(keys, column.New[int64]())
	pairs.ValueColumn().(*column.Base[int64]).Append(7)
	pairs.AppendLen(1)
	var pairKey any
	for pairKey = range pairs.RowAny(0).(map[any]any) {
		assert.Equal(t, [2]any{[1]string{"a"}, [2]int64{1, 2}}, reflect.ValueOf(pairKey).FieldByName("V").Interface())
	}
	for _, tc := range []struct {
		col        column.ColumnCore
		value, key any
	}{
		{newPair(), p, pairKey},
		{newPair().Array(), []pair{p}, [1]listKey{{pairKey}}},
		{column.NewTuple1(column.New[int64]().Array()), []int64{1}, [1]int64{1}},
		{column.NewTuple1(column.NewDynamic()), []int64{1, 2}, [2]int64{1, 2}},
	} {
		require.NoError(t, tc.col.AppendAny(tc.value))
		col := column.NewMapBase(tc.col, column.New[int64]())
		col.ValueColumn().(*column.Base[int64]).Append(7)
		col.AppendLen(1)
		want := map[any]any{tc.key: int64(7)}
		assert.Equal(t, want, col.RowAny(0))
		require.NoError(t, col.AppendAny(col.RowAny(0)))
		assert.Equal(t, want, col.RowAny(1))
	}
}

type label string

func (l label) String() string { return string(l) }

// Text and tuples do not fit an interface with methods, but a type that has them does.
func TestScanIntoInterfaceWithMethods(t *testing.T) {
	for typ, value := range map[string]any{"String": "a", "FixedString(1)": "a", "Tuple(String)": []any{"a"}} {
		col, err := column.ColumnByType([]byte("Array("+typ+")"), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, col.AppendAny([]any{value}), typ)
		var dest []fmt.Stringer
		require.Error(t, col.Scan(0, &dest), typ)
	}

	var col column.StringBase[label]
	col.Append("a")
	var dest fmt.Stringer
	require.NoError(t, col.ScanValue(0, reflect.ValueOf(&dest)))
	assert.Equal(t, label("a"), dest)
}

func TestVariantEmptyMapWithListKeys(t *testing.T) {
	col, err := column.ColumnByType([]byte("Variant(Map(Array(Int64), Int64), String)"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny(map[[2]any]int64{}))
	require.NoError(t, col.AppendAny(map[[2]int64]int64{}))
	require.Error(t, col.AppendAny(map[[2]string]int64{}))

	col, err = column.ColumnByType([]byte("Variant(Map(String, Int64), UInt64)"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.Error(t, col.AppendAny(map[[1]any]int64{}))
}

// A [N]byte is the value of a FixedString or a UUID, and a list of bytes is not.
func TestMapKeysOfBytes(t *testing.T) {
	list := [2]byteKey{{'a'}, {'b'}}
	id := types.UUID{1}
	for typ, tc := range map[string]struct{ value, want map[any]any }{
		"Array(UInt8)": {map[any]any{list: int64(1)}, map[any]any{list: int64(1)}},
		"Dynamic":      {map[any]any{list: int64(1), [0]byteKey{}: int64(2)}, map[any]any{list: int64(1), [0]byteKey{}: int64(2)}},
		"Variant(Array(UInt8), FixedString(2))": {
			map[any]any{[2]byte{'a', 'b'}: int64(1), list: int64(2)},
			map[any]any{"ab": int64(1), list: int64(2)},
		},
		"Variant(Array(UInt8), UUID)": {map[any]any{[16]byte(id): int64(1)}, map[any]any{id: int64(1)}},
		"Tuple(FixedString(2), UUID)": {
			map[any]any{[2]any{[2]byte{'a', 'b'}, [16]byte(id)}: int64(1)},
			map[any]any{[2]any{"ab", id}: int64(1)},
		},
	} {
		col, err := column.ColumnByType([]byte("Map("+typ+", Int64)"), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, col.AppendAny(tc.value), typ)
		assert.Equal(t, tc.want, col.RowAny(0), typ)
	}
	col := column.NewMap(column.NewDynamic(column.New[types.UUID]()), column.New[int64]())
	col.Append(map[any]int64{[16]byte(id): 1})
	assert.Equal(t, map[any]int64{id: 1}, col.Row(0))
}

// The key of a Map can be a struct with an any that holds a list.
func TestMapKeysOfStructWithAny(t *testing.T) {
	type pair struct {
		Col1 any
		Col2 int64
	}
	newColumn := func() *column.Map[pair, int64] {
		list := column.NewDynamic(column.New[int64](), column.NewString().Array())
		return column.NewMap[pair, int64](column.NewTuple2[pair, any, int64](list, column.New[int64]()), column.New[int64]())
	}
	want := map[pair]int64{{Col1: [1]string{"a"}, Col2: 1}: 5, {Col1: int64(7), Col2: 2}: 6, {Col2: 3}: 8}
	c := newColumn()
	c.Append(map[pair]int64{{Col1: int64(7), Col2: 2}: 6, {Col2: 3}: 8})
	c.Append(want)
	assert.Equal(t, want, c.Row(1))
	assert.Equal(t, want, c.Data()[1])
	var got map[pair]int64
	require.NoError(t, c.Scan(1, &got))
	assert.Equal(t, want, got)

	again := newColumn()
	require.NoError(t, again.AppendAny(c.RowAny(1)))
	assert.Equal(t, want, again.Row(0))
	anyValues := make(map[pair]any, len(want))
	for k, v := range want {
		anyValues[k] = v
	}
	require.NoError(t, again.AppendAny(anyValues))
	assert.Equal(t, want, again.Row(1))
}

// An empty list of Maps keeps its type in a key.
func TestMapKeysOfEmptyListsOfMaps(t *testing.T) {
	newColumn := func() *column.MapBase {
		return column.NewMapBase(column.NewVariant(
			column.NewMap[string, int64](column.NewString(), column.New[int64]()).Array(),
			column.NewMap[int64, string](column.New[int64](), column.NewString()).Array(),
		), column.New[int64]())
	}
	c := newColumn()
	keys := c.KeyColumn().(*column.Variant)
	for _, key := range []any{
		[]map[string]int64{}, []map[int64]string{}, []map[string]int64{{}}, []map[int64]string{{}},
	} {
		require.NoError(t, keys.AppendAny(key))
	}
	c.ValueColumn().(*column.Base[int64]).AppendMulti(0, 1, 2, 3)
	c.AppendLen(4)
	read := c.RowAny(0).(map[any]any)
	require.Len(t, read, 4)
	for key, i := range read {
		again := newColumn()
		require.NoError(t, again.AppendAny(map[any]any{key: i}))
		assert.Equal(t, map[any]any{key: i}, again.RowAny(0))
		assert.Equal(t, keys.RowAny(int(i.(int64))), again.KeyColumn().RowAny(0))
	}
}
