package column_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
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
		{"Array(Tuple(m Map(String, Int64), n String))", "[(map('a',1),'x')]", `[{"m":{"a":"1"},"n":"x"}]`},
	} {
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (i UInt8, d "+tc.typ+") ENGINE=Memory"))
		require.NoError(t, conn.Exec(ctx, "INSERT INTO "+table+" VALUES (0, "+tc.value+"), (1, "+tc.value+")"), tc.typ)

		stmt, err := conn.SelectWithOption(ctx, "SELECT d FROM "+table+" ORDER BY i", o)
		require.NoError(t, err, tc.typ)
		require.True(t, stmt.Next(), "%s %v", tc.typ, stmt.Err())
		read := stmt.Columns()[0]
		assert.Equal(t, tc.typ, read.FullType()[len("d "):])
		appended, err := column.ColumnByType([]byte(tc.typ), 0, false, false, "UTC")
		require.NoError(t, err)
		for i := range read.NumRow() {
			assert.JSONEq(t, tc.json, string(read.ToJSON(i, false, nil)), tc.typ)
			require.NoError(t, appended.AppendAny(read.RowAny(i)), tc.typ)
		}
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err(), tc.typ)

		require.NoError(t, conn.Exec(ctx, "TRUNCATE TABLE "+table))
		for _, col := range []column.ColumnCore{read, appended} {
			i := column.New[uint8]()
			i.AppendMulti(0, 1)
			require.NoError(t, conn.Insert(ctx, "INSERT INTO "+table+" VALUES", i, col), tc.typ)
		}
		same := selectStrings(t, conn, o, "SELECT toString(countIf(toString(d) = toString("+tc.value+"::"+tc.typ+"))) FROM "+table)
		assert.Equal(t, []string{"4"}, same, tc.typ)
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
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
