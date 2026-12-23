package column_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func jsonTestConn(t *testing.T) (chconn.Conn, *chconn.QueryOptions) {
	t.Helper()
	conn, err := chconn.Connect(context.Background(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	skipIfCHBelow(t, conn.ServerInfo(), 24, 8, "JSON type")
	return conn, &chconn.QueryOptions{Settings: jsonSettings(conn.ServerInfo())}
}

// With max_dynamic_paths=0 every path is in the shared data, with 1 all but
// one are, and with 100 none is: the rows read must be the same. The column
// after the JSON one shows that all of its bytes were read.
func TestJSONSharedData(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)

	type row struct {
		A int64 `json:"a"`
		B struct {
			C string   `json:"c"`
			D []int64  `json:"d"`
			P *float64 `json:"p"`
		} `json:"b"`
		Missing string `json:"missing"`
	}
	for _, maxPaths := range []int{0, 1, 100} {
		t.Run(fmt.Sprint(maxPaths), func(t *testing.T) {
			col := column.NewJSON()
			after := column.New[uint64]()
			stmt, err := conn.SelectWithOption(context.Background(), fmt.Sprintf(`SELECT
				if(number %% 2 = 0, '{"a":1,"b":{"c":"x\\"y","d":[1,2],"p":1.5},"e":true}', '{"a":3}')::JSON(max_dynamic_paths=%d) AS j,
				number + 100 AS after
				FROM numbers(5)`, maxPaths), o, col, after)
			require.NoError(t, err)
			defer stmt.Close()
			var tail []uint64
			n := 0
			for stmt.Next() {
				for i := range col.NumRow() {
					var s string
					var m map[string]any
					var r row
					require.NoError(t, col.Scan(i, &s))
					require.NoError(t, col.Scan(i, &m))
					require.NoError(t, col.Scan(i, &r))
					assert.Equal(t, m, col.Row(i))
					if n%2 == 0 {
						assert.JSONEq(t, `{"a":"1","b":{"c":"x\"y","d":["1","2"],"p":1.5},"e":true}`, s)
						assert.Equal(t, int64(1), m["a"])
						assert.Equal(t, true, m["e"])
						assert.Equal(t, `x"y`, m["b"].(map[string]any)["c"])
						assert.Equal(t, int64(1), r.A)
						assert.Equal(t, `x"y`, r.B.C)
						assert.Equal(t, []int64{1, 2}, r.B.D)
						require.NotNil(t, r.B.P)
						assert.Equal(t, 1.5, *r.B.P)
					} else {
						assert.JSONEq(t, `{"a":"3"}`, s)
						assert.Equal(t, map[string]any{"a": int64(3)}, m)
						assert.Equal(t, row{A: 3}, r)
					}
					n++
				}
				tail = after.Read(tail)
			}
			require.NoError(t, stmt.Err())
			assert.Equal(t, []uint64{100, 101, 102, 103, 104}, tail)
		})
	}
}

// An array of objects is Array(JSON), whose elements are encoded differently.
func TestJSONSharedDataArrayOfObjects(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	col := column.NewJSON()
	stmt, err := conn.SelectWithOption(context.Background(),
		`SELECT '{"a":[{"b":{"c":"y"},"d":["x"]},{"e":[{"f":2.5}]},{}]}'::JSON(max_dynamic_paths=0)`, o, col)
	require.NoError(t, err)
	defer stmt.Close()
	require.True(t, stmt.Next(), stmt.Err())
	var s string
	require.NoError(t, col.Scan(0, &s))
	assert.JSONEq(t, `{"a":[{"b":{"c":"y"},"d":["x"]},{"e":[{"f":2.5}]},{}]}`, s)
	var m map[string]any
	require.NoError(t, col.Scan(0, &m))
	assert.Equal(t, map[string]any{"a": []any{
		map[string]any{"b": map[string]any{"c": "y"}, "d": []any{"x"}},
		map[string]any{"e": []any{map[string]any{"f": 2.5}}},
		map[string]any{},
	}}, m)
	require.False(t, stmt.Next())
	require.NoError(t, stmt.Err())
}

// What is read with shared data can be inserted again.
func TestJSONSharedDataReinsert(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON object insert")
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_json_shared_reinsert"))
	require.NoError(t, conn.ExecWithOption(ctx,
		"CREATE TABLE test_json_shared_reinsert (j JSON(max_dynamic_paths=1)) Engine=Memory", o))
	col := column.NewJSON()
	stmt, err := conn.SelectWithOption(ctx, `SELECT '{"a":1,"b":"x","c":[1,2]}'::JSON(max_dynamic_paths=1) AS j`, o, col)
	require.NoError(t, err)
	require.True(t, stmt.Next(), stmt.Err())
	require.False(t, stmt.Next())
	require.NoError(t, stmt.Err())
	require.NoError(t, col.AppendAny(map[string]any{"a": int64(2)}))
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO test_json_shared_reinsert (j) VALUES", o, col))

	assert.Equal(t, []string{"1,x,[1,2]", "2,,[]"}, selectStrings(t, conn, o,
		`SELECT concat(toString(j.a), ',', ifNull(j.b.:String, ''), ',', toString(j.c.:`+"`Array(Nullable(Int64))`"+`))
		FROM test_json_shared_reinsert ORDER BY j.a.:Int64`))
}

func selectStrings(t *testing.T, conn chconn.Conn, o *chconn.QueryOptions, query string) []string {
	t.Helper()
	col := column.NewString()
	stmt, err := conn.SelectWithOption(context.Background(), query, o, col)
	require.NoError(t, err)
	defer stmt.Close()
	var got []string
	for stmt.Next() {
		got = col.Read(got)
	}
	require.NoError(t, stmt.Err())
	return got
}

// Rows appended without knowing that the column has typed paths are refused,
// as often as the insert is tried, and go in once the type is set first.
func TestJSONInsertTypedPaths(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 24, 8, "JSON object insert")
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_json_typed_insert"))
	require.NoError(t, conn.ExecWithOption(ctx,
		"CREATE TABLE test_json_typed_insert (j JSON(a Int64, b.c String)) Engine=Memory", o))
	row := map[string]any{"a": 1, "b": map[string]any{"c": "x"}, "d": 5}
	j := column.NewJSON()
	require.NoError(t, j.AppendAny(row))
	header := column.ColumnHeader{ChType: []byte("JSON(a Int64, b.c String)")}
	for range 2 {
		require.NoError(t, j.SetColumnHeader(header))
		require.ErrorContains(t, j.ValidateInsert(), "before appending")
		require.Equal(t, 1, j.NumRow())
	}
	j.Reset()
	require.NoError(t, j.SetColumnHeader(header))
	for range 2 {
		require.NoError(t, j.AppendAny(row))
		require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO test_json_typed_insert (j) VALUES", o, j))
	}
	stmt, err := conn.InsertStreamWithOption(ctx, "INSERT INTO test_json_typed_insert (j) VALUES", o)
	require.NoError(t, err)
	defer stmt.Close()
	require.NoError(t, stmt.Append(row))
	require.NoError(t, stmt.Flush(ctx))
	assert.Equal(t, []string{"1,x,5", "1,x,5", "1,x,5"}, selectStrings(t, conn, o,
		"SELECT concat(toString(j.a), ',', j.b.c, ',', toString(j.d)) FROM test_json_typed_insert"))
}

// A date is scanned into the same struct whether or not its path is shared.
func TestJSONSharedDataDates(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	// 24.8 keeps a shared date as a UInt16.
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "dates in JSON shared data")
	type row struct {
		D  types.Date       `json:"d"`
		T  types.DateTime64 `json:"t"`
		TT time.Time        `json:"tt"`
		DP *types.Date      `json:"dp"`
		DS []types.Date     `json:"ds"`
	}
	var rows []row
	for _, maxPaths := range []int{0, 100} {
		col := column.NewJSON()
		stmt, err := conn.SelectWithOption(context.Background(), fmt.Sprintf(
			`SELECT '{"d":"2024-01-02","t":"2024-01-02 03:04:05.123","tt":"2024-01-02 03:04:05.5",
				"dp":"2024-01-03","ds":["2024-01-04"]}'::JSON(max_dynamic_paths=%d)`,
			maxPaths), o, col)
		require.NoError(t, err)
		for stmt.Next() {
			var r row
			require.NoError(t, col.Scan(0, &r))
			rows = append(rows, r)
		}
		require.NoError(t, stmt.Err())
	}
	require.Len(t, rows, 2)
	assert.Equal(t, rows[1].D, rows[0].D)
	assert.Equal(t, rows[1].T, rows[0].T)
	assert.Equal(t, rows[1].DP, rows[0].DP)
	assert.Equal(t, rows[1].DS, rows[0].DS)
	assert.Equal(t, 2024, rows[0].TT.Year())
	assert.True(t, rows[1].TT.Equal(rows[0].TT), "%v %v", rows[1].TT, rows[0].TT)
}

// One column reads JSON types one after the other: a typed path can be an Enum,
// and a type can name paths to skip.
func TestJSONReadTypes(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON type")
	for _, tc := range []struct {
		types []string
		want  string
	}{
		{[]string{"JSON", "JSON(a Int64)"}, `{"a":"1","b":"x"}`},
		{[]string{"JSON(b Enum8('x' = 1, 'y' = 2), max_dynamic_paths=3)", "JSON(b Enum8('x' = 1, 'y' = 2))"}, `{"a":"1","b":"x"}`},
		{[]string{"JSON(`SKIP` String, b String)"}, `{"SKIP":"","a":"1","b":"x"}`},
		{[]string{"JSON(b LowCardinality(String), SKIP REGEXP 'a, b[(]c')"}, `{"a":"1","b":"x"}`},
		{[]string{"JSON(SKIP b, SKIP REGEXP 'z.*')"}, `{"a":"1"}`},
	} {
		col := column.NewJSON()
		for _, typ := range tc.types {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			stmt, err := conn.SelectWithOption(ctx, fmt.Sprintf(`SELECT '{"a":1,"b":"x"}'::%s AS j`, typ), o, col)
			require.NoError(t, err, typ)
			for stmt.Next() {
				assert.JSONEq(t, tc.want, string(col.ToJSON(0, false, nil)), typ)
			}
			require.NoError(t, stmt.Err(), typ)
			cancel()
		}
	}

	// A type that is refused stays refused.
	col := column.NewJSON()
	for range 2 {
		require.Error(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte("JSON(a Int64, b Nullable(JSON))")}))
	}
}

// A value of a type that cannot be sent is an error, not a NULL.
func TestJSONAppendUnsupportedValue(t *testing.T) {
	t.Parallel()
	j := column.NewJSON()
	require.NoError(t, j.AppendAny(map[string]any{"a": int64(1)}))
	require.Error(t, j.AppendAny(map[string]any{"a": int64(2), "t": time.Now()}))
	assert.Equal(t, 1, j.NumRow())
	require.NoError(t, j.ValidateInsert())

	j.Append(map[string]any{"t": time.Now()})
	require.Error(t, j.ValidateInsert())
	j.Reset()
	require.NoError(t, j.ValidateInsert())

	// Strings and objects do not mix.
	j = column.NewJSON()
	require.NoError(t, j.AppendAny(`{"a":1}`))
	require.Error(t, j.AppendAny(map[string]any{"a": int64(1)}))
	assert.Equal(t, 1, j.NumRow())

	j.Reset()
	require.NoError(t, j.AppendAny(map[string]any{"a": 1}))
	j.Reset()
	require.NoError(t, j.AppendAny("{}"))

	d := column.NewDynamic()
	d.Append(time.Now())
	require.Error(t, d.ValidateInsert())
	d.Reset()
	require.NoError(t, d.ValidateInsert())
}

// A JSON with typed paths in a Dynamic is sent with its whole type.
func TestJSONTypedInDynamicInsert(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 24, 8, "JSON object insert")
	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_json_typed_dynamic"))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE test_json_typed_dynamic (d Dynamic, n UInt8) Engine=Memory", o))
	j := column.NewJSON()
	require.NoError(t, j.SetColumnHeader(column.ColumnHeader{ChType: []byte("JSON(a UInt8)")}))
	d, n := column.NewDynamic(j), column.New[uint8]()
	for i := range 3 {
		require.NoError(t, d.AppendAny(map[string]any{"a": uint8(i), "b": "x"}))
		n.Append(uint8(i + 10))
	}
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO test_json_typed_dynamic (d, n) VALUES", o, d, n))
	assert.Equal(t, []string{
		`JSON(a UInt8) {"a":0,"b":"x"} 10`, `JSON(a UInt8) {"a":1,"b":"x"} 11`, `JSON(a UInt8) {"a":2,"b":"x"} 12`,
	}, selectStrings(t, conn, o,
		"SELECT assumeNotNull(concat(dynamicType(d), ' ', toJSONString(d), ' ', toString(n))) FROM test_json_typed_dynamic ORDER BY n"))
}

// The server lists Date before DateTime64 in a Variant: a time keeps its time
// of day all the same.
func TestVariantTimeInsert(t *testing.T) {
	t.Parallel()
	conn, _ := jsonTestConn(t)
	ctx := context.Background()
	o := &chconn.QueryOptions{Settings: chconn.Settings{
		{Name: "allow_experimental_variant_type", Value: "1"}, {Name: "allow_suspicious_variant_types", Value: "1"},
	}}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_variant_time"))
	require.NoError(t, conn.ExecWithOption(ctx,
		"CREATE TABLE test_variant_time (v Variant(DateTime64(3, 'UTC'), Date, String)) Engine=Memory", o))
	stmt, err := conn.InsertStreamWithOption(ctx, "INSERT INTO test_variant_time (v) VALUES", o)
	require.NoError(t, err)
	defer stmt.Close()
	require.NoError(t, stmt.Append(time.Date(2020, 1, 2, 5, 6, 7, 123e6, time.UTC)))
	require.NoError(t, stmt.Flush(ctx))
	assert.Equal(t, []string{"DateTime64(3, 'UTC') 2020-01-02 05:06:07.123"}, selectStrings(t, conn, o,
		"SELECT concat(toString(variantType(v)), ' ', assumeNotNull(toString(v))) FROM test_variant_time"))
}
