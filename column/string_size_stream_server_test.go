package column_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/format"
)

// httpQuery returns what the server answers to query over HTTP, where it
// writes Native data as for revision 0: full columns, each String value with
// its length in front.
func httpQuery(t *testing.T, query string) []byte {
	t.Helper()
	url := os.Getenv("CHX_TEST_HTTP_CONN_STRING")
	if url == "" {
		url = "http://localhost:8123"
	}
	resp, err := http.Post(url, "text/plain", strings.NewReader(query))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	return body
}

// requireSameAsHTTP reads query over the connection, in the layout and the
// serialization kinds it negotiated, writes what it read as a Native file and
// checks the file is what the server writes for the same query over HTTP.
func requireSameAsHTTP(ctx context.Context, t *testing.T, conn chconn.Conn, query string) {
	t.Helper()
	stmt, err := conn.Select(ctx, query)
	require.NoError(t, err)
	var got bytes.Buffer
	w := format.NewNativeWriter(&got)
	blocks := 0
	for stmt.Next() {
		require.NoError(t, w.WriteBlock(stmt.Columns()...))
		blocks++
	}
	require.NoError(t, stmt.Err())
	stmt.Close()
	require.NotZero(t, blocks)
	want := httpQuery(t, query+" FORMAT Native")
	if bytes.Equal(want, got.Bytes()) {
		return
	}
	// The dictionary of a LowCardinality column can differ, in order or in
	// values no row uses: compare its rows, and the bytes of the others.
	wantBlocks, gotBlocks := readNativeBlocks(t, want), readNativeBlocks(t, got.Bytes())
	require.Len(t, gotBlocks, len(wantBlocks), query)
	for b, wantCols := range wantBlocks {
		for i, wantCol := range wantCols {
			gotCol := gotBlocks[b][i]
			name := string(wantCol.Name())
			if !strings.Contains(string(wantCol.Type()), "LowCardinality") {
				var wantData, gotData bytes.Buffer
				_, err := wantCol.WriteTo(&wantData)
				require.NoError(t, err)
				_, err = gotCol.WriteTo(&gotData)
				require.NoError(t, err)
				require.True(t, bytes.Equal(wantData.Bytes(), gotData.Bytes()), "%s: column %s differs", query, name)
				continue
			}
			require.Equal(t, wantCol.NumRow(), gotCol.NumRow(), name)
			for row := range wantCol.NumRow() {
				require.Equal(t, string(wantCol.ToJSON(row, false, nil)), string(gotCol.ToJSON(row, false, nil)),
					"%s: column %s row %d", query, name, row)
			}
		}
	}
}

func readNativeBlocks(t *testing.T, data []byte) [][]column.ColumnCore {
	t.Helper()
	var blocks [][]column.ColumnCore
	r := bytes.NewReader(data)
	for r.Len() > 0 {
		cols, err := format.NewNativeReader().ReadBlock(r, nil)
		require.NoError(t, err)
		blocks = append(blocks, cols)
	}
	return blocks
}

func serverQueryConn(t *testing.T) (context.Context, chconn.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return ctx, conn
}

type stringShape struct{ name, chType, expr string }

// The expressions of the String shapes the tests read and insert, of number.
var stringShapes = []stringShape{
	{"s", "String", "repeat(toString(number), number % 4)"},
	{"a", "Array(String)", "[toString(number), '', repeat('é', number % 3)]"},
	{"aa", "Array(Array(String))", "[[toString(number)], [], ['x', '']]"},
	{"n", "Nullable(String)", "if(number % 3 = 0, NULL, toString(number))"},
	{"an", "Array(Nullable(String))", "[if(number % 2 = 0, NULL, 'y'), toString(number)]"},
	{"m", "Map(String, String)", "map(toString(number), repeat('v', number % 5), '', '')"},
	{"ma", "Map(String, Array(String))", "map(toString(number), [toString(number), ''])"},
	{"t", "Tuple(String, UInt64, Array(String))", "tuple(toString(number), number, [toString(number)])"},
	{"lc", "LowCardinality(String)", "toString(number % 7)"},
	{"lcn", "LowCardinality(Nullable(String))", "if(number % 5 = 0, NULL, toString(number % 7))"},
	{"alc", "Array(LowCardinality(String))", "[toString(number % 3), toString(number)]"},
	{"mlc", "Map(LowCardinality(String), String)", "map(toString(number % 3), toString(number))"},
	{"v", "Variant(String, UInt64)", `if(number % 3 = 0, NULL,
		if(number % 3 = 1, toString(number)::Variant(String, UInt64), number::Variant(String, UInt64)))`},
	{"fs", "FixedString(4)", "toFixedString(toString(number % 1000), 4)"},
}

// shapesOf returns the String shapes the server supports.
func shapesOf(conn chconn.Conn) []stringShape {
	if chVersionAtLeast(conn.ServerInfo(), 25, 3) {
		return stringShapes
	}
	return slices.DeleteFunc(slices.Clone(stringShapes), func(s stringShape) bool {
		return strings.HasPrefix(s.chType, "Variant")
	})
}

func shapesSelect(conn chconn.Conn, rows int) string {
	shapes := shapesOf(conn)
	exprs := make([]string, 0, len(shapes))
	for _, s := range shapes {
		exprs = append(exprs, fmt.Sprintf("CAST(%s AS %s) AS %s", s.expr, s.chType, s.name))
	}
	return fmt.Sprintf("SELECT number AS k, %s FROM numbers(%d)", strings.Join(exprs, ", "), rows)
}

// Each String shape reads as the server holds it.
func TestStringShapesRead(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	requireSameAsHTTP(ctx, t, conn, shapesSelect(conn, 1000)+" SETTINGS max_block_size = 100000")
	// Nested String columns of no rows.
	requireSameAsHTTP(ctx, t, conn, `SELECT []::Array(String) AS a, map()::Map(String, String) AS m,
		[]::Array(LowCardinality(String)) AS alc FROM numbers(3)`)
}

// Rows an ARRAY JOIN or a JOIN repeats come Replicated from revision 54482.
func TestStringShapesReplicated(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	for _, query := range []string{
		shapesSelect(conn, 300) + " ARRAY JOIN range(number % 4) AS j SETTINGS max_block_size = 100000, max_threads = 1",
		`SELECT l.*, r.j FROM (` + shapesSelect(conn, 300) + `) AS l
			JOIN (SELECT intDiv(number, 4) AS k, number % 4 AS j FROM numbers(1200)) AS r ON l.k = r.k
			ORDER BY l.k, r.j SETTINGS max_block_size = 100000, max_threads = 1, join_algorithm = 'hash'`,
	} {
		requireSameAsHTTP(ctx, t, conn, query)
	}
}

// Sparse columns of a MergeTree table, on their own and repeated by an ARRAY
// JOIN, which makes them Sparse inside Replicated.
func TestStringShapesSparse(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	var nullableSparse uint64
	require.NoError(t, conn.QueryRow(ctx,
		`SELECT count() FROM system.merge_tree_settings WHERE name = 'nullable_serialization_version'`).Scan(&nullableSparse))
	settings := "ratio_of_defaults_for_sparse_serialization = 0.1"
	if nullableSparse > 0 {
		settings += ", serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse'"
	}
	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_string_sparse`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_string_sparse (
			k UInt64, u UInt64, s String, fs FixedString(3), n Nullable(String), nu Nullable(UInt64),
			t Tuple(a UInt64, b String, c Nullable(String))
		) ENGINE = MergeTree ORDER BY k SETTINGS `+settings))
	defer conn.Exec(context.Background(), `DROP TABLE test_string_sparse`)
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_string_sparse SELECT number,
			if(number % 50 = 1, number, 0), if(number % 50 = 2, toString(number), ''),
			if(number % 50 = 3, 'abc', ''), if(number % 50 = 4, toString(number), NULL),
			if(number % 50 = 5, number, NULL),
			(if(number % 50 = 6, number, 0), if(number % 50 = 7, toString(number), ''), if(number % 50 = 8, 'c', NULL))
		FROM numbers(2000)`))
	for _, query := range []string{
		`SELECT * FROM test_string_sparse ORDER BY k SETTINGS max_block_size = 100000, max_threads = 1`,
		`SELECT * FROM test_string_sparse ARRAY JOIN [1, 2] AS j ORDER BY k, j SETTINGS max_block_size = 100000, max_threads = 1`,
		`SELECT *, arrayJoin([1, 2]) AS j FROM test_string_sparse WHERE k < 500 SETTINGS max_block_size = 100000, max_threads = 1`,
	} {
		requireSameAsHTTP(ctx, t, conn, query)
	}
}

// Dynamic and JSON columns, with their shared variant and shared data, read
// as the server holds them.
func TestStringDynamicAndJSONRead(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Dynamic and JSON")
	for _, chType := range []string{"Dynamic", "Dynamic(max_types=0)", "Dynamic(max_types=1)"} {
		t.Run(chType, func(t *testing.T) {
			d := column.NewDynamic()
			want := column.NewString()
			stmt, err := conn.Select(ctx, fmt.Sprintf(`SELECT
					multiIf(number %% 4 = 0, toString(number)::%[1]s, number %% 4 = 1, number::%[1]s,
						number %% 4 = 2, NULL, [toString(number), '']::%[1]s) AS d,
					toString(d) AS want
				FROM numbers(200)`, chType), d, want)
			require.NoError(t, err)
			defer stmt.Close()
			rows := 0
			for stmt.Next() {
				for i := range want.NumRow() {
					got := d.Row(i)
					wantRow := want.Row(i)
					switch v := got.(type) {
					case nil:
						require.Empty(t, wantRow)
					case []string:
						require.Equal(t, wantRow, "['"+strings.Join(v, "','")+"']")
					case []any:
						// From the shared variant.
						require.Equal(t, wantRow, fmt.Sprintf("['%v','%v']", v...))
					default:
						require.Equal(t, wantRow, fmt.Sprint(v), "row %d", rows+i)
					}
				}
				rows += want.NumRow()
			}
			require.NoError(t, stmt.Err())
			require.Equal(t, 200, rows)
		})
	}

	// JSON shared data is not read into the values Scan gives: the Strings
	// after it, read right, show it was read whole.
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=1, t String)"} {
		t.Run(chType, func(t *testing.T) {
			stmt, err := conn.Select(ctx, fmt.Sprintf(`SELECT number AS k,
					concat('{"t":"', toString(number), '","a":"', repeat('x', number %% 3), '","b":{"c":"', toString(number * 2), '"}}')::%s AS j,
					toString(number) AS t, repeat('x', number %% 3) AS a, toString(number * 2) AS c
				FROM numbers(100) SETTINGS max_block_size = 30`, chType))
			require.NoError(t, err)
			defer stmt.Close()
			rows := 0
			for stmt.Next() {
				cols := stmt.Columns()
				k := cols[0].(*column.Base[uint64])
				j := cols[1].(*column.JSON)
				for i := range j.NumRow() {
					row := k.Row(i)
					want := map[string]string{"t": fmt.Sprint(row), "a": strings.Repeat("x", int(row%3)), "c": fmt.Sprint(row * 2)}
					require.Equal(t, uint64(rows+i), row)
					require.Equal(t, want["t"], cols[2].RowAny(i))
					require.Equal(t, want["a"], cols[3].RowAny(i))
					require.Equal(t, want["c"], cols[4].RowAny(i))
					var got map[string]any
					require.NoError(t, j.Scan(i, &got))
					if chType == "JSON" {
						require.Len(t, got, 3, "row %d: %v", row, got)
					}
					if strings.Contains(chType, "t String") {
						require.Contains(t, got, "t")
					}
					for path, v := range got {
						if path == "b" {
							path, v = "c", v.(map[string]any)["c"]
						}
						require.Equal(t, want[path], fmt.Sprint(v), "row %d path %s", row, path)
					}
				}
				rows += j.NumRow()
			}
			require.NoError(t, stmt.Err())
			require.Equal(t, 100, rows)
		})
	}
}

// Columns read from the server insert back, as read and after changes, and
// the server stores what it sent; columns built in Go store their values.
func TestStringShapesInsert(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	shapes := shapesOf(conn)
	columns := make([]string, 0, len(shapes))
	names := make([]string, 0, len(shapes))
	for _, s := range shapes {
		columns = append(columns, s.name+" "+s.chType)
		names = append(names, s.name)
	}
	for _, table := range []string{"test_string_shapes_want", "test_string_shapes_got"} {
		require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS `+table))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (k UInt64, %s) ENGINE = MergeTree ORDER BY k`,
			table, strings.Join(columns, ", "))))
		t.Cleanup(func() { conn.Exec(context.Background(), `DROP TABLE `+table) })
	}
	insertConn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer insertConn.Close()
	query := fmt.Sprintf("INSERT INTO test_string_shapes_got (k, %s) VALUES", strings.Join(names, ", "))

	compare := func() {
		t.Helper()
		for _, name := range append([]string{"k"}, names...) {
			q := fmt.Sprintf("SELECT count(), sum(cityHash64(k, toString(%s))) FROM %%s", name)
			var wantCount, gotCount, wantHash, gotHash uint64
			require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf(q, "test_string_shapes_want")).Scan(&wantCount, &wantHash))
			require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf(q, "test_string_shapes_got")).Scan(&gotCount, &gotHash))
			require.Equal(t, wantCount, gotCount, name)
			require.Equal(t, wantHash, gotHash, name)
		}
		require.NoError(t, conn.Exec(ctx, `TRUNCATE TABLE test_string_shapes_got`))
		require.NoError(t, conn.Exec(ctx, `TRUNCATE TABLE test_string_shapes_want`))
	}

	// Each block is inserted as read, on a second connection, so the same
	// columns read, insert, then read again.
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_string_shapes_want `+shapesSelect(conn, 3000)))
	stmt, err := conn.Select(ctx, shapesSelect(conn, 3000)+" SETTINGS max_block_size = 1000")
	require.NoError(t, err)
	blocks := 0
	for stmt.Next() {
		require.NoError(t, insertConn.Insert(ctx, query, stmt.Columns()...))
		blocks++
	}
	require.NoError(t, stmt.Err())
	stmt.Close()
	require.Greater(t, blocks, 1)
	compare()

	// The rows of a block read, some deleted, insert as the server holds them.
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_string_shapes_want `+shapesSelect(conn, 100)+` WHERE number % 10 != 3`))
	stmt, err = conn.Select(ctx, shapesSelect(conn, 100))
	require.NoError(t, err)
	for stmt.Next() {
		read := stmt.Columns()
		for _, c := range read {
			c.DeleteFunc(func(row int) bool { return row%10 == 3 })
		}
		require.NoError(t, insertConn.Insert(ctx, query, read...))
	}
	require.NoError(t, stmt.Err())
	stmt.Close()
	compare()

	// Columns built in Go, a block after a reset.
	k := column.New[uint64]()
	s := column.NewString()
	a := column.NewString().Array()
	n := column.NewString().Nullable()
	m := column.NewMap[string, string](column.NewString(), column.NewString())
	lc := column.NewString().LC()
	for block := range 3 {
		k.Reset()
		s.Reset()
		a.Reset()
		n.Reset()
		m.Reset()
		lc.Reset()
		for i := range 50 {
			row := uint64(block*50 + i)
			k.Append(row)
			s.Append(strings.Repeat("é", i%4))
			a.Append([]string{fmt.Sprint(row), ""})
			if i%3 == 0 {
				n.AppendNil()
			} else {
				n.Append(fmt.Sprint(row))
			}
			m.Append(map[string]string{fmt.Sprint(row): "v"})
			lc.Append(fmt.Sprint(i % 7))
		}
		require.NoError(t, insertConn.Insert(ctx, `INSERT INTO test_string_shapes_got (k, s, a, n, m, lc) VALUES`, k, s, a, n, m, lc))
	}
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_string_shapes_want (k, s, a, n, m, lc) SELECT number,
			repeat('é', number % 50 % 4), [toString(number), ''], if(number % 50 % 3 = 0, NULL, toString(number)),
			map(toString(number), 'v'), toString(number % 50 % 7)
		FROM numbers(150)`))
	compare()
}

// JSON inserts as strings, and as objects with their String paths.
func TestStringJSONInsert(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON")
	for _, table := range []string{"test_string_json_want", "test_string_json_got"} {
		require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS `+table))
		require.NoError(t, conn.Exec(ctx, `CREATE TABLE `+table+` (k UInt64, j JSON) ENGINE = MergeTree ORDER BY k`))
		t.Cleanup(func() { conn.Exec(context.Background(), `DROP TABLE `+table) })
	}
	k := column.New[uint64]()
	asStrings := column.NewJSON()
	asObjects := column.NewJSON()
	k.SetName([]byte("k"))
	asStrings.SetName([]byte("j"))
	asObjects.SetName([]byte("j"))
	for i := range 100 {
		k.Append(uint64(i))
		asStrings.Append(fmt.Sprintf(`{"s":"%d","e":%q}`, i, strings.Repeat("é", i%3)))
	}
	require.NoError(t, conn.Insert(ctx, `INSERT INTO test_string_json_got (k, j) VALUES`, k, asStrings))
	k.Reset()
	for i := range 100 {
		k.Append(uint64(100 + i))
		asObjects.Append(map[string]any{"s": fmt.Sprint(100 + i), "e": strings.Repeat("é", i%3)})
	}
	require.NoError(t, conn.Insert(ctx, `INSERT INTO test_string_json_got (k, j) VALUES`, k, asObjects))
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_string_json_want SELECT number,
			concat('{"s":"', toString(number), '","e":"', repeat('é', number % 100 % 3), '"}')::JSON FROM numbers(200)`))
	q := `SELECT count(), sum(cityHash64(k, toJSONString(j))) FROM `
	var wantCount, gotCount, wantHash, gotHash uint64
	require.NoError(t, conn.QueryRow(ctx, q+"test_string_json_want").Scan(&wantCount, &wantHash))
	require.NoError(t, conn.QueryRow(ctx, q+"test_string_json_got").Scan(&gotCount, &gotHash))
	require.Equal(t, uint64(200), gotCount)
	require.Equal(t, wantCount, gotCount)
	require.Equal(t, wantHash, gotHash)
}

// From revision 54484 the server sends Progress after an async insert; the
// connection reads it and stays usable.
func TestStringAsyncInsert(t *testing.T) {
	ctx, conn := serverQueryConn(t)
	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_string_async_insert`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_string_async_insert (k UInt64, s String) ENGINE = MergeTree ORDER BY k`))
	defer conn.Exec(context.Background(), `DROP TABLE test_string_async_insert`)
	k, s := column.New[uint64](), column.NewString()
	k.SetName([]byte("k"))
	s.SetName([]byte("s"))
	options := &chconn.QueryOptions{Settings: chconn.Settings{
		{Name: "async_insert", Value: "1"},
		{Name: "wait_for_async_insert", Value: "1"},
	}}
	for block := range 3 {
		for i := range 10 {
			k.Append(uint64(block*10 + i))
			s.Append(strings.Repeat("é", i))
		}
		require.NoError(t, conn.InsertWithOption(ctx, `INSERT INTO test_string_async_insert (k, s) VALUES`, options, k, s))
	}
	var count, length uint64
	require.NoError(t, conn.QueryRow(ctx, `SELECT count(), sum(length(s)) FROM test_string_async_insert`).Scan(&count, &length))
	require.Equal(t, uint64(30), count)
	require.Equal(t, uint64(3*2*45), length)
}
