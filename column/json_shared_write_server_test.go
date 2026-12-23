package column_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// sharedWriteRow is row i of a JSON column: paths in every row, in some, and
// below another, of the types the server infers from their text.
func sharedWriteRow(i int) map[string]any {
	r := map[string]any{"id": int64(i), "k" + strconv.Itoa(i%7): int64(-i)}
	if i%2 == 0 {
		r["s"] = []string{"x", "y\"q\\", "é"}[i%3]
	}
	if i%3 == 0 {
		r["o"] = map[string]any{"f": float64(i) + 0.5, "b": i%2 == 1}
	}
	if i%5 == 0 {
		n := int64(i)
		r["arr"] = []*int64{&n, nil}
	}
	return r
}

func requireSaneMemory(t *testing.T, conn chconn.Conn) {
	t.Helper()
	got := selectStrings(t, conn, nil, "SELECT toString(value) FROM system.metrics WHERE metric = 'MemoryTracking'")
	require.Len(t, got, 1)
	n, err := strconv.ParseInt(got[0], 10, 64)
	require.NoError(t, err)
	require.Less(t, n, int64(16<<30), "bytes of memory the server tracks")
}

// Several blocks with more paths than max_dynamic_paths hold what the server
// makes of the same JSON text.
func TestJSONInsertPastMaxDynamicPaths(t *testing.T) {
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 24, 8, "JSON object insert")
	ctx := context.Background()
	const blocks, rows = 3, 40
	exec := func(sql string) {
		t.Helper()
		require.NoError(t, conn.ExecWithOption(ctx, sql, o), sql)
	}
	drop := func() {
		for _, name := range []string{"ours", "ref", "text"} {
			exec("DROP TABLE IF EXISTS test_json_past_" + name)
		}
	}
	for _, engine := range []string{"Memory", "MergeTree ORDER BY id"} {
		for _, limit := range []int{0, 1, 3, 1024} {
			typ := "JSON"
			if limit != 1024 {
				typ = fmt.Sprintf("JSON(max_dynamic_paths=%d)", limit)
			}
			t.Run(engine+" "+typ, func(t *testing.T) {
				drop()
				for _, name := range []string{"ours", "ref"} {
					exec(fmt.Sprintf(`CREATE TABLE test_json_past_%s (id UInt32, j %[2]s,
						a Array(%[2]s), m Map(String, %[2]s), t Tuple(x %[2]s)) ENGINE = %[3]s`,
						name, typ, engine))
				}
				exec("CREATE TABLE test_json_past_text (id UInt32, s String, s2 String) ENGINE = Memory")

				id, j, inArray, inMap, inTuple := column.New[uint32](), column.NewJSON(), column.NewJSON(), column.NewJSON(), column.NewJSON()
				a := inArray.Array()
				keys := column.NewString()
				m := column.NewMapBase(keys, inMap)
				tuple := column.NewTuple(inTuple)
				stmt, err := conn.InsertStreamWithOption(ctx, "INSERT INTO test_json_past_ours (id, j, a, m, t) VALUES", o)
				require.NoError(t, err)
				defer stmt.Close()
				textID, s, s2 := column.New[uint32](), column.NewString(), column.NewString()
				for block := range blocks {
					for i := block * rows; i < (block+1)*rows; i++ {
						r, r2 := sharedWriteRow(i), sharedWriteRow(i+1000)
						id.Append(uint32(i))
						j.Append(r)
						inArray.AppendMulti(r, r2)
						a.AppendLen(2)
						keys.Append("k")
						inMap.Append(r)
						m.AppendLen(1)
						inTuple.Append(r2)

						textID.Append(uint32(i))
						for col, row := range map[*column.String]map[string]any{s: r, s2: r2} {
							b, err := json.Marshal(row)
							require.NoError(t, err)
							col.Append(string(b))
						}
					}
					require.NoError(t, stmt.Write(ctx, id, j, a, m, tuple))
					for _, col := range []column.ColumnCore{id, j, a, m, tuple} {
						col.Reset()
					}
				}
				require.NoError(t, stmt.Flush(ctx))

				require.NoError(t, conn.Insert(ctx, "INSERT INTO test_json_past_text (id, s, s2) VALUES", textID, s, s2))
				exec(fmt.Sprintf(`INSERT INTO test_json_past_ref
					SELECT id, s::%[1]s, [s::%[1]s, s2::%[1]s], map('k', s::%[1]s), tuple(s2::%[1]s) FROM test_json_past_text`, typ))
				if strings.HasPrefix(engine, "MergeTree") {
					exec("OPTIMIZE TABLE test_json_past_ours FINAL")
					exec("OPTIMIZE TABLE test_json_past_ref FINAL")
				}
				view := func(name string) []string {
					return selectStrings(t, conn, o, `SELECT concat(toString(id), ' ', toJSONString(j), ' ', toJSONString(a), ' ',
						toJSONString(m), ' ', toJSONString(t), ' ',
						toString(JSONAllPathsWithTypes(j)), ' ', toString(JSONAllPathsWithTypes(a[2])), ' ',
						toString(JSONAllPathsWithTypes(m['k'])), ' ', toString(JSONAllPathsWithTypes(t.x)), ' ',
						toString(arraySort(arrayConcat(JSONDynamicPaths(j), JSONSharedDataPaths(j)))))
						FROM test_json_past_`+name+` ORDER BY id`)
				}
				ours := view("ours")
				require.Len(t, ours, blocks*rows)
				assert.Equal(t, view("ref"), ours)
				most := selectStrings(t, conn, o, "SELECT toString(max(length(JSONDynamicPaths(j)))) FROM test_json_past_ours")
				n, err := strconv.Atoi(most[0])
				require.NoError(t, err)
				assert.LessOrEqual(t, n, limit)
				requireSaneMemory(t, conn)
			})
		}
	}
	drop()
	requireSaneMemory(t, conn)
}

// Without max_dynamic_paths in the type, a block has 1024 dynamic paths.
func TestJSONInsertPastDefaultMaxDynamicPaths(t *testing.T) {
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 24, 8, "JSON object insert")
	ctx := context.Background()
	for _, engine := range []string{"Memory", "MergeTree ORDER BY tuple()"} {
		t.Run(engine, func(t *testing.T) {
			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_json_past_default"))
			require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE test_json_past_default (j JSON) ENGINE = "+engine, o))
			stmt, err := conn.InsertStreamWithOption(ctx, "INSERT INTO test_json_past_default (j) VALUES", o)
			require.NoError(t, err)
			defer stmt.Close()
			j := column.NewJSON()
			var want []string
			for block := range 3 {
				row := map[string]any{"block": int64(block)}
				for i := range 1500 {
					row[fmt.Sprintf("p%d_%04d", block, i)] = int64(i)
				}
				j.Append(row)
				b, err := json.Marshal(row)
				require.NoError(t, err)
				want = append(want, string(b))
				require.NoError(t, stmt.Write(ctx, j))
				j.Reset()
			}
			require.NoError(t, stmt.Flush(ctx))
			assert.Equal(t, want, selectStrings(t, conn, o, `SELECT toJSONString(j) FROM test_json_past_default
			ORDER BY j.block::Int64 SETTINGS output_format_json_quote_64bit_integers=0`))
			assert.Equal(t, []string{"1501"}, selectStrings(t, conn, o, `SELECT DISTINCT toString(length(JSONAllPathsWithTypes(j)))
			FROM test_json_past_default WHERE arrayAll(x -> x = 'Int64', mapValues(JSONAllPathsWithTypes(j)))`))
			requireSaneMemory(t, conn)
		})
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE test_json_past_default"))
}

// Rows appended to a block with shared data go in with it, as often as it is
// inserted, and the server finds a path that both have in every row.
func TestJSONInsertAppendAfterShared(t *testing.T) {
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON object insert")
	ctx := context.Background()
	for _, engine := range []string{"Memory", "MergeTree ORDER BY tuple()"} {
		t.Run(engine, func(t *testing.T) {
			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_json_append_shared"))
			require.NoError(t, conn.Exec(ctx, "CREATE TABLE test_json_append_shared (j JSON(max_dynamic_paths=1)) ENGINE = "+engine))
			col := column.NewJSON()
			stmt, err := conn.SelectWithOption(ctx, `SELECT '{"a":1,"b":"x","d":"2024-01-02"}'::JSON(max_dynamic_paths=1) AS j`, o, col)
			require.NoError(t, err)
			require.True(t, stmt.Next(), stmt.Err())
			require.False(t, stmt.Next())
			require.NoError(t, stmt.Err())
			require.NoError(t, col.AppendAny(map[string]any{"a": int64(2), "b": "y", "c": 1.5}))
			ins, err := conn.InsertStreamWithOption(ctx, "INSERT INTO test_json_append_shared (j) VALUES", o)
			require.NoError(t, err)
			defer ins.Close()
			for range 2 {
				require.NoError(t, ins.Write(ctx, col))
			}
			require.NoError(t, ins.Flush(ctx))
			assert.Equal(t, []string{"4"}, selectStrings(t, conn, o, "SELECT toString(count()) FROM test_json_append_shared"))
			assert.Equal(t, []string{`{"a":1,"b":"x","d":"2024-01-02"} x`, `{"a":2,"b":"y","c":1.5} y`},
				selectStrings(t, conn, o, `SELECT DISTINCT concat(toJSONString(j), ' ', toString(j.b)) AS s FROM test_json_append_shared ORDER BY s
				SETTINGS output_format_json_quote_64bit_integers=0`))
			requireSaneMemory(t, conn)
		})
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE test_json_append_shared"))
}
