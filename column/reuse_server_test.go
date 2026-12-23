package column_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// The same columns read many blocks, one that fails, and are then inserted.
func TestReuseColumnsOfTheServer(t *testing.T) {
	ctx := context.Background()
	connect := func() chconn.Conn {
		conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	conn := connect()
	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_reuse_columns`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_reuse_columns
		(n UInt64, s String, a Array(UInt64), m Map(String, UInt64)) Engine=Memory`))
	defer func() { require.NoError(t, conn.Exec(ctx, `DROP TABLE test_reuse_columns`)) }()

	n, s := column.New[uint64](), column.NewString()
	a, m := column.New[uint64]().Array(), column.NewMap(column.NewString(), column.New[uint64]())
	const from = ` AS n, toString(n) AS s, [n, n + 1] AS a, map(s, n) AS m FROM system.numbers `
	const blocks = ` SETTINGS max_block_size = 10, max_threads = 1`

	var numbers []uint64
	var texts []string
	var arrays [][]uint64
	var maps []map[string]uint64
	read := func(conn chconn.Conn, query string) error {
		numbers, texts, arrays, maps = nil, nil, nil, nil
		stmt, err := conn.Select(ctx, query, n, s, a, m)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for stmt.Next() {
			numbers, texts = n.Read(numbers), s.Read(texts)
			for row := range a.NumRow() {
				arrays, maps = append(arrays, a.Row(row)), append(maps, m.Row(row))
			}
		}
		return stmt.Err()
	}
	check := func(rows int) {
		t.Helper()
		require.Len(t, numbers, rows)
		require.Len(t, maps, rows)
		for i, number := range numbers {
			assert.Equal(t, uint64(i), number)
			require.Equal(t, map[string]uint64{texts[i]: number}, maps[i])
			require.Equal(t, []uint64{number, number + 1}, arrays[i])
		}
	}
	require.NoError(t, read(conn, `SELECT number`+from+`LIMIT 95`+blocks))
	check(95)
	require.Error(t, read(connect(), `SELECT number + throwIf(number = 55)`+from+`LIMIT 95`+blocks))
	check(len(numbers))
	require.NoError(t, read(conn, `SELECT number`+from+`LIMIT 8`+blocks))
	check(8)

	require.Equal(t, 8, n.NumRow(), "the columns hold the last block")
	require.NoError(t, conn.Insert(ctx, `INSERT INTO test_reuse_columns (n, s, a, m) VALUES`, n, s, a, m))
	require.NoError(t, read(conn, `SELECT n, s, a, m FROM test_reuse_columns ORDER BY n`))
	check(8)
}
