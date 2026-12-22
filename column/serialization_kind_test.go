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
)

// A server of 25.10 or later repeats the rows of an ARRAY JOIN or a JOIN in the
// Replicated serialization, for a client that announces revision 54482.
func TestRepeatedRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()

	for name, query := range map[string]string{
		"arrayJoin": `SELECT number AS k, concat('value-', toString(number)) AS s, arrayJoin(range(4)) AS a FROM numbers(3)`,
		"join": `SELECT l.k AS k, s, a FROM (SELECT number AS k, concat('value-', toString(number)) AS s FROM numbers(3)) AS l
			JOIN (SELECT intDiv(number, 4) AS k, toUInt8(number % 4) AS a FROM numbers(12)) AS r ON l.k = r.k`,
	} {
		t.Run(name, func(t *testing.T) {
			k, s, a := column.New[uint64](), column.NewString(), column.New[uint8]()
			stmt, err := conn.Select(ctx, query, k, s, a)
			require.NoError(t, err)
			rows := 0
			for stmt.Next() {
				for i := range k.NumRow() {
					assert.Equal(t, fmt.Sprintf("value-%d", k.Row(i)), s.Row(i))
					assert.Less(t, a.Row(i), uint8(4))
				}
				rows += k.NumRow()
			}
			require.NoError(t, stmt.Err())
			assert.Equal(t, 12, rows)
		})
	}
}

// The elements of a Tuple are Sparse or not each on its own.
func TestSparseTuple(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()

	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_sparse_tuple`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_sparse_tuple (
			k UInt64,
			t Tuple(a UInt64, b String, full UInt64, n Tuple(c Int32, d String)),
			p Point
		) ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1`))
	defer conn.Exec(context.Background(), `DROP TABLE test_sparse_tuple`)
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_sparse_tuple
		SELECT number, (if(number % 100 = 7, number, 0), if(number % 100 = 8, toString(number), ''), number + 1,
			(if(number % 100 = 9, number, 0), if(number % 100 = 10, toString(number), ''))),
			(if(number % 100 = 11, number, 0), number) FROM numbers(1000)`))

	k, a, b, full := column.New[uint64](), column.New[uint64](), column.NewString(), column.New[uint64]()
	c, d := column.New[int32](), column.NewString()
	x, y := column.New[float64](), column.New[float64]()
	stmt, err := conn.Select(ctx, `SELECT k, t, p FROM test_sparse_tuple ORDER BY k`,
		k, column.NewTuple(a, b, full, column.NewTuple(c, d)), column.NewTuple(x, y))
	require.NoError(t, err)
	at := func(row, rem uint64) uint64 {
		if row%100 == rem {
			return row
		}
		return 0
	}
	str := func(v uint64) string {
		if v == 0 {
			return ""
		}
		return fmt.Sprint(v)
	}
	var row uint64
	for stmt.Next() {
		for i := range k.NumRow() {
			require.Equal(t, row, k.Row(i))
			require.Equal(t, at(row, 7), a.Row(i))
			require.Equal(t, str(at(row, 8)), b.Row(i))
			require.Equal(t, row+1, full.Row(i))
			require.Equal(t, int32(at(row, 9)), c.Row(i))
			require.Equal(t, str(at(row, 10)), d.Row(i))
			require.Equal(t, float64(at(row, 11)), x.Row(i))
			require.Equal(t, float64(row), y.Row(i))
			row++
		}
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, uint64(1000), row)
}

func TestSparseNullable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()

	var supported uint64
	require.NoError(t, conn.QueryRow(ctx,
		`SELECT count() FROM system.merge_tree_settings WHERE name = 'nullable_serialization_version'`).Scan(&supported))
	if supported == 0 {
		t.Skip("the server has no sparse Nullable columns")
	}
	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_sparse_nullable`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_sparse_nullable (k UInt64, n Nullable(UInt64), s Nullable(String))
		ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1,
		serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse'`))
	defer conn.Exec(context.Background(), `DROP TABLE test_sparse_nullable`)
	require.NoError(t, conn.Exec(ctx, `INSERT INTO test_sparse_nullable
		SELECT number, if(number % 100 = 7, number, NULL), if(number % 100 = 8, toString(number), NULL) FROM numbers(1000)`))

	k, n, s := column.New[uint64](), column.New[uint64]().Nullable(), column.NewString().Nullable()
	stmt, err := conn.Select(ctx, `SELECT k, n, s FROM test_sparse_nullable ORDER BY k`, k, n, s)
	require.NoError(t, err)
	var row uint64
	for stmt.Next() {
		for i := range k.NumRow() {
			require.Equal(t, row, k.Row(i))
			require.Equal(t, row%100 != 7, n.RowIsNil(i))
			require.Equal(t, row%100 != 8, s.RowIsNil(i))
			if row%100 == 7 {
				require.Equal(t, row, n.Row(i))
			}
			if row%100 == 8 {
				require.Equal(t, fmt.Sprint(row), s.Row(i))
			}
			row++
		}
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, uint64(1000), row)
}
