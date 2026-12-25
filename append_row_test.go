package chconn

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// A row that a column refuses is in none of them, and the insert goes on.
func TestAppendRefusedRow(t *testing.T) {
	conn, err := Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.Exec(t.Context(), "DROP TABLE IF EXISTS test_append_refused_row"))
	require.NoError(t, conn.Exec(t.Context(), "CREATE TABLE test_append_refused_row (a UInt64, s String, b UInt64) ENGINE = Memory"))
	stmt, err := conn.InsertStream(t.Context(), "INSERT INTO test_append_refused_row VALUES")
	require.NoError(t, err)
	defer stmt.Close()
	require.NoError(t, stmt.Append(uint64(1), "one", uint64(1)))
	require.ErrorContains(t, stmt.Append(uint64(2), "two", struct{}{}), "index 2")
	require.NoError(t, stmt.Append(uint64(3), "three", uint64(3)))
	require.NoError(t, stmt.Flush(t.Context()))

	var rows []string
	require.NoError(t, conn.QueryRow(t.Context(),
		"SELECT groupArray(concat(toString(a), s, toString(b))) FROM (SELECT * FROM test_append_refused_row ORDER BY a)").Scan(&rows))
	require.Equal(t, []string{"1one1", "3three3"}, rows)
	require.NoError(t, conn.Exec(t.Context(), "DROP TABLE test_append_refused_row"))
}
