package format_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/format"
)

// jsonReads are the exports, with what turns the output of one into a JSON array.
var jsonReads = map[string]struct {
	read func(*format.JSON, chconn.SelectStmt) error
	join string
}{
	"Read":        {(*format.JSON).Read, ""},
	"ReadCompact": {(*format.JSON).ReadCompact, ""},
	"ReadEachRow": {(*format.JSON).ReadEachRow, ","},
}

func jsonConn(t *testing.T) chconn.Conn {
	t.Helper()
	conn, err := chconn.Connect(context.Background(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

// A query that fails after some rows is an error: the output is cut off.
func TestJSONQueryError(t *testing.T) {
	for name, tt := range jsonReads {
		t.Run(name, func(t *testing.T) {
			rows := 0
			exporter := format.NewJSON(1, func([]byte, []column.ColumnCore) { rows++ })
			stmt, err := jsonConn(t).Select(context.Background(),
				"SELECT number, throwIf(number = 50, 'stop here') FROM numbers(100) SETTINGS max_block_size = 10, max_threads = 1")
			if err == nil {
				err = tt.read(exporter, stmt)
				require.NotZero(t, rows)
			}
			require.ErrorContains(t, err, "stop here")
		})
	}
}

// The name of a column is a JSON string.
func TestJSONColumnName(t *testing.T) {
	const name = "a \"b\" \\ \n c"
	for _, read := range []string{"Read", "ReadEachRow"} {
		t.Run(read, func(t *testing.T) {
			var out []string
			exporter := format.NewJSON(1000, func(b []byte, _ []column.ColumnCore) { out = append(out, string(b)) })
			stmt, err := jsonConn(t).Select(context.Background(), "SELECT toInt32(7) AS `a \"b\" \\\\ \\n c` FROM numbers(2)")
			require.NoError(t, err)
			require.NoError(t, jsonReads[read].read(exporter, stmt))
			var got []map[string]int
			text := "[" + strings.Join(out, jsonReads[read].join) + "]"
			require.NoError(t, json.Unmarshal([]byte(text), &got), text)
			require.Equal(t, []map[string]int{{name: 7}, {name: 7}}, got)
		})
	}
}

// Without a number of rows, the output is given once for each block.
func TestJSONNoFlushEvery(t *testing.T) {
	for _, flushEvery := range []int{0, -1} {
		var out []string
		exporter := format.NewJSON(flushEvery, func(b []byte, _ []column.ColumnCore) { out = append(out, string(b)) })
		for _, read := range []func(chconn.SelectStmt) error{exporter.Read, exporter.ReadCompact} {
			out = nil
			stmt, err := jsonConn(t).Select(context.Background(), "SELECT toInt32(number) AS n FROM numbers(3)")
			require.NoError(t, err)
			require.NoError(t, read(stmt))
			require.Len(t, out, 1)
		}
	}
}
