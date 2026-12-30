package format_test

import (
	"context"
	"encoding/json"
	"errors"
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

// failingStmt gives one block of two rows and then the error of the query.
type failingStmt struct {
	chconn.SelectStmt
	col  *column.Base[int32]
	read bool
}

var errStop = errors.New("stop here")

func (s *failingStmt) Next() bool {
	first := !s.read
	s.read = true
	return first
}

func (s *failingStmt) Columns() []column.ColumnCore { return []column.ColumnCore{s.col} }
func (s *failingStmt) RowsInBlock() int             { return s.col.NumRow() }
func (s *failingStmt) Err() error                   { return errStop }

// A query that fails after some rows is an error: the output is cut off.
func TestJSONQueryError(t *testing.T) {
	for name, tt := range jsonReads {
		t.Run(name, func(t *testing.T) {
			rows := 0
			exporter := format.NewJSON(1, func([]byte, []column.ColumnCore) { rows++ })
			stmt := &failingStmt{col: column.New[int32]()}
			stmt.col.AppendMulti(1, 2)
			require.ErrorIs(t, tt.read(exporter, stmt), errStop)
			require.Equal(t, 2, rows)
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
	var out []string
	exporter := format.NewJSON(0, func(b []byte, _ []column.ColumnCore) { out = append(out, string(b)) })
	for _, read := range []func(chconn.SelectStmt) error{exporter.Read, exporter.ReadCompact} {
		out = nil
		stmt, err := jsonConn(t).Select(context.Background(), "SELECT toInt32(number) AS n FROM numbers(3)")
		require.NoError(t, err)
		require.NoError(t, read(stmt))
		require.Len(t, out, 1)
	}
}
