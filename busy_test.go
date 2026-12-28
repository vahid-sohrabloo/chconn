package chconn

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// A query whose context has ended already sends nothing, so the next one can use the Conn.
func TestConnUsableAfterCanceledContext(t *testing.T) {
	conn, err := Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	n := column.New[uint8]()
	n.Append(1)
	for name, run := range map[string]func(ctx context.Context) error{
		"Ping": conn.Ping,
		"Exec": func(ctx context.Context) error { return conn.Exec(ctx, "SELECT 1") },
		"Select": func(ctx context.Context) error {
			stmt, err := conn.Select(ctx, "SELECT 1", column.New[uint8]())
			if err != nil {
				stmt.Close() // does nothing
				return err
			}
			defer stmt.Close()
			for stmt.Next() {
			}
			return stmt.Err()
		},
		"Query": func(ctx context.Context) error {
			rows, err := conn.Query(ctx, "SELECT 1")
			if err != nil {
				return err
			}
			rows.Close()
			return rows.Err()
		},
		"Insert": func(ctx context.Context) error {
			return conn.Insert(ctx, "INSERT INTO FUNCTION null('n UInt8') VALUES", n)
		},
		"InsertStream": func(ctx context.Context) error {
			stmt, err := conn.InsertStream(ctx, "INSERT INTO FUNCTION null('n UInt8') VALUES")
			if err != nil {
				return err
			}
			return stmt.Flush(ctx)
		},
	} {
		require.ErrorIs(t, run(canceled), context.Canceled, name)
		require.NoError(t, run(t.Context()), name)
	}
}

// An INSERT that takes no data has ended when InsertStream returns.
func TestConnUsableAfterInsertStreamWithoutData(t *testing.T) {
	conn, err := Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt8') SELECT 1")
	require.NoError(t, err)
	require.NoError(t, conn.Exec(t.Context(), "SELECT 1"))
}
