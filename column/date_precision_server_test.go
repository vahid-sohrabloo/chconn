package column_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// The server has the time that was appended, or the insert is refused.
func TestDateTime64PrecisionOfTheServer(t *testing.T) {
	ctx := context.Background()
	connect := func() chconn.Conn {
		conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	conn := connect()
	require.NoError(t, conn.Exec(ctx, `DROP TABLE IF EXISTS test_date_precision`))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_date_precision (d DateTime64(3)) Engine=Memory`))
	defer func() { require.NoError(t, conn.Exec(ctx, `DROP TABLE test_date_precision`)) }()

	v := time.UnixMilli(1234).UTC()
	const insert = `INSERT INTO test_date_precision (d) VALUES`
	wrong := column.NewDate[types.DateTime64]()
	wrong.Append(v)
	require.ErrorContains(t, connect().Insert(ctx, insert, wrong), "SetPrecision(3)")

	right := column.NewDate[types.DateTime64]().SetPrecision(3)
	right.Append(v)
	require.NoError(t, conn.Insert(ctx, insert, right))

	// The first Write says the type.
	stream, err := conn.InsertStream(ctx, insert)
	require.NoError(t, err)
	col := column.NewDate[types.DateTime64]()
	for range 3 {
		require.NoError(t, stream.Write(ctx, col))
		col.Reset()
		col.Append(v)
	}
	require.NoError(t, stream.Flush(ctx))

	read := column.NewDate[types.DateTime64]().SetLocation(time.UTC)
	var got []time.Time
	stmt, err := conn.Select(ctx, `SELECT d FROM test_date_precision`, read)
	require.NoError(t, err)
	for stmt.Next() {
		got = read.Read(got)
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, []time.Time{v, v, v}, got)
}
