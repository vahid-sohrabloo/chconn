package column_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// The server reads the zero fields of a struct as those of the same JSON text.
func TestJSONZeroFieldsOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 8, "JSON insert")
	const table = "test_json_zero_fields"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (d JSON) ENGINE=Memory", o))
	col := column.NewJSON()
	require.NoError(t, col.AppendAny(struct {
		Count int64  `json:"count"`
		Name  string `json:"name"`
		OK    bool   `json:"ok"`
		Note  string `json:"note,omitempty"`
		In    struct {
			N int64 `json:"n"`
		} `json:"in"`
	}{}))
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, col))
	const read = "SELECT concat(toString(d), toString(JSONAllPathsWithTypes(d)), toString(d.count), toString(isNull(d.note))) FROM "
	const text = `(SELECT '{"count":0,"name":"","ok":false,"in":{"n":0}}'::JSON AS d)`
	require.Equal(t, selectStrings(t, conn, o, read+text), selectStrings(t, conn, o, read+table))
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}
