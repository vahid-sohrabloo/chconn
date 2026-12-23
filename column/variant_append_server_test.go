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

// The server must see the rows AppendAny gave to a Tuple and a FixedString.
func TestVariantAppendAnyInsert(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Variant type")
	o := &chconn.QueryOptions{Settings: variantSettings(conn.ServerInfo())}

	const table = "test_variant_append_any"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+
		" (v Variant(FixedString(3), Int64, Tuple(UInt8, String))) ENGINE=Memory", o))
	t.Cleanup(func() { _ = conn.Exec(ctx, "DROP TABLE "+table) })

	v := column.NewVariant(column.NewFixedString(3), column.New[int64](), column.NewTuple(column.New[uint8](), column.NewString()))
	v.AppendMulti([]any{uint8(1), "x"}, "ab", nil, int64(5), []any{uint8(2), "y"}, "abc")
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, v))

	names, texts := column.NewString(), column.NewString()
	stmt, err := conn.SelectWithOption(ctx, `SELECT toString(variantType(v)), multiIf(v IS NULL, 'NULL',
		variantType(v) = 'FixedString(3)', ifNull(hex(variantElement(v, 'FixedString(3)')), ''), toString(v)) FROM `+table, o, names, texts)
	require.NoError(t, err)
	defer stmt.Close()
	var got [][2]string
	for stmt.Next() {
		for i := range names.NumRow() {
			got = append(got, [2]string{names.Row(i), texts.Row(i)})
		}
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, [][2]string{
		{"Tuple(UInt8, String)", "(1,'x')"}, {"FixedString(3)", "616200"}, {"None", "NULL"},
		{"Int64", "5"}, {"Tuple(UInt8, String)", "(2,'y')"}, {"FixedString(3)", "616263"},
	}, got)
}
