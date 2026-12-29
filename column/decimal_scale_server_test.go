package column_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func TestDecimalWithScaleOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 8, "JSON insert")
	const table = "test_decimal_with_scale"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+
		" (id Int64, d Dynamic, j JSON, s JSON(max_dynamic_paths=0)) ENGINE=MergeTree ORDER BY id", o))
	type row struct {
		P types.Decimal `json:"p"`
	}
	want := []types.Decimal{types.NewDecimal(123, 2), types.NewDecimal(-1235, 3)}
	id, d, j, s := column.New[int64](), column.NewDynamic(), column.NewJSON(), column.NewJSON()
	for i, v := range want {
		id.Append(int64(i))
		require.NoError(t, d.AppendAny(v))
		require.NoError(t, j.AppendAny(row{v}))
		require.NoError(t, s.AppendAny(row{v}))
	}
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, id, d, j, s))
	require.Equal(t, []string{
		"1.23 Decimal(18, 2) 1.23 Decimal(18, 2) 1.23 Decimal(18, 2)",
		"-1.235 Decimal(18, 3) -1.235 Decimal(18, 3) -1.235 Decimal(18, 3)",
	},
		selectStrings(t, conn, o, "SELECT concat(toString(d), ' ', dynamicType(d), ' ', toString(j.p), ' ', dynamicType(j.p), "+
			"' ', toString(s.p), ' ', dynamicType(s.p)) FROM "+table+" ORDER BY id"))
	d, j, s = column.NewDynamic(), column.NewJSON(), column.NewJSON()
	stmt, err := conn.SelectWithOption(ctx, "SELECT d, j, s FROM "+table+" ORDER BY id", o, d, j, s)
	require.NoError(t, err)
	defer stmt.Close()
	var got []types.Decimal
	for stmt.Next() {
		for i := range d.NumRow() {
			var v types.Decimal
			var a, b row
			require.NoError(t, d.Scan(i, &v))
			require.NoError(t, j.Scan(i, &a))
			require.NoError(t, s.Scan(i, &b))
			require.Equal(t, row{v}, a)
			require.Equal(t, row{v}, b)
			got = append(got, v)
		}
	}
	require.NoError(t, stmt.Err())
	require.Equal(t, want, got)
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}
