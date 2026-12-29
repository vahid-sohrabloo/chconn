package column_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// The server has a wide number as a number, also in its shared data, and a row whose number was
// stored as an object of its parts can still be read.
func TestJSONWideNumberOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 8, "JSON insert")
	type value struct {
		ID int64           `json:"id"`
		A  types.Int128    `json:"a"`
		B  *types.Uint256  `json:"b"`
		L  []types.Uint128 `json:"l"`
	}
	b := types.Uint256{Lo: types.Uint128{Hi: 1}}
	want := value{1, types.Int128From64(-5), &b, []types.Uint128{{Hi: 1}, {Lo: 3}}}
	old := value{ID: 0, A: want.A, B: want.B}
	for _, paths := range []int{0, 1, 100} {
		t.Run(fmt.Sprint(paths), func(t *testing.T) {
			table := fmt.Sprintf("test_json_wide_number_%d", paths)
			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
			create := fmt.Sprintf("CREATE TABLE %s (d JSON(max_dynamic_paths=%d)) ENGINE=MergeTree ORDER BY tuple()", table, paths)
			require.NoError(t, conn.ExecWithOption(ctx, create, o))
			col := column.NewJSON()
			require.NoError(t, col.AppendAny(want))
			require.NoError(t, col.AppendAny(map[string]any{
				"id": int64(0),
				"a":  map[string]any{"Lo": old.A.Lo, "Hi": old.A.Hi},
				"b": map[string]any{
					"Lo": map[string]any{"Lo": b.Lo.Lo, "Hi": b.Lo.Hi}, "Hi": map[string]any{"Lo": b.Hi.Lo, "Hi": b.Hi.Hi},
				},
			}))
			require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, col))
			require.NoError(t, conn.Exec(ctx, "OPTIMIZE TABLE "+table+" FINAL"))
			require.Equal(t, []string{"-4 Int128 18446744073709551617 UInt256 Array(UInt128) [18446744073709551616,3]"},
				selectStrings(t, conn, o, "SELECT concat(toString(d.a::Int128 + 1), ' ', dynamicType(d.a), ' ', toString(d.b::UInt256 + 1), "+
					"' ', dynamicType(d.b), ' ', dynamicType(d.l), ' ', toString(d.l)) FROM "+table+" WHERE d.id = 1"))
			read := column.NewJSON()
			stmt, err := conn.SelectWithOption(ctx, "SELECT d FROM "+table+" ORDER BY d.id::Int64", o, read)
			require.NoError(t, err)
			defer stmt.Close()
			var got []value
			for stmt.Next() {
				for row := range read.NumRow() {
					var v value
					require.NoError(t, read.Scan(row, &v))
					got = append(got, v)
				}
			}
			require.NoError(t, stmt.Err())
			require.Equal(t, []value{old, want}, got)
			require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
		})
	}
}
