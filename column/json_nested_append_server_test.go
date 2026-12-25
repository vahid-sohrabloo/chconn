package column_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// The server has the same paths and types for nested objects as for their text.
func TestJSONNestedAppendOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 8, "a JSON text read the same")
	type nested struct {
		A int64    `json:"a,omitempty"`
		S string   `json:"s,omitempty"`
		P *nested  `json:"p,omitempty"`
		L []nested `json:"l,omitempty"`
	}
	type row struct {
		P *nested           `json:"p"`
		M map[string]any    `json:"m"`
		N map[string]string `json:"n"`
		L []nested          `json:"l,omitempty"`
		Q []*nested         `json:"q,omitempty"`
		O []map[string]any  `json:"o,omitempty"`
	}
	inner := nested{A: 1, P: &nested{A: 2}, L: []nested{{A: 3}, {S: "x", L: []nested{{A: 4}}}}}
	values := []row{
		{},
		{P: &inner, M: map[string]any{"x": inner, "y": map[string]any{"z": &inner}, "e": map[string]any{}}, N: map[string]string{"k": "v"}},
		{L: []nested{inner, {}}, Q: []*nested{&inner}, O: []map[string]any{{"a": "x", "p": inner}, {}}},
	}
	const table = "test_json_nested_append"
	for _, typ := range []string{
		"JSON", "JSON(max_dynamic_paths=2)", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_types=4, max_dynamic_paths=100)",
		"JSON(max_dynamic_types=1, max_dynamic_paths=4)", "JSON(max_dynamic_types=0, max_dynamic_paths=100)",
		"JSON(p.a Int64, m.x.a Int64)",
	} {
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
		require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (n UInt8, d "+typ+") ENGINE=Memory", o))
		n, col := column.New[uint8](), column.NewJSON()
		require.NoError(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte(typ)}))
		const text = "concat(toString(d), toString(mapSort(JSONAllPathsWithTypes(d))))"
		var want []string
		appended := values
		if strings.Contains(typ, "Int64") { // these paths take no NULL
			appended = values[1:2]
		}
		for i := range appended {
			row, err := json.Marshal(appended[i])
			require.NoError(t, err)
			want = append(want, selectStrings(t, conn, o, "SELECT "+text+" FROM (SELECT '"+string(row)+"'::"+typ+" AS d)")...)
			n.Append(uint8(i))
			require.NoError(t, col.AppendAny(appended[i]), typ)
		}
		require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" (n, d) VALUES", o, n, col), typ)
		require.Equal(t, want, selectStrings(t, conn, o, "SELECT "+text+" FROM "+table+" ORDER BY n"), typ)

		stmt, err := conn.SelectWithOption(ctx, "SELECT d FROM "+table+" ORDER BY n", o, col)
		require.NoError(t, err)
		read := 0
		for stmt.Next() {
			for i := range col.NumRow() {
				var got struct {
					P *nested   `json:"p"`
					L []nested  `json:"l"`
					Q []*nested `json:"q"`
				}
				require.NoError(t, col.Scan(i, &got), typ)
				require.Equal(t, appended[read].P, got.P, typ)
				require.Equal(t, appended[read].L, got.L, typ)
				require.Equal(t, appended[read].Q, got.Q, typ)
				read++
			}
		}
		require.Equal(t, len(appended), read, typ)
		require.NoError(t, stmt.Err())
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}
