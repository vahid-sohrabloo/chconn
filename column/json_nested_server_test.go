package column_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// The server has the same paths and values for an object appended as for its text.
func TestJSONObjectAtTypedPathOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON object insert")
	type nested struct {
		A int64 `json:"a"`
		K struct {
			B string `json:"b"`
		} `json:"k"`
	}
	type row struct {
		J nested `json:"j"`
	}
	value := row{J: nested{A: 7}}
	value.J.K.B = "x"
	asMap := map[string]any{"j": map[string]any{"a": int64(7), "k": map[string]any{"b": "x"}}}
	text, err := json.Marshal(value)
	require.NoError(t, err)

	const table = "test_json_object_typed"
	for _, typ := range []string{
		"JSON(j JSON)", "JSON(j JSON(a Int64))", "JSON(j JSON, j.a Int64)", "JSON(j JSON, j.k JSON)", "JSON(j Variant(Int64, JSON))",
	} {
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
		require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (d "+typ+") ENGINE=Memory", o))
		col := column.NewJSON()
		require.NoError(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte(typ)}))
		require.NoError(t, col.AppendAny(asMap), typ)
		require.NoError(t, col.AppendAny(value), typ)
		require.NoError(t, col.AppendAny(struct {
			J *nested `json:"j"`
		}{&value.J}), typ)
		require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, col), typ)

		const read = "concat(toString(d), toString(JSONAllPathsWithTypes(d)), toString(d.j))"
		want := selectStrings(t, conn, o, "SELECT "+read+" FROM (SELECT '"+string(text)+"'::"+typ+" AS d)")[0]
		if chVersionAtLeast(conn.ServerInfo(), 26, 3) || !strings.Contains(typ, "j.") { // see objectAt
			assert.Equal(t, []string{want, want, want}, selectStrings(t, conn, o, "SELECT "+read+" FROM "+table), typ)
		}

		stmt, err := conn.SelectWithOption(ctx, "SELECT d FROM "+table, o, col)
		require.NoError(t, err, typ)
		for stmt.Next() {
			for i := range col.NumRow() {
				var got row
				require.NoError(t, col.Scan(i, &got), typ)
				assert.Equal(t, value, got, typ)
			}
		}
		require.NoError(t, stmt.Err(), typ)
	}

	d := column.NewJSON()
	stmt, err := conn.SelectWithOption(ctx, "SELECT '"+string(text)+"'::JSON(j Dynamic) AS d", o, d)
	require.NoError(t, err)
	for stmt.Next() {
		var got row
		require.NoError(t, d.Scan(0, &got))
		assert.Equal(t, value, got)
	}
	require.NoError(t, stmt.Err())
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
}

// Scan fills a pointer to a struct and a map from the paths the server made.
func TestJSONScanObjectOfPathsOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	type nested struct {
		A string `json:"a"`
	}
	type row struct {
		J *nested        `json:"j"`
		M map[string]any `json:"m"`
		N *nested        `json:"n"`
	}
	for _, typ := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=1)", "JSON(j.a String)"} {
		d := column.NewJSON()
		stmt, err := conn.SelectWithOption(ctx, `SELECT '{"j":{"a":"z"},"m":{"b":"x","c":{"d":"y"}}}'::`+typ+" AS d", o, d)
		require.NoError(t, err, typ)
		require.True(t, stmt.Next(), "%s %v", typ, stmt.Err())
		var got row
		require.NoError(t, d.Scan(0, &got), typ)
		assert.Equal(t, row{J: &nested{"z"}, M: map[string]any{"b": "x", "c": map[string]any{"d": "y"}}}, got, typ)
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err(), typ)
	}
}

// ColumnByType makes the column of JSON in any number of arrays, which is read,
// inserted again and appended to.
func TestJSONInArrays(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON object insert")
	const table = "test_json_in_arrays"
	for _, tc := range []struct{ typ, text string }{
		{"Array(JSON)", `[{"a":"x","b":{"c":"y"}},{}]`},
		{"Array(JSON(a String, max_dynamic_paths=0))", `[{"a":"x","b":{"c":"y"}},{"a":""}]`},
		{"Array(Array(JSON))", `[[{"a":"x"}],[],[{"b":"y"},{"a":"z"}]]`},
		{"Array(Array(Array(JSON)))", `[[[{"a":"x"}],[]],[],[[{"b":"y"},{"a":"z"}]]]`},
		{"Map(String, Array(JSON))", `{"k":[{"a":"x"}]}`},
		{"Tuple(j Array(JSON), n String)", `{"j":[{"a":"x"}],"n":"y"}`},
		{"JSON(j Array(JSON))", `{"j":[{"a":"x"},{"b":"y"}]}`},
	} {
		value := "JSONExtract('" + tc.text + "', '" + tc.typ + "')"
		if tc.typ[:4] == "JSON" {
			value = "'" + tc.text + "'::" + tc.typ
		}
		stmt, err := conn.SelectWithOption(ctx, "SELECT "+value+" AS d", o)
		require.NoError(t, err, tc.typ)
		require.True(t, stmt.Next(), "%s %v", tc.typ, stmt.Err())
		col := stmt.Columns()[0]
		require.Equal(t, 1, col.NumRow(), tc.typ)
		assert.JSONEq(t, tc.text, string(col.ToJSON(0, false, nil)), tc.typ)
		row := col.RowAny(0)
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err(), tc.typ)

		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
		require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (d "+tc.typ+") ENGINE=Memory", o))
		appended, err := column.ColumnByType([]byte(tc.typ), 0, false, false, "UTC")
		require.NoError(t, err)
		require.NoError(t, appended.SetColumnHeader(column.ColumnHeader{ChType: []byte(tc.typ)}), tc.typ)
		require.NoError(t, appended.AppendAny(row), tc.typ)
		for _, c := range []column.ColumnCore{col, appended} {
			require.Equal(t, 1, c.NumRow(), tc.typ)
			require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, c), tc.typ)
		}
		for _, got := range selectStrings(t, conn, o, "SELECT toJSONString(d) FROM "+table) {
			assert.JSONEq(t, tc.text, got, tc.typ)
		}
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
}
