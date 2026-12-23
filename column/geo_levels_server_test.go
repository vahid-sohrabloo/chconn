package column_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// Each geo type is read and written in up to three arrays, also in a Dynamic.
func TestGeoTypesInArrays(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := jsonTestConn(t)
	known := selectStrings(t, conn, o, "SELECT name FROM system.data_type_families")
	const table = "test_geo_levels"
	for _, geo := range []struct{ name, value string }{
		{"Point", "(1, 2)"},
		{"Ring", "[(1, 2), (3, 4)]"},
		{"LineString", "[(1, 2), (3, 4)]"},
		{"Polygon", "[[(1, 2), (3, 4)], []]"},
		{"MultiLineString", "[[(1, 2), (3, 4)], [(5, 6)]]"},
		{"MultiPolygon", "[[[(1, 2), (3, 4)]], [[], [(5, 6)]]]"},
	} {
		if !slices.Contains(known, geo.name) {
			t.Logf("no %s on this server", geo.name)
			continue
		}
		typ, value := geo.name, geo.value
		for level := range 4 {
			if level > 0 {
				typ, value = "Array("+typ+")", "["+value+", "+value+"]"
			}
			c, err := column.ColumnByType([]byte(typ), 0, false, false, "UTC")
			require.NoError(t, err, typ)
			query := "SELECT " + value + "::" + typ
			want := selectStrings(t, conn, o, "SELECT toJSONString("+value+"::"+typ+")")
			// 24.8 has the Tuple of a geo type in a Dynamic.
			inDynamic := selectStrings(t, conn, o, "SELECT dynamicType(("+value+"::"+typ+")::Dynamic)::String")[0]
			if strings.Count(inDynamic, "Array(") > 3 {
				continue // more levels than ColumnByType makes
			}
			d := column.NewDynamic()
			stmt, err := conn.SelectWithOption(ctx, query+" AS v, v::Dynamic AS d", o, c, d)
			require.NoError(t, err, typ)
			for stmt.Next() {
				require.Equal(t, 1, c.NumRow(), typ)
				assert.JSONEq(t, want[0], string(c.ToJSON(0, false, nil)), typ)
				assert.JSONEq(t, want[0], string(d.ToJSON(0, false, nil)), typ)
				if inDynamic == typ {
					assert.Equal(t, c.RowAny(0), d.RowAny(0), typ)
				}
			}
			require.NoError(t, stmt.Err(), typ)

			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
			require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (v "+typ+", d Dynamic) ENGINE=Memory", o))
			row := c.RowAny(0)
			c.Reset()
			require.NoError(t, c.AppendAny(row), typ)
			require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, c, d), typ)
			for column, want := range map[string]string{"toJSONString(v)": want[0], "toJSONString(d)": want[0], "dynamicType(d)": inDynamic} {
				assert.Equal(t, []string{want}, selectStrings(t, conn, o, "SELECT assumeNotNull("+column+")::String FROM "+table), typ)
			}
		}
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
}
