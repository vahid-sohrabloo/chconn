package column_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

func TestEnumNamesInJSON(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	for _, tc := range []struct{ value, typ string }{
		{`'b'`, `Enum8('a' = -128, 'b' = 127)`},
		{`'big'`, `Enum16('small' = -32768, 'big' = 1000)`},
		{`'x, y = 2'`, `Enum8('x, y = 2' = 1, 'z' = 2)`},
		{`'it\'s \\ "q"\n\t(\0)'`, `Enum8('it\'s \\ "q"\n\t(\0)' = 1, 'z' = 2)`},
		{`''`, `Enum16('' = 300, ')' = 2)`},
		{`'é, \'b\''`, `Enum8('é, \'b\'' = 1)`},
	} {
		value := tc.value + "::" + tc.typ
		want := selectStrings(t, conn, o, "SELECT toJSONString("+value+")")
		stmt, err := conn.SelectWithOption(context.Background(),
			"SELECT "+value+" AS v, [v], v::Nullable("+tc.typ+")", o)
		require.NoError(t, err, tc.typ)
		for stmt.Next() {
			c := stmt.Columns()
			assert.Equal(t, want[0], string(c[0].ToJSON(0, false, nil)), tc.typ)
			assert.Equal(t, "["+want[0]+"]", string(c[1].ToJSON(0, false, nil)), tc.typ)
			assert.Equal(t, want[0], string(c[2].ToJSON(0, false, nil)), tc.typ)
		}
		require.NoError(t, stmt.Err(), tc.typ)
	}
}

func TestEnumNamesOfType(t *testing.T) {
	c := column.New[int8]()
	for _, typ := range []string{
		"Enum8('a')", "Enum8('a' = x)", "Enum8('a = 1)", "Enum8(a = 1)", "Enum8('a' = 1, )", `Enum8('a\`, "Enum8('a' = 99999)",
	} {
		require.Error(t, c.SetColumnHeader(column.ColumnHeader{ChType: []byte(typ)}), typ)
	}
	c.Append(1)
	for typ, want := range map[string]string{
		"Enum8('a' = 1)": `"a"`, "Enum8('b'=1,'c'=2)": `"b"`, "Int8": "1",
		"SimpleAggregateFunction(max, Enum8('d' = 1))": `"d"`,
	} {
		require.NoError(t, c.SetColumnHeader(column.ColumnHeader{ChType: []byte(typ)}), typ)
		assert.Equal(t, want, string(c.ToJSON(0, false, nil)), typ)
	}
}
