package column_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

func orderConn(t *testing.T) (chconn.Conn, *chconn.QueryOptions) {
	t.Helper()
	conn, o := jsonTestConn(t)
	o.Settings = append(o.Settings, chconn.Setting{Name: "allow_suspicious_variant_types", Value: "1"},
		chconn.Setting{Name: "allow_experimental_variant_type", Value: "1"})
	return conn, o
}

func columnOf(t *testing.T, chType string) column.ColumnCore {
	t.Helper()
	col, err := column.ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err, chType)
	return col
}

func enumOf(chType string) column.ColumnCore {
	c := column.New[int8]()
	c.SetType([]byte(chType))
	return c
}

// namedTuple is in an array: a Tuple alone does not tell a Variant of its rows.
func namedTuple(names ...string) column.ColumnCore {
	cols := make([]column.ColumnCore, len(names))
	for i, name := range names {
		cols[i] = column.New[uint8]()
		cols[i].SetName([]byte(name))
	}
	return column.NewArrayBase(column.NewTuple(cols...))
}

// The types of a Dynamic or Variant made by hand are in the order of the
// server's names for them, whatever the version.
func TestMembersMadeByHandOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := orderConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Dynamic insert")
	ofTypes := func(chTypes ...string) func() []column.ColumnCore {
		return func() (cols []column.ColumnCore) {
			for _, chType := range chTypes {
				cols = append(cols, columnOf(t, chType))
			}
			return cols
		}
	}
	tuple := func(n uint8) any { return []any{[]any{n}} }
	for i, tc := range []struct {
		cols   func() []column.ColumnCore
		values []any
		want   []string // of each column, as JSON
	}{
		{func() []column.ColumnCore {
			return []column.ColumnCore{enumOf("Enum8('b' = 2, 'a' = 1)"), enumOf("Enum8('aa' = 5,'z' = 1)")}
		}, []any{int8(2), int8(5)}, []string{`"b"`, `"aa"`}},
		{func() []column.ColumnCore {
			return []column.ColumnCore{namedTuple("a b"), namedTuple("a"), namedTuple("table"), namedTuple("z`\\'")}
		}, []any{tuple(1), tuple(2), tuple(3), tuple(4)}, []string{`[{"a b":1}]`, `[{"a":2}]`, `[{"table":3}]`, "[{\"z`\\\\'\":4}]"}},
		{func() []column.ColumnCore {
			return []column.ColumnCore{namedTuple("from"), namedTuple("a"), namedTuple("Select"), namedTuple("values")}
		}, []any{tuple(1), tuple(2), tuple(3), tuple(4)}, []string{`[{"from":1}]`, `[{"a":2}]`, `[{"Select":3}]`, `[{"values":4}]`}},
		{
			ofTypes("Array(Tuple(from UInt8))", "Array(Tuple(a UInt8))", "Array(Tuple(`select` UInt8))", "Map(UInt8, Tuple(b UInt8))"),
			[]any{tuple(1), tuple(2), tuple(3), map[uint8]any{4: []any{uint8(4)}}},
			[]string{`[{"from":1}]`, `[{"a":2}]`, `[{"select":3}]`, `{"4":{"b":4}}`},
		},
		{
			ofTypes("Array(Tuple(z Tuple(values UInt8)))", "Array(Tuple(z Tuple(b UInt8)))"),
			[]any{[]any{tuple(1)}, []any{tuple(2)}},
			[]string{`[{"z":{"values":1}}]`, `[{"z":{"b":2}}]`},
		},
		{ofTypes("Array(Tuple(from UInt8))"), []any{tuple(1)}, []string{`[{"from":1}]`}},
	} {
		table := fmt.Sprintf("test_made_by_hand_%d", i)
		for _, kind := range []string{"Dynamic", "Variant"} {
			cols := tc.cols()
			chType := kind
			var c column.ColumnCore
			if kind == "Dynamic" {
				c = column.NewDynamic(cols...)
			} else {
				c = column.NewVariant(cols...)
				names := make([]string, len(cols))
				for i, col := range cols {
					names[i] = col.FullType()
				}
				chType = "Variant(" + strings.Join(names, ", ") + ")"
			}
			var want []string
			for round := range 2 {
				for i, col := range cols {
					if round == 0 || i%2 == 0 {
						require.NoError(t, col.AppendAny(tc.values[i]))
						want = append(want, tc.want[i])
					}
				}
			}
			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
			require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (d "+chType+") ENGINE = Memory", o), chType)
			require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, c), chType)
			assert.Equal(t, want, selectStrings(t, conn, o, "SELECT assumeNotNull(toJSONString(d)) FROM "+table), "%s %d", kind, i)
			require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
		}
	}
}

// The order of the members of a Variant inside a Dynamic is the server's, and
// not known when it depends on the version.
func TestVariantInDynamicOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := orderConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Dynamic insert")
	for _, tc := range []struct {
		chType string
		ok     bool
	}{
		{"Array(Variant(Array(Tuple(from UInt8)), Array(Tuple(a UInt8))))", false},
		{"Array(Variant(Array(Tuple(`select` UInt8)), Array(Tuple(b UInt8))))", false},
		{"Array(Variant(Array(Tuple(from UInt8)), String))", true},
		{"Array(Variant(Array(Tuple(`table` UInt8)), Array(Tuple(a UInt8))))", true},
	} {
		array := columnOf(t, tc.chType).(*column.Array[any])
		d := column.NewDynamic(array)
		require.NoError(t, array.AppendAny([]any{[]any{[]any{uint8(7)}}}), tc.chType)
		err := d.ValidateInsert()
		if !tc.ok {
			require.ErrorContains(t, err, "order", tc.chType)
			continue
		}
		require.NoError(t, err, tc.chType)
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_variant_in_dynamic"))
		require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE test_variant_in_dynamic (d Dynamic) ENGINE = Memory", o))
		require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO test_variant_in_dynamic VALUES", o, d))
		assert.Contains(t, selectStrings(t, conn, o, "SELECT toString(d) FROM test_variant_in_dynamic")[0], "7", tc.chType)
		require.NoError(t, conn.Exec(ctx, "DROP TABLE test_variant_in_dynamic"))
	}
}

// What is read is in the order of the server that wrote it, and is written
// back right.
func TestTypesNamedByVersionReadAndWritten(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := orderConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "Dynamic insert")
	const table = "test_types_named_by_version"
	var values, want []string
	for i, chType := range []string{
		"Tuple(`from` UInt8)", "Tuple(a UInt8)", "Tuple(`select` UInt8)", "Tuple(`values` UInt8)", "Tuple(`a b` UInt8)",
		"JSON(`skip` UInt8)", "JSON(a UInt8)", "JSON(`from` UInt8)",
	} {
		name := strings.Trim(chType[strings.Index(chType, "(")+1:strings.LastIndex(chType, " ")], "`")
		value := fmt.Sprintf(`{%q:%d}`, name, i)
		if chType[0] == 'J' {
			values = append(values, "'"+value+"'::"+chType+"::Dynamic")
		} else {
			values = append(values, fmt.Sprintf("tuple(%d)::%s::Dynamic", i, chType))
		}
		want = append(want, value)
	}
	query := "SELECT arrayJoin([" + strings.Join(values, ", ") + "]) AS d"
	d := column.NewDynamic()
	stmt, err := conn.SelectWithOption(ctx, query, o, d)
	require.NoError(t, err)
	for stmt.Next() {
		require.Equal(t, len(want), d.NumRow())
		for i := range want {
			assert.JSONEq(t, want[i], string(d.ToJSON(i, false, nil)))
		}
	}
	require.NoError(t, stmt.Err())
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+" (d Dynamic) ENGINE = Memory", o))
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, d))
	got := selectStrings(t, conn, o, "SELECT assumeNotNull(toJSONString(d)) FROM "+table)
	require.Len(t, got, len(want))
	for i := range want {
		assert.JSONEq(t, want[i], got[i])
	}
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}

// 24.8 writes a typed path skip without quotes.
func TestTypedPathSkip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, o := orderConn(t)
	const value = "'{\"skip\": 5, \"b\": \"x\"}'::JSON(`skip` UInt8, SKIP `UInt8`)"
	for query, want := range map[string]string{
		value:                      `{"skip":5,"b":"x"}`,
		"tuple(" + value + ")":     `[{"skip":5,"b":"x"}]`,
		"map('k', " + value + ")":  `{"k":{"skip":5,"b":"x"}}`,
		"[" + value + "]":          `[{"skip":5,"b":"x"}]`,
		value + "::Dynamic":        `{"skip":5,"b":"x"}`,
		"[" + value + "::Dynamic]": `[{"skip":5,"b":"x"}]`,
	} {
		var columns []column.ColumnCore
		if query == "["+value+"]" { // has no column by type
			columns = append(columns, column.NewJSON().Array())
		}
		stmt, err := conn.SelectWithOption(ctx, "SELECT "+query+" AS d", o, columns...)
		require.NoError(t, err, query)
		for stmt.Next() {
			assert.JSONEq(t, want, string(stmt.Columns()[0].ToJSON(0, false, nil)), query)
		}
		assert.NoError(t, stmt.Err(), query)
	}
}

// A name with escapes in its type is the one the server has.
func TestEscapedNames(t *testing.T) {
	t.Parallel()
	conn, o := jsonTestConn(t)
	const name = "a\n\t\r\b\f\x00\\ `'\"b"
	inType := helper.QuoteName(name)
	sqlType := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace("Tuple(" + inType + " Int32, c String)")
	expr := "CAST((1, 'x'), '" + sqlType + "')"
	want := selectStrings(t, conn, o, "SELECT arrayJoin([toTypeName("+expr+"), toJSONString("+expr+")])")

	want[0] = strings.NewReplacer("(\n    ", "(", ",\n    ", ", ").Replace(want[0]) // from 25.x on

	stmt, err := conn.SelectWithOption(context.Background(), "SELECT "+expr+" AS t", o)
	require.NoError(t, err)
	for stmt.Next() {
		col := stmt.Columns()[0]
		assert.Equal(t, want[0], strings.TrimPrefix(col.FullType(), "t "))
		assert.JSONEq(t, want[1], string(col.ToJSON(0, false, nil)))
		var got map[string]any
		require.NoError(t, col.Scan(0, &got))
		assert.Equal(t, map[string]any{name: int32(1), "c": "x"}, got)
	}
	require.NoError(t, stmt.Err())

	const path = "a\nb"
	d := column.NewJSON()
	stmt, err = conn.SelectWithOption(context.Background(), `SELECT '{"a\\nb":7}'::JSON(`+"`a\\nb`"+` Int64) AS d`, o, d)
	require.NoError(t, err)
	for stmt.Next() {
		assert.Equal(t, map[string]any{path: int64(7)}, d.RowAny(0))
	}
	require.NoError(t, stmt.Err())
}
