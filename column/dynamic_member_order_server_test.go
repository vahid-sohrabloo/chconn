package column_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// memberExprs are values whose types sort before, between and after the names
// Point and Tuple(Float64, Float64), and types that have parameters.
var memberExprs = []string{
	"CAST((1.5, 2.5), 'Point')", "CAST([(1, 2), (3, 4)], 'Ring')", "CAST([(1, 2), (3, 4)], 'LineString')",
	"CAST([[(1, 2), (3, 4)], [(5, 6)]], 'Polygon')", "CAST([[(1, 2)], [(5, 6)]], 'MultiLineString')",
	"CAST([[[(1, 2)]], [[(5, 6)]]], 'MultiPolygon')",
	"CAST([(1.5, 2.5)], 'Array(Point)')", "CAST(map('k', (1.5, 2.5)), 'Map(String, Point)')",
	"CAST(((1.5, 2.5), 'x'), 'Tuple(p Point, s String)')",
	"CAST((1.5, 2.5), 'Tuple(Float64, Float64)')", "CAST([(1.5, 2.5)], 'Array(Tuple(Float64, Float64))')",
	"'text'", "toUInt8(7)", "CAST((1, 2), 'Tuple(UInt8, UInt8)')", "[toDate('2020-01-02')]", "[toInt8(1)]",
	"CAST('b', 'Enum8(\\'a\\' = 1, \\'b\\' = -2)')", "CAST('y', 'Enum16(\\'x\\' = 1000, \\'y\\' = -1000)')",
	"toDecimal32('1.23', 2)", "toDecimal128('1.2345', 4)",
	"toDateTime('2020-01-01 00:00:00', 'Asia/Tehran')", "toDateTime64('2020-01-01 00:00:00.123', 3, 'Asia/Tehran')",
	"toDateTime64('2020-01-01 00:00:00.123', 3)", "[toDateTime64('2020-01-01 00:00:00.123', 3, 'Asia/Tehran')]",
	"CAST((1, 'x'), 'Tuple(a UInt8, `b c` String)')", "CAST([(1, 'x')], 'Nested(a UInt8, b String)')",
	"CAST('s', 'SimpleAggregateFunction(anyLast, String)')", "CAST(5, 'SimpleAggregateFunction(sum, UInt64)')",
	"CAST('{\"a\": 1, \"b\": \"x\"}', 'JSON(a UInt8, max_dynamic_paths=8, SKIP q)')",
	"toFixedString('ab', 3)", "tuple()",
	"CAST('a', 'LowCardinality(Nullable(String))')", "CAST('a', 'LowCardinality(String)')", "toUUID('00112233-4455-6677-8899-aabbccddeeff')",
}

func memberConn(t *testing.T) (context.Context, chconn.Conn, *chconn.QueryOptions) {
	t.Helper()
	conn, o := jsonTestConn(t)
	skipIfCHBelow(t, conn.ServerInfo(), 25, 3, "JSON object insert")
	// A member read as another type may wait for bytes that never come.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx, conn, o
}

func memberRow(col column.ColumnCore, row int) string {
	return fmt.Sprintf("%#v %s", col.RowAny(row), col.ToJSON(row, false, nil))
}

// member is an expression with the server's name for its type in a Dynamic,
// and its value as a column of that type has it.
type member struct{ expr, chType, row string }

// supportedMembers returns those of memberExprs that the package has a type for.
func supportedMembers(ctx context.Context, t *testing.T, conn chconn.Conn, o *chconn.QueryOptions) []member {
	t.Helper()
	var members []member
	for _, expr := range memberExprs {
		chType := selectStrings(t, conn, o, "SELECT CAST(dynamicType(CAST("+expr+" AS Dynamic)) AS String)")[0]
		col, err := column.ColumnByType([]byte(chType), 0, false, false, "UTC")
		if err != nil {
			t.Logf("the package has no %s: %v", chType, err)
			continue
		}
		stmt, err := conn.SelectWithOption(ctx, "SELECT CAST("+expr+", '"+quoteType.Replace(chType)+"')", o, col)
		require.NoError(t, err, expr)
		require.True(t, stmt.Next(), "%s: %v", expr, stmt.Err())
		members = append(members, member{expr, chType, memberRow(col, 0)})
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err(), expr)
	}
	return members
}

var quoteType = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

// The members of a Dynamic are in the order of the server's names for them,
// when it is read and when it is written.
func TestDynamicMemberOrder(t *testing.T) {
	ctx, conn, o := memberConn(t)
	members := supportedMembers(ctx, t, conn, o)
	sets := [][]member{members}
	for _, m := range members[1:] {
		sets = append(sets, []member{members[0], m}, []member{m})
	}
	for _, set := range sets {
		var list, want []string
		name := ""
		for _, m := range set {
			list = append(list, "CAST("+m.expr+" AS Dynamic(max_types=100))")
			want = append(want, m.row)
			name += m.chType + " "
		}
		if len(set) > 2 {
			name = "all"
		}
		values := strings.Join(list, ", ")
		for _, tc := range []struct {
			chType, query, each string
			col                 column.ColumnCore
		}{
			{"Dynamic(max_types=100)", "arrayJoin([" + values + "])", "d", column.NewDynamic()},
			{"Array(Dynamic(max_types=100))", "[" + values + "]", "arrayJoin(d)", column.NewDynamic().Array()},
			{
				"Map(UInt8, Dynamic(max_types=100))", fmt.Sprintf("mapFromArrays(range(%d), [%s])", len(set), values),
				"arrayJoin(mapValues(d))", column.NewMapBase(column.New[uint8](), column.NewDynamic()),
			},
		} {
			t.Run(tc.chType+" of "+name, func(t *testing.T) {
				ctx, conn, o := memberConn(t)
				query := "SELECT CAST(" + tc.query + ", '" + tc.chType + "') AS d"
				stmt, err := conn.SelectWithOption(ctx, query, o, tc.col)
				require.NoError(t, err)
				require.True(t, stmt.Next(), stmt.Err())
				if d, ok := tc.col.(*column.Dynamic); ok {
					var got []string
					for i := range d.NumRow() {
						got = append(got, memberRow(d, i))
					}
					assert.Equal(t, want, got)
				}
				requireInsertedAs(ctx, t, o, tc.chType, query, tc.each, "dynamicType", tc.col)
				require.False(t, stmt.Next())
				require.NoError(t, stmt.Err())
			})
		}
	}
}

// requireInsertedAs inserts col and compares the values each selects of it,
// and their types, with those of query.
func requireInsertedAs(ctx context.Context, t *testing.T, o *chconn.QueryOptions,
	chType, query, each, typeOf string, col column.ColumnCore,
) {
	t.Helper()
	conn, _ := jsonTestConn(t)
	require.NoError(t, conn.ExecWithOption(ctx, "DROP TABLE IF EXISTS test_member_order", o))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE test_member_order (d "+chType+") ENGINE = Memory", o))
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO test_member_order VALUES", o, col))
	read := func(from string) []string {
		return selectStrings(t, conn, o, "SELECT concat(CAST("+typeOf+"(v) AS String), ' ', toString(v)) "+
			"FROM (SELECT "+each+" AS v FROM "+from+")")
	}
	assert.Equal(t, read("("+query+")"), read("test_member_order"))
	require.NoError(t, conn.Exec(ctx, "DROP TABLE test_member_order"))
}

const pointVariant = "Variant(Point, Polygon, Ring, String, Tuple(UInt8, UInt8), UInt8)"

func pointVariantQuery(wrap string) string {
	var list []string
	for _, expr := range []string{
		"'text'", "CAST((1.5, 2.5), 'Point')", "toUInt8(7)", "CAST((1, 2), 'Tuple(UInt8, UInt8)')", "NULL",
		"CAST([(1, 2)], 'Ring')", "CAST([[(1, 2)]], 'Polygon')", "CAST((3, 4), 'Point')",
	} {
		list = append(list, "CAST("+expr+" AS "+pointVariant+")")
	}
	return "SELECT " + fmt.Sprintf(wrap, "["+strings.Join(list, ", ")+"]") + " AS d"
}

func variantConn(t *testing.T) (context.Context, chconn.Conn, *chconn.QueryOptions) {
	t.Helper()
	conn, o := jsonTestConn(t)
	o.Settings = append(o.Settings, chconn.Setting{Name: "allow_suspicious_variant_types", Value: "1"}) // Point and a Tuple
	if !chVersionAtLeast(conn.ServerInfo(), 25, 3) {
		o.Settings = append(o.Settings, chconn.Setting{Name: "allow_experimental_variant_type", Value: "1"})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx, conn, o
}

func TestVariantMemberOrder(t *testing.T) {
	for _, tc := range []struct {
		name, chType, wrap, each string
	}{
		{"by type", pointVariant, "arrayJoin(%s)", "d"},
		{"array", "Array(" + pointVariant + ")", "%s", "arrayJoin(d)"},
		{"map", "Map(UInt8, " + pointVariant + ")", "mapFromArrays(range(8), %s)", "arrayJoin(mapValues(d))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, conn, o := variantConn(t)
			col, err := column.ColumnByType([]byte(tc.chType), 0, false, false, "UTC")
			require.NoError(t, err)
			query := pointVariantQuery(tc.wrap)
			stmt, err := conn.SelectWithOption(ctx, query, o, col)
			require.NoError(t, err)
			require.True(t, stmt.Next(), stmt.Err())
			if v, ok := col.(*column.Variant); ok {
				var got []string
				for i := range v.NumRow() {
					got = append(got, string(v.ToJSON(i, false, nil)))
				}
				assert.Equal(t, []string{`"text"`, "[1.5,2.5]", "7", "[1,2]", "null", "[[1,2]]", "[[[1,2]]]", "[3,4]"}, got)
				assert.Equal(t, types.Point{Col1: 1.5, Col2: 2.5}, v.RowAny(1))
			}
			requireInsertedAs(ctx, t, o, tc.chType, query, tc.each, "variantType", col)
			require.False(t, stmt.Next())
			require.NoError(t, stmt.Err())
		})
	}
}

// Columns made by hand have their own names in a Dynamic.
func TestMemberOrderOfColumns(t *testing.T) {
	ctx, _, o := memberConn(t)
	str, points := column.NewString(), column.NewPoint().Array()
	d := column.NewDynamic(str, points, column.NewPoint(), column.New[int8]().Array())
	str.Append("text")
	points.Append([]types.Point{{Col1: 1, Col2: 2}})
	requireInsertedAs(ctx, t, o, "Dynamic", "SELECT arrayJoin(['text'::Dynamic, "+
		"CAST([(1, 2)], 'Array(Tuple(Float64, Float64))')::Dynamic]) AS d",
		"d", "dynamicType", d)
}

// The server orders the values of an Enum by number, and the types by that name.
func TestMemberOrderOfEnums(t *testing.T) {
	ctx, _, o := memberConn(t)
	b, z := column.New[int8](), column.New[int8]()
	b.SetType([]byte("Enum8('b' = 2, 'a' = 1)"))
	z.SetType([]byte("Enum8('aa' = 5,'z' = 1)"))
	d := column.NewDynamic(b, z)
	b.Append(2)
	z.Append(5)
	requireInsertedAs(ctx, t, o, "Dynamic", "SELECT arrayJoin(['b'::Enum8('b' = 2, 'a' = 1)::Dynamic, "+
		"'aa'::Enum8('aa' = 5, 'z' = 1)::Dynamic]) AS d", "d", "dynamicType", d)
}

// NULLs of a LowCardinality in a Dynamic made by hand are no empty strings.
func TestDynamicLowCardinalityNullable(t *testing.T) {
	ctx, _, o := memberConn(t)
	list := column.NewString().LowCardinality().Nullable().Array()
	d := column.NewDynamic(list)
	value := "a"
	list.AppendP([]*string{&value, nil})
	requireInsertedAs(ctx, t, o, "Dynamic",
		"SELECT ['a', NULL]::Array(LowCardinality(Nullable(String)))::Dynamic AS d", "d", "dynamicType", d)
}

func TestJSONPathMemberOrder(t *testing.T) {
	ctx, conn, o := memberConn(t)
	row := func(value string) string { return `\x01\x01p` + value }
	rows := row(`\x2c\x05Point\0\0\0\0\0\0\xf8\x3f\0\0\0\0\0\0\x04\x40`) + row(`\x15\x04text`) + row(`\x01\x07`) +
		row(`\x1f\x02\x01\x01\x01\x02`) + row(`\x2c\x04Ring\x01\0\0\0\0\0\0\xf8\x3f\0\0\0\0\0\0\x04\x40`)
	query := "SELECT d FROM format(RowBinary, 'd JSON', '" + rows + "')"
	j := column.NewJSON()
	stmt, err := conn.SelectWithOption(ctx, query, o, j)
	require.NoError(t, err)
	require.True(t, stmt.Next(), stmt.Err())
	var got []string
	for i := range j.NumRow() {
		got = append(got, string(j.ToJSON(i, false, nil)))
	}
	assert.Equal(t, []string{`{"p":[1.5,2.5]}`, `{"p":"text"}`, `{"p":7}`, `{"p":[1,2]}`, `{"p":[[1.5,2.5]]}`}, got)
	requireInsertedAs(ctx, t, o, "JSON", query, "d.p", "dynamicType", j)
	require.False(t, stmt.Next())
	require.NoError(t, stmt.Err())
}
