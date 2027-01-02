package column_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// The states as the server writes them, for its types.
var aggregateStates = []struct {
	chType string
	states []string
}{
	{"AggregateFunction(count)", []string{"00", "03", "ac02"}},
	{"AggregateFunction(count, Nullable(String))", []string{"03"}},
	{"AggregateFunction(sum, UInt8)", []string{"1200000000000000", "0000000000000000"}},
	{"AggregateFunction(sum, Float32)", []string{"0000000000001e40"}},
	{"AggregateFunction(sum, Decimal(9, 2))", []string{"58020000000000000000000000000000"}},
	{"AggregateFunction(sum, Int256)", []string{strings.Repeat("12", 32)}},
	{"AggregateFunction(sum, Nullable(UInt64))", []string{"00", "011200000000000000", "00"}},
	{"AggregateFunction(avg, UInt64)", []string{"120000000000000003", "1200000000000000ac02"}},
	{"AggregateFunction(avg, DateTime64(3))", []string{"3075000000000000000000000000000003"}},
	{"AggregateFunction(avg, LowCardinality(Nullable(UInt8)))", []string{"01050000000000000001", "00"}},
	{"AggregateFunction(min, Enum8('a, (' = 1))", []string{"0101", "00"}},
	{"AggregateFunction(max, FixedString(3))", []string{"01616263", "00"}},
	{"AggregateFunction(max, IntervalDay)", []string{"010200000000000000"}},
	{"AggregateFunction(any, String)", []string{"020000007800", "ffffffff", "0100000000", "c9000000" + strings.Repeat("79", 200) + "00"}},
	{"AggregateFunction(anyLast, Nullable(String))", []string{"00", "01020000007800"}},
}

func unhex(t *testing.T, states ...string) (values []string) {
	t.Helper()
	for _, s := range states {
		b, err := hex.DecodeString(s)
		require.NoError(t, err)
		values = append(values, string(b))
	}
	return values
}

func stateColumn(t *testing.T, chType string) *column.String {
	t.Helper()
	col := column.NewString()
	require.NoError(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte(chType)}), chType)
	return col
}

func TestAggregateStateReadWrite(t *testing.T) {
	for _, tc := range aggregateStates {
		t.Run(tc.chType, func(t *testing.T) {
			values := unhex(t, tc.states...)
			data := strings.Join(values, "")

			for _, revision := range []uint64{0, 1 << 20} {
				col := stateColumn(t, tc.chType)
				col.AppendMulti(values...)
				require.NoError(t, col.ValidateInsert())
				var out bytes.Buffer
				_, err := col.WriteTo(&readerwriter.RevisionWriter{Writer: &out, Revision: revision})
				require.NoError(t, err)
				assert.Equal(t, data, out.String())

				r := readerwriter.NewReader(&out)
				r.SetRevision(revision)
				require.NoError(t, col.ReadHeader(r, shared.EmptyServerInfo()))
				require.NoError(t, col.ReadRaw(len(values)))
				assert.Equal(t, values, col.Data())
				assert.Zero(t, out.Len())

				// What was read can be written.
				_, err = col.WriteTo(&out)
				require.NoError(t, err)
				assert.Equal(t, data, out.String())
			}

			col := stateColumn(t, tc.chType)
			n, err := col.ReadFromBytes(len(values), []byte(data+"rest"))
			require.NoError(t, err)
			assert.Equal(t, len(data), n)
			assert.Equal(t, values, col.Data())

			for n := range len(data) {
				col = stateColumn(t, tc.chType)
				require.NoError(t, col.ReadHeader(readerwriter.NewReader(iotestReader(data[:n])), shared.EmptyServerInfo()))
				err := col.ReadRaw(len(values))
				require.Error(t, err)
				if n > 0 {
					require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				}
				_, err = stateColumn(t, tc.chType).ReadFromBytes(len(values), []byte(data[:n]))
				require.Error(t, err)
			}
		})
	}
}

// iotestReader hides that the data is in memory, as that of a connection is not.
func iotestReader(data string) io.Reader {
	return struct{ io.Reader }{strings.NewReader(data)}
}

func TestAggregateStateNotOneState(t *testing.T) {
	for _, tc := range aggregateStates {
		for _, value := range unhex(t, tc.states...) {
			for _, bad := range []string{"", value + "x", value[:len(value)-1]} {
				col := stateColumn(t, tc.chType)
				col.AppendMulti(value, bad)
				assert.ErrorContains(t, col.ValidateInsert(), "row 1: ", "%s %x", tc.chType, bad)
			}
		}
	}
	col := column.NewString()
	col.Append("")
	arr := col.Array()
	arr.Append([]string{""})
	require.NoError(t, arr.SetColumnHeader(column.ColumnHeader{ChType: []byte("Array(AggregateFunction(uniq, UInt8))")}))
	assert.ErrorContains(t, arr.ValidateInsert(), "an empty value is not a state of uniq")
}

func TestAggregateStateCorrupt(t *testing.T) {
	zeros := strings.Repeat("00", 8)
	for _, tc := range []struct{ chType, state string }{
		{"AggregateFunction(count)", strings.Repeat("80", 10)},
		{"AggregateFunction(count)", strings.Repeat("ff", 9) + "02"},
		{"AggregateFunction(avg, UInt64)", zeros + strings.Repeat("80", 10)},
		{"AggregateFunction(avg, Nullable(UInt64))", "01" + zeros + strings.Repeat("80", 10)},
		{"AggregateFunction(min, String)", "ffffff7f"},
		{"AggregateFunction(min, Nullable(String))", "01ffffff7f"},
	} {
		data := unhex(t, tc.state)[0]
		col := stateColumn(t, tc.chType)
		col.Append(data)
		require.Error(t, col.ValidateInsert(), tc)
		_, err := stateColumn(t, tc.chType).ReadFromBytes(1, []byte(data))
		require.Error(t, err, tc)
		col = stateColumn(t, tc.chType)
		require.NoError(t, col.ReadHeader(readerwriter.NewReader(iotestReader(data)), shared.EmptyServerInfo()))
		require.Error(t, col.ReadRaw(1), tc)
	}
	// The largest count.
	col := stateColumn(t, "AggregateFunction(count)")
	col.AppendMulti(unhex(t, strings.Repeat("ff", 9)+"01")...)
	require.NoError(t, col.ValidateInsert())

	for _, n := range []string{"16777216", "9223372036854775807", "9223372036854775808"} {
		col := stateColumn(t, "AggregateFunction(min, FixedString("+n+"))")
		_, err := col.ReadFromBytes(1, []byte("\x01abc"))
		require.ErrorContains(t, err, "can't read a state", n)
	}
}

func TestAggregateStateOfUnknownSize(t *testing.T) {
	for _, chType := range []string{
		"AggregateFunction(uniq, UInt64)", "AggregateFunction(quantiles(0.5, 0.9), UInt64)",
		"AggregateFunction(1, sumMap, Array(UInt8), Array(UInt8))",
		"AggregateFunction(argMax, String, UInt64)", "AggregateFunction(min, Array(UInt8))", "AggregateFunction(sumIf, UInt8, UInt8)",
		"AggregateFunction(sum, Nullable(Nothing))", "AggregateFunction(min, Tuple(UInt8))",
	} {
		col := stateColumn(t, chType)
		require.NoError(t, col.ReadHeader(readerwriter.NewReader(strings.NewReader("abcd")), shared.EmptyServerInfo()))
		require.NoError(t, col.ReadRaw(0), chType)
		require.ErrorContains(t, col.ReadRaw(1), "CAST(column AS String)", chType)
		_, err := col.ReadFromBytes(1, []byte("abcd"))
		require.ErrorContains(t, err, "finalizeAggregation", chType)
		assert.Equal(t, chType, col.FullType())

		// It is of bytes to insert all the same.
		col.Reset()
		col.Append("abcd")
		require.NoError(t, col.ValidateInsert())
	}
	// The next column is not one of states.
	col := stateColumn(t, "AggregateFunction(uniq, UInt64)")
	require.NoError(t, col.SetColumnHeader(column.ColumnHeader{ChType: []byte("String")}))
	col.Append("")
	require.NoError(t, col.ValidateInsert())
	assert.Equal(t, "String", col.FullType())

	require.Error(t, column.NewString().SetColumnHeader(column.ColumnHeader{ChType: []byte("AggregateFunction()")}))
	require.Error(t, column.New[uint64]().SetColumnHeader(column.ColumnHeader{ChType: []byte("AggregateFunction(sum, UInt64)")}))
}

// A long string is read as its bytes arrive: a corrupt length allocates no more
// than about what the input holds.
func TestAggregateStateCorruptLength(t *testing.T) {
	col := stateColumn(t, "AggregateFunction(any, String)")
	require.NoError(t, col.ReadHeader(readerwriter.NewReader(iotestReader("\xff\xff\xff\x7fabc")), shared.EmptyServerInfo()))
	require.Error(t, col.ReadRaw(1))
}

func TestAggregateStateServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for i, tc := range []struct {
		name, args, value string
		unknown           bool
	}{
		{name: "count", args: "String", value: "toString(number)"},
		{name: "sum", args: "Int32", value: "toInt32(number)"},
		{name: "sum", args: "Decimal(18, 3)", value: "toDecimal64(number, 3)"},
		{name: "sum", args: "Nullable(Float64)", value: "if(number % 3 = 0, NULL, number / 2)"},
		{name: "avg", args: "UInt128", value: "toUInt128(number)"},
		{name: "min", args: "DateTime", value: "toDateTime(number)"},
		{name: "max", args: "UUID", value: "toUUID(concat('61f0c404-5cb3-11e7-907b-a6006ad3dba', number % 10))"},
		{name: "any", args: "String", value: "repeat('x', number)"},
		{name: "anyLast", args: "Nullable(String)", value: "if(number % 3 = 0, NULL, repeat('y', number))"},
		{name: "uniq", args: "UInt64", value: "number", unknown: true},
		{name: "quantile(0.5)", args: "UInt64", value: "number", unknown: true},
		{name: "groupArray", args: "String", value: "toString(number)", unknown: true},
	} {
		t.Run(tc.name+" "+tc.args, func(t *testing.T) {
			conn, _ := jsonTestConn(t)
			typ := "AggregateFunction(" + tc.name + ", " + tc.args + ")"
			name, params, _ := strings.Cut(tc.name, "(")
			if params != "" {
				params = "(" + params
			}
			state := name + "State" + params + "(" + tc.value + ")"
			table := "test_aggregate_state_" + string(rune('a'+i))
			require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
			require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (k UInt8, s "+typ+", a Array("+typ+")) ENGINE = Memory"), typ)
			defer func() { assert.NoError(t, conn.Exec(ctx, "DROP TABLE "+table)) }()

			source := "SELECT number % 7 AS k, " + state + " AS s FROM numbers(100) GROUP BY k ORDER BY k"
			k, s := column.New[uint8](), column.NewString()
			a := column.NewString().Array()
			stmt, err := conn.Select(ctx, "SELECT k, CAST(s AS String) AS s, [s] AS a FROM ("+source+")", k, s, a)
			require.NoError(t, err, typ)
			var keys []uint8
			var states []string
			for stmt.Next() {
				keys, states = k.Read(keys), s.Read(states)
			}
			require.NoError(t, stmt.Err(), typ)
			require.Len(t, states, 7)

			k.Reset()
			s.Reset()
			a.Reset()
			k.AppendMulti(keys...)
			s.AppendMulti(states...)
			for _, v := range states {
				a.Append([]string{v, v})
			}
			require.NoError(t, conn.Insert(ctx, "INSERT INTO "+table+" (k, s, a) VALUES", k, s, a), typ)

			// The server has the values of the states it gave.
			result := func(from string) []string {
				return selectStrings(t, conn, nil, "SELECT toString(tuple(k, finalizeAggregation(s))) FROM ("+from+") ORDER BY k")
			}
			want := result(source)
			assert.Equal(t, want, result("SELECT k, s FROM "+table), typ)
			assert.Equal(t, want, result("SELECT k, a[2] AS s FROM "+table), typ)

			stmt, err = conn.Select(ctx, "SELECT s, a FROM "+table+" ORDER BY k")
			require.NoError(t, err, typ)
			var got []string
			for stmt.Next() {
				got = append(got, stmt.Columns()[0].(*column.String).Data()...)
				for i := range stmt.Columns()[1].NumRow() {
					assert.Equal(t, []string{got[i], got[i]}, stmt.Columns()[1].RowAny(i), typ)
				}
			}
			if tc.unknown {
				require.ErrorContains(t, stmt.Err(), "CAST(column AS String)", typ)
				conn, _ = jsonTestConn(t) // for the DROP: that one is closed
				return
			}
			require.NoError(t, stmt.Err(), typ)
			assert.Equal(t, states, got, typ)
		})
	}
}

// The columns a SELECT fills are inserted as they are.
func TestAggregateStateCopy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	from, _ := jsonTestConn(t)
	to, _ := jsonTestConn(t)
	require.NoError(t, to.Exec(ctx, "DROP TABLE IF EXISTS test_aggregate_state_copy"))
	require.NoError(t, to.Exec(ctx, "CREATE TABLE test_aggregate_state_copy (k UInt8, s AggregateFunction(uniq, UInt64)) ENGINE = Memory"))
	defer func() { assert.NoError(t, to.Exec(ctx, "DROP TABLE test_aggregate_state_copy")) }()

	k, s := column.New[uint8](), column.NewString()
	stmt, err := from.Select(ctx, "SELECT k, CAST(s AS String) AS s FROM"+
		" (SELECT number % 7 AS k, uniqState(number) AS s FROM numbers(100) GROUP BY k)", k, s)
	require.NoError(t, err)
	for stmt.Next() {
		require.NoError(t, to.Insert(ctx, "INSERT INTO test_aggregate_state_copy (k, s) VALUES", k, s))
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, []string{"100"}, selectStrings(t, to, nil, "SELECT toString(uniqMerge(s)) FROM test_aggregate_state_copy"))
}
