package column_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/chpool"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func TestTupleOfInsertAndSelect(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()

	type address struct {
		City  string
		Point types.Point
	}
	type user struct {
		ID      uint64
		Name    string
		Email   *string
		Country string
		Tags    []string
		Scores  map[string]float64
		Seen    time.Time
		Address address
		Code    [2]byte
	}
	type phone struct {
		Number string
		Kind   *int8
	}
	newUsers := func() *column.TupleOf[user] {
		return column.NewTupleOf[user](
			column.New[uint64](),
			column.NewString(),
			column.NewString().Nullable(),
			column.NewString().LC(),
			column.NewString().Array(),
			column.NewMap(column.NewString(), column.New[float64]()),
			column.NewDate[types.DateTime]().SetLocation(time.UTC),
			column.NewTupleOf[address](column.NewString(), column.NewPoint()),
			column.New[[2]byte](),
		)
	}
	newPhones := func() *column.Array[phone] {
		return column.NewNestedOf[phone](column.NewString(), column.New[int8]().Nullable())
	}

	const table = "test_tuple_of"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, `CREATE TABLE `+table+` (
		user Tuple(
			id UInt64,
			name String,
			email Nullable(String),
			country LowCardinality(String),
			tags Array(String),
			scores Map(String, Float64),
			seen DateTime('UTC'),
			address Tuple(city String, point Point),
			code FixedString(2)
		),
		phones Nested(number String, kind Nullable(Int8))
	) ENGINE = Memory`, &chconn.QueryOptions{
		Settings: chconn.Settings{{Name: "flatten_nested", Value: "0"}},
	}))

	email, kind := "a@example.com", int8(3)
	seen := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	users := []user{
		{1, "a", &email, "NL", []string{"x", "y"}, map[string]float64{"s": 1.5}, seen,
			address{"Delft", types.Point{Col1: 1, Col2: 2}}, [2]byte{'a', 'b'}},
		{2, "b", nil, "NL", nil, map[string]float64{}, seen, address{}, [2]byte{'c', 'd'}},
	}
	phones := [][]phone{{{"1", &kind}, {"2", nil}}, {}}

	usersIn, phonesIn := newUsers(), newPhones()
	for range 2 {
		usersIn.AppendMulti(users...)
		phonesIn.AppendMulti(phones...)
		require.NoError(t, conn.Insert(ctx, "INSERT INTO "+table+" (user, phones) VALUES", usersIn, phonesIn))
	}

	usersOut, phonesOut := newUsers(), newPhones()
	stmt, err := conn.Select(ctx, "SELECT user, phones FROM "+table, usersOut, phonesOut)
	require.NoError(t, err)
	defer stmt.Close()
	var gotUsers []user
	var gotPhones [][]phone
	for stmt.Next() {
		gotUsers = usersOut.Read(gotUsers)
		gotPhones = phonesOut.Read(gotPhones)
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, append(users[:2:2], users...), gotUsers)
	assert.Equal(t, append(phones[:2:2], phones...), gotPhones)

	// The server has each value under its name.
	id, name := column.New[uint64](), column.NewString()
	stmt, err = conn.Select(ctx, "SELECT user.id, user.address.city FROM "+table+" LIMIT 1", id, name)
	require.NoError(t, err)
	for stmt.Next() {
		assert.Equal(t, []uint64{1}, id.Data())
		assert.Equal(t, []string{"Delft"}, name.Data())
	}
	require.NoError(t, stmt.Err())
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}

func TestTupleOfDynamicTypesOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	info := conn.ServerInfo()
	skipIfCHBelow(t, info, 25, 3, "JSON, Dynamic and Variant without flags")

	type event struct {
		ID      int64
		Payload any
		Dynamic any
		Variant any
	}
	newEvents := func() *column.TupleOf[event] {
		return column.NewTupleOf[event](
			column.New[int64](),
			column.NewJSON(),
			column.NewDynamic(),
			column.NewVariant(column.New[int64](), column.NewString()),
		)
	}
	const table = "test_tuple_of_dynamic"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+
		" (event Tuple(id Int64, payload JSON, dynamic Dynamic, variant Variant(Int64, String))) ENGINE = Memory"))
	events := []event{
		{1, map[string]any{"a": int64(5)}, "text", int64(7)},
		{2, map[string]any{"b": "x"}, int64(8), nil},
	}
	in := newEvents()
	in.AppendMulti(events...)
	require.NoError(t, conn.Insert(ctx, "INSERT INTO "+table+" (event) VALUES", in))
	out := newEvents()
	stmt, err := conn.Select(ctx, "SELECT event FROM "+table, out)
	require.NoError(t, err)
	defer stmt.Close()
	var got []event
	for stmt.Next() {
		got = out.Read(got)
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, events, got)
	require.NoError(t, conn.Exec(ctx, "DROP TABLE "+table))
}

// An insert or a select that a TupleOf refuses fails with its error, inserts
// nothing, and the pool can be used after it.
func TestTupleOfRefusedOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool, err := chpool.New(os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer pool.Close()

	type ab struct{ A, B string }
	type outer struct {
		N  int8
		AB ab
	}
	newAB := func() *column.TupleOf[ab] { return column.NewTupleOf[ab](column.NewString(), column.NewString()) }
	newBroken := func() *column.TupleOf[ab] { return column.NewTupleOf[ab](column.NewString(), column.New[int32]()) }
	const (
		wrongOrder = `element 1 is "b", but field 1 of column_test.ab is A and field 2 is B`
		wrongField = "field B is string, but its column *column.Base[int32] has values of type int32"
	)

	const table = "test_tuple_of_refused"
	settings := &chconn.QueryOptions{Settings: chconn.Settings{
		{Name: "flatten_nested", Value: "0"},
		{Name: "allow_experimental_variant_type", Value: "1"},
	}}
	v := ab{"a", "b"}
	fill := func(c *column.TupleOf[ab]) *column.TupleOf[ab] {
		c.Append(v)
		return c
	}
	fillArray := func(c *column.TupleOf[ab]) column.ColumnCore {
		a := c.Array()
		a.Append([]ab{v, v})
		return a
	}
	fillMap := func(c *column.TupleOf[ab]) column.ColumnCore {
		m := column.NewMap(column.NewString(), c)
		m.Append(map[string]ab{"k": v})
		return m
	}
	fillVariant := func(c *column.TupleOf[ab]) column.ColumnCore {
		m := column.NewVariant(column.NewString(), c)
		_ = m.AppendAny(v) // refused by a broken one
		return m
	}
	fillOuter := func(c *column.TupleOf[ab]) column.ColumnCore {
		o := column.NewTupleOf[outer](column.New[int8](), c)
		o.Append(outer{1, v})
		return o
	}
	for name, tt := range map[string]struct {
		chType, value string
		fill          func(c *column.TupleOf[ab]) column.ColumnCore
	}{
		"plain": {"Tuple(b String, a String)", "('b', 'a')",
			func(c *column.TupleOf[ab]) column.ColumnCore { return fill(c) }},
		"nested":  {"Nested(b String, a String)", "[('b', 'a')]", fillArray},
		"array":   {"Array(Tuple(b String, a String))", "[('b', 'a')]", fillArray},
		"map":     {"Map(String, Tuple(b String, a String))", "map('k', ('b', 'a'))", fillMap},
		"variant": {"Variant(String, Tuple(b String, a String))", "CAST(('b', 'a'), 'Tuple(b String, a String)')", fillVariant},
		"tuple":   {"Tuple(n Int8, ab Tuple(b String, a String))", "(1, ('b', 'a'))", fillOuter},
	} {
		t.Run(name, func(t *testing.T) {
			table := table + "_" + name
			require.NoError(t, pool.Exec(ctx, "DROP TABLE IF EXISTS "+table))
			require.NoError(t, pool.ExecWithOption(ctx, "CREATE TABLE "+table+" (n Int64, t "+tt.chType+") ENGINE = Memory", settings))
			defer func() { require.NoError(t, pool.Exec(ctx, "DROP TABLE "+table)) }()
			requireRows := func(want uint64) {
				t.Helper()
				count := column.New[uint64]()
				stmt, err := pool.Select(ctx, "SELECT count() FROM "+table, count)
				require.NoError(t, err)
				defer stmt.Close()
				require.True(t, stmt.Next())
				require.Equal(t, want, count.Row(0))
			}

			for want, newColumn := range map[string]func() *column.TupleOf[ab]{wrongOrder: newAB, wrongField: newBroken} {
				for rows := range 3 { // not that n has another number of rows
					n := column.New[int64]()
					n.AppendMulti(make([]int64, rows)...)
					err := pool.Insert(ctx, "INSERT INTO "+table+" (n, t) VALUES", n, tt.fill(newColumn()))
					require.ErrorContains(t, err, want)
				}
				requireRows(0)
			}

			require.NoError(t, pool.Exec(ctx, "INSERT INTO "+table+" SELECT 1, "+tt.value))
			for want, newColumn := range map[string]func() *column.TupleOf[ab]{wrongOrder: newAB, wrongField: newBroken} {
				col := tt.fill(newColumn())
				col.Reset()
				stmt, err := pool.Select(ctx, "SELECT t FROM "+table, col)
				require.NoError(t, err)
				require.False(t, stmt.Next())
				require.ErrorContains(t, stmt.Err(), want)
				stmt.Close()
				requireRows(1)
			}
		})
	}
}
