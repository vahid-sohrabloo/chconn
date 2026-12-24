package column_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// timesTen embeds a column and changes its Row and Append.
type timesTen struct{ *column.Base[int64] }

func (c timesTen) Append(v int64)    { c.Base.Append(v * 10) }
func (c timesTen) Row(row int) int64 { return c.Base.Row(row) + 1 }

// userID has another type than the column it embeds.
type userID struct{ name string }

type userIDColumn struct{ column.String }

func (c *userIDColumn) Append(v userID)    { c.String.Append(v.name) }
func (c *userIDColumn) Row(row int) userID { return userID{c.String.Row(row)} }

// wrapped has only the interface of the column.
type wrapped struct{ column.Column[string] }

func (c wrapped) Row(row int) string { return "<" + c.Column.Row(row) + ">" }

type nullIfZero struct{ *column.BaseNullable[int64] }

func (c nullIfZero) AppendP(v *int64) {
	if v != nil && *v == 0 {
		v = nil
	}
	c.BaseNullable.AppendP(v)
}

// labels is a Variant that changes what it is given.
type labels struct{ *column.Variant }

func (c labels) Append(v any) {
	if s, ok := v.(string); ok {
		v = "label " + s
	}
	c.Variant.Append(v)
}

// labelList is a list of a column that can refuse a value.
type labelList struct{ *column.Array[any] }

// positive has no row for some values.
type positive struct{ *column.Base[int8] }

func (c positive) Append(v int8) {
	if v > 0 {
		c.Base.Append(v)
	}
}

func TestTupleOfCustomColumns(t *testing.T) {
	type row struct {
		Tens  int64
		User  userID
		Text  string
		Null  *int64
		Label any
	}
	c := column.NewTupleOf[row](
		timesTen{column.New[int64]()},
		&userIDColumn{},
		wrapped{column.NewString()},
		nullIfZero{column.New[int64]().Nullable()},
		labels{column.NewVariant(column.New[int64](), column.NewString())},
	)
	zero, one := int64(0), int64(1)
	c.Append(row{1, userID{"a"}, "x", &zero, "l"})
	require.NoError(t, c.AppendAny(row{2, userID{"b"}, "y", &one, int64(5)}))
	want := []row{{11, userID{"a"}, "<x>", nil, "label l"}, {21, userID{"b"}, "<y>", &one, int64(5)}}
	assert.Equal(t, want, c.Data())
	assert.Equal(t, want[1], c.Row(1))
	a := c.Array()
	a.AppendLen(2)
	assert.Equal(t, [][]row{want}, a.Data())

	require.Error(t, c.AppendAny(row{Label: errors.New("no")}))
	require.Error(t, c.AppendAny([]any{int64(1), "a", "x", int64(1), errors.New("no")}))
	assert.Equal(t, 2, c.NumRow())
	assert.Equal(t, want, c.Data())
	require.NoError(t, c.ValidateInsert())
	var got row
	require.NoError(t, c.Scan(1, &got))
	assert.Equal(t, want[1], got)
}

// The error of a refused row goes with it, one from before stays.
func TestTupleOfCustomColumnError(t *testing.T) {
	type row struct {
		ID     int64
		Labels []any
	}
	id := column.New[int64]()
	inner := column.NewVariant(column.NewString())
	c := column.NewTupleOf[row](id, labelList{inner.Array()})
	require.NoError(t, c.AppendAny(row{1, []any{"a"}}))
	require.Error(t, c.AppendAny(row{2, []any{"a", errors.New("no")}}))
	require.NoError(t, c.ValidateInsert())
	assert.Equal(t, []row{{1, []any{"a"}}}, c.Data())
	inner.Append(errors.New("no"))
	require.NoError(t, c.AppendAny(row{3, []any{"a"}}))
	require.Error(t, c.ValidateInsert())
}

func TestTupleOfCustomColumnWithoutRow(t *testing.T) {
	type row struct {
		ID    int64
		Count int8
	}
	id, count := column.New[int64](), positive{column.New[int8]()}
	c := column.NewTupleOf[row](id, count)
	c.Append(row{1, 1})
	require.ErrorContains(t, c.AppendAny(row{2, -1}), "field Count")
	require.NoError(t, c.ValidateInsert())
	c.Append(row{3, -1})
	require.ErrorContains(t, c.ValidateInsert(), "field Count")
	assert.Equal(t, 1, id.NumRow())
	assert.Equal(t, []row{{1, 1}}, c.Data())
}

func TestTupleOfCustomColumnOfOtherType(t *testing.T) {
	type row struct{ User string }
	c := column.NewTupleOf[row](&userIDColumn{})
	require.EqualError(t, c.AppendErr(), "column.NewTupleOf[column_test.row]: field User is string, "+
		"but its column *column_test.userIDColumn has values of type column_test.userID")
}

// deepStack needs more stack than a new goroutine has, so the stack is moved
// during the call.
type deepStack struct{ *column.Base[int64] }

//go:noinline
func (c deepStack) grow(n int) int {
	var buf [4 << 10]byte
	if n > 0 {
		buf[n] = byte(c.grow(n - 1))
	}
	return int(buf[n])
}

func (c deepStack) Row(row int) int64 { return c.Base.Row(row + c.grow(8)) }
func (c deepStack) Append(v int64)    { c.Base.Append(v + int64(c.grow(8))) }

// The row a TupleOf reads or appends is on the stack, which moves when it grows.
func TestTupleOfStackGrowth(t *testing.T) {
	type row struct {
		A int64
		B *string
		C int64
		D string
	}
	newRow := func(deep bool) *column.TupleOf[row] {
		a, c := column.ColumnCore(column.New[int64]()), column.ColumnCore(column.New[int64]())
		if deep {
			a, c = deepStack{column.New[int64]()}, deepStack{column.New[int64]()}
		}
		return column.NewTupleOf[row](a, column.NewString().Nullable(), c, column.NewString())
	}
	s := "b"
	want := row{1, &s, 3, "d"}
	src := newRow(true)
	src.Append(want)
	for range 100 {
		got, dst := make(chan row), newRow(true)
		go func() { got <- src.Row(0) }()
		require.Equal(t, want, <-got)
		go func() {
			dst.Append(want)
			got <- dst.Data()[0]
		}()
		require.Equal(t, want, <-got)
	}
	// Any depth of the stack, with the columns that have no checks.
	var at func(depth int) row
	at = func(depth int) row {
		if depth > 0 {
			var pad [40]byte
			pad[depth%40] = 1
			r := at(depth - 1)
			r.A += int64(pad[(depth+1)%40])
			return r
		}
		c := newRow(false)
		c.Append(want)
		return c.Row(0)
	}
	for depth := range 300 {
		got := make(chan row)
		go func() { got <- at(depth) }()
		require.Equal(t, want, <-got, "depth %d", depth)
	}
}

// twice appends every value two times.
type twice struct{ *column.Base[int8] }

func (c twice) Append(v int8) { c.AppendMulti(v, v) }

func TestTupleOfCustomColumnWithTwoRows(t *testing.T) {
	type row struct {
		ID    int64
		Count int8
	}
	id, count := column.New[int64](), twice{column.New[int8]()}
	c := column.NewTupleOf[row](id, count)
	require.ErrorContains(t, c.AppendAny(row{1, 1}), "field Count: the column added 2 rows")
	require.Zero(t, id.NumRow())
	require.Zero(t, count.NumRow())
}

// The error of a custom column inside a list or map is that of the row.
func TestTupleOfCustomColumnInsideRefused(t *testing.T) {
	type row struct {
		ID     int64
		List   []any
		Lists  [][]any
		Values map[string]any
	}
	newLabels := func() labels { return labels{column.NewVariant(column.NewString())} }
	c := column.NewTupleOf[row](column.New[int64](),
		column.NewArray[any](newLabels()),
		column.NewArray[any](newLabels()).Array(),
		column.NewMap[string, any](column.NewString(), newLabels()))
	good := row{1, []any{"a"}, [][]any{{"b"}, {"c"}}, map[string]any{"k": "d"}}
	require.NoError(t, c.AppendAny(good))
	first := c.Row(0)
	for _, bad := range []row{
		{2, []any{"a", 1.5}, good.Lists, good.Values},
		{2, good.List, [][]any{{"b"}, {1.5}}, good.Values},
		{2, good.List, good.Lists, map[string]any{"k": 1.5}},
	} {
		require.ErrorContains(t, c.AppendAny(bad), "could not append field")
		require.NoError(t, c.ValidateInsert())
		require.Equal(t, 1, c.NumRow())
		require.NoError(t, c.AppendAny(good))
		require.Equal(t, []row{first, first}, c.Data())
		c.Remove(1)
	}
}

// cents changes what Scan gives.
type cents struct{ *column.Variant }

func (c cents) Scan(row int, dest any) error {
	d, ok := dest.(*any)
	if !ok {
		return errors.New("not an any")
	}
	*d = c.Row(row).(int64) * 100
	return nil
}

// words has another type than the column it embeds, whose Scan does not know it.
type words struct{ column.String }

func (c *words) Append(v []any)    { c.String.Append(v[0].(string)) }
func (c *words) Row(row int) []any { return []any{c.String.Row(row)} }

// Scan of a custom column is used for a field that can hold an any.
func TestTupleOfCustomColumnScan(t *testing.T) {
	type row struct {
		Price any
		Label any
		Words []any
	}
	price := column.NewVariant(column.New[types.Decimal64]())
	require.NoError(t, price.SetColumnHeader(column.ColumnHeader{ChType: []byte("Variant(Decimal(18, 2))")}))
	c := column.NewTupleOf[row](labels{price}, cents{column.NewVariant(column.New[int64]())}, &words{})
	require.NoError(t, c.AppendAny(row{types.Decimal64(123), int64(2), []any{"a"}}))
	var got row
	require.NoError(t, c.Scan(0, &got))
	assert.Equal(t, row{1.23, int64(200), []any{"a"}}, got)
	assert.Equal(t, row{types.Decimal64(123), int64(2), []any{"a"}}, c.Row(0))
}

// A list or map of a custom column leaves out a refused row, also on its own.
func TestCustomColumnRefusedInListAndMap(t *testing.T) {
	list := column.NewArray[any](labels{column.NewVariant(column.NewString())})
	require.NoError(t, list.AppendAny([]any{"a"}))
	require.Error(t, list.AppendAny([]any{"a", 1.5, "b"}))
	require.NoError(t, list.ValidateInsert())
	list.Append([]any{1.5})
	require.Error(t, list.ValidateInsert())
	assert.Equal(t, [][]any{{"a"}}, list.Data())

	m := column.NewMap[string, any](column.NewString(), labels{column.NewVariant(column.NewString())})
	require.NoError(t, m.AppendAny(map[string]any{"k": "a"}))
	require.Error(t, m.AppendAny(map[string]any{"k": 1.5, "l": "a"}))
	require.NoError(t, m.ValidateInsert())
	m.Append(map[string]any{"k": 1.5})
	require.Error(t, m.ValidateInsert())
	assert.Equal(t, []map[string]any{{"k": "label a"}}, m.Data())
}

// A Tuple1 has the values of its column, and so its Scan and its errors.
func TestTupleOfTuple1(t *testing.T) {
	type row struct {
		ID    int64
		Value any
		Label any
	}
	price := column.NewVariant(column.New[types.Decimal64](), column.NewString())
	require.NoError(t, price.SetColumnHeader(column.ColumnHeader{ChType: []byte("Variant(Decimal(18, 2), String)")}))
	c := column.NewTupleOf[row](column.New[int64](),
		column.NewTuple1(column.NewTuple1(price)),
		column.NewTuple1[any](labels{column.NewVariant(column.NewString())}))
	want := row{1, 1.23, "label a"}
	require.NoError(t, c.AppendAny(row{1, types.Decimal64(123), "a"}))
	for _, bad := range []row{{2, 1.5, "a"}, {2, "b", 1.5}} {
		require.ErrorContains(t, c.AppendAny(bad), "could not append field")
		require.NoError(t, c.ValidateInsert())
		require.Equal(t, 1, c.NumRow())
	}
	var got row
	require.NoError(t, c.Scan(0, &got))
	assert.Equal(t, want, got)
}

// A list or map takes back a value refused by a custom column in a Tuple1.
func TestCustomColumnInTuple1Refused(t *testing.T) {
	newLabels := func() column.Column[any] {
		return column.NewTuple1[any](labels{column.NewVariant(column.NewString())})
	}
	list := column.NewArray(newLabels())
	require.NoError(t, list.AppendAny([]any{"a"}))
	require.Error(t, list.AppendAny([]any{"a", 1.5}))
	require.NoError(t, list.ValidateInsert())
	require.Equal(t, 1, list.NumRow())
	m := column.NewMap(column.NewString(), newLabels())
	require.NoError(t, m.AppendAny(map[string]any{"k": "a"}))
	require.Error(t, m.AppendAny(map[string]any{"k": 1.5}))
	require.NoError(t, m.ValidateInsert())
	require.Equal(t, 1, m.NumRow())
}

// path and tree are types that hold themselves.
type (
	path []path
	tree map[string]tree
)

type pathColumn struct{ *column.Base[int64] }

func (c pathColumn) Append(v path)    { c.Base.Append(int64(len(v))) }
func (c pathColumn) Row(row int) path { return make(path, c.Base.Row(row)) }

type treeColumn struct{ *column.String }

func (c treeColumn) Append(v tree) {
	for k := range v {
		c.String.Append(k)
	}
}
func (c treeColumn) Row(row int) tree { return tree{c.String.Row(row): nil} }

func TestTupleOfRecursiveType(t *testing.T) {
	type row struct {
		Path path
		Tree tree
	}
	c := column.NewTupleOf[row](pathColumn{column.New[int64]()}, treeColumn{column.NewString()})
	want := row{path{nil, nil}, tree{"a": nil}}
	require.NoError(t, c.AppendAny(want))
	var got row
	require.NoError(t, c.Scan(0, &got))
	assert.Equal(t, want, got)
}

// The AppendP of a custom column of values is used for each key column.
func TestMapNullableCustomValues(t *testing.T) {
	zero, one := int64(0), int64(1)
	newValues := func() nullIfZero { return nullIfZero{column.New[int64]().Nullable()} }
	want := map[any]*int64{"a": nil, "b": &one}

	c := column.NewMapNullable[any, int64](column.NewVariant(column.NewString()), newValues())
	c.AppendP(map[any]*int64{"a": &zero, "b": &one})
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, want, c.RowP(0))
	c.AppendP(map[any]*int64{"a": &one, 1.5: &one})
	require.Error(t, c.ValidateInsert())
	require.Equal(t, 1, c.NumRow())
	require.Equal(t, 2, c.ValueColumn().NumRow())

	type row struct {
		Counts map[string]*int64
		Others map[any]*int64
	}
	r := column.NewTupleOf[row](
		column.NewMapNullable[string, int64](column.NewString(), newValues()),
		column.NewMapNullable[any, int64](column.NewVariant(column.NewString()), newValues()))
	require.NoError(t, r.AppendAny(row{map[string]*int64{"a": &zero}, map[any]*int64{"a": &zero, "b": &one}}))
	require.Error(t, r.AppendAny(row{map[string]*int64{"a": &zero}, map[any]*int64{1.5: &one}}))
	assert.Equal(t, []row{{map[string]*int64{"a": nil}, want}}, r.Data())
}
