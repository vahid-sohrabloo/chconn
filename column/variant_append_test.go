package column

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/types"
)

func TestVariantAppendAnyTuple(t *testing.T) {
	point := types.Point{Col1: 1, Col2: 2}
	pair := func() ColumnCore { return NewTuple(New[uint8](), NewString()) }
	for name, tc := range map[string]struct {
		member ColumnCore
		values []any
		want   []any
	}{
		"point": {NewPoint(), []any{point, []any{3.5, 4.5}}, []any{point, types.Point{Col1: 3.5, Col2: 4.5}}},
		"tuple": {pair(), []any{[]any{uint8(1), "x"}}, []any{[]any{uint8(1), "x"}}},
	} {
		t.Run(name, func(t *testing.T) {
			v := NewVariant(tc.member, New[int64]())
			v.AppendMulti(int64(1), nil)
			v.AppendMulti(tc.values...)
			require.NoError(t, v.AppendAny(int64(2)))
			require.NoError(t, v.ValidateInsert())
			want := append([]any{int64(1), nil}, tc.want...)
			assert.Equal(t, append(want, int64(2)), v.Data())
		})
	}

	// Rows registered by hand, as is needed for the column's own Append.
	member := NewPoint()
	v := NewVariant(member)
	member.Append(point)
	v.AppendDiscriminators(member.LocationInParent)
	require.NoError(t, v.AppendAny(point))
	require.NoError(t, v.ValidateInsert())
	assert.Equal(t, []any{point, point}, v.Data())
}

func TestTypedDynamicAppendString(t *testing.T) {
	str := NewString()
	d := NewDynamic(str, New[int32]())
	d.AppendMulti("x", int32(1), nil, "y")
	require.NoError(t, d.ValidateInsert())
	assert.Equal(t, []any{"x", int32(1), nil, "y"}, d.Data())
	assert.Equal(t, []string{"x", "y"}, str.Data())

	d = NewDynamic(New[int32]())
	require.Error(t, d.AppendAny("x"))
	assert.Zero(t, d.NumRow())
}

func TestAppendAnyDeepLists(t *testing.T) {
	deep := [][][][]string{{{{"a"}}}}
	d := NewDynamic()
	require.NoError(t, d.AppendAny(deep[0]))
	require.ErrorContains(t, d.AppendAny(deep), "max array level is 3")
	require.ErrorContains(t, NewJSON().AppendAny(map[string]any{"a": deep}), "max array level is 3")
	assert.Equal(t, 1, d.NumRow())
}

func TestVariantAppendAnyFixedString(t *testing.T) {
	text := "ab"
	for name, member := range map[string]ColumnCore{
		"FixedString":                 NewFixedString(3),
		"LowCardinality(FixedString)": NewFixedString(3).LC(),
	} {
		t.Run(name, func(t *testing.T) {
			v := NewVariant(member, New[int64]())
			v.AppendMulti("abc", &text, []byte("xyz"), int64(1))
			require.NoError(t, v.ValidateInsert())
			assert.Equal(t, []any{"abc", "ab\x00", "xyz", int64(1)}, v.Data())
			require.ErrorContains(t, v.AppendAny("abcd"), "4 bytes")
			require.NoError(t, v.ValidateInsert())
			assert.Equal(t, 4, v.NumRow())
		})
	}

	short, long, str := NewFixedString(2), NewFixedString(10), NewString()
	v := NewVariant(long, short)
	v.AppendMulti("a", "ab", "abc")
	assert.Equal(t, []int{2, 1}, []int{short.NumRow(), long.NumRow()}, "the shortest that holds it")
	v = NewVariant(NewFixedString(3), str)
	v.AppendMulti("abc", [3]byte{'x', 'y', 'z'})
	assert.Equal(t, []string{"abc"}, str.Data(), "a String member comes first")
	require.NoError(t, v.ValidateInsert())
}

func TestVariantInVariant(t *testing.T) {
	for _, member := range []func() ColumnCore{
		func() ColumnCore { return NewVariant(NewString()) },
		func() ColumnCore { return NewDynamic() },
	} {
		v := NewVariant(member(), New[int64]())
		require.ErrorContains(t, v.AppendAny("x"), "is not allowed in a Variant")
		require.ErrorContains(t, v.ValidateInsert(), "is not allowed in a Variant")
		assert.Zero(t, v.NumRow())
		require.ErrorContains(t, NewDynamic(member()).ValidateInsert(), "is not allowed in a Variant")
		require.NoError(t, NewVariant(NewArrayBase(member())).ValidateInsert())
	}
	for _, chType := range []string{"Variant(Variant(String), UInt8)", "Variant(Dynamic, UInt8)", "Variant(Dynamic(max_types=3))"} {
		_, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.ErrorContains(t, err, "is not allowed in a Variant", chType)
	}
	_, err := ColumnByType([]byte("Variant(Array(Variant(String, UInt8)), JSON)"), 0, false, false, "UTC")
	require.NoError(t, err)
}

func TestVariantTimeJustBefore1970(t *testing.T) {
	for _, ms := range []int64{-1, -400, -500, -999, 0, 400} {
		want := time.UnixMilli(ms)
		for _, precision := range []int{0, 1} {
			ticks := NewDate[types.DateTime64]()
			ticks.SetPrecision(precision)
			v := NewVariant(NewDate[types.DateTime](), ticks)
			require.NoError(t, v.AppendAny(want))
			var got time.Time
			require.NoError(t, v.Scan(0, &got))
			assert.Less(t, got.Sub(want).Abs(), time.Second, "%d ms, precision %d: %s", ms, precision, got)
		}
	}
}

// A Tuple that is refused leaves nothing in its columns: the next row would get it.
func TestTupleAppendAnyRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		column    ColumnCore
		good, bad any
	}{
		"Tuple": {NewTuple(NewVariant(NewString(), New[uint8]()), NewDynamic()), []any{uint8(1), "a"}, []any{uint8(2), struct{}{}}},
		"Array": {NewArrayBase(NewTuple(New[uint8](), NewDynamic())),
			[]any{[]any{uint8(1), "a"}}, []any{[]any{uint8(2), "b"}, []any{uint8(3), struct{}{}}}},
		"Map": {NewMapBase(NewString(), NewTuple(New[uint8](), NewDynamic())),
			map[string]any{"k": []any{uint8(1), "a"}}, map[string]any{"k": []any{uint8(2), struct{}{}}}},
		"Variant": {NewVariant(NewTuple(NewVariant(NewString(), New[uint8]()), NewDynamic())),
			[]any{uint8(1), "a"}, []any{uint8(2), struct{}{}}},
		"Tuple2": {NewTupleOf[types.Tuple2[uint8, any]](New[uint8](), NewDynamic()),
			[]any{uint8(1), "a"}, []any{uint8(2), struct{}{}}},
		"Tuple3": {NewTupleOf[types.Tuple3[uint8, uint8, any]](New[uint8](), New[uint8](), NewDynamic()),
			[]any{uint8(1), uint8(1), "a"}, []any{uint8(2), uint8(2), struct{}{}}},
	} {
		require.NoError(t, tc.column.AppendAny(tc.good), name)
		want := tc.column.RowAny(0)
		require.Error(t, tc.column.AppendAny(tc.bad), name)
		require.NoError(t, tc.column.AppendAny(tc.good), name)
		require.NoError(t, tc.column.ValidateInsert(), name)
		require.Equal(t, 2, tc.column.NumRow(), name)
		assert.Equal(t, want, tc.column.RowAny(0), name)
		assert.Equal(t, want, tc.column.RowAny(1), name)
	}
}

func columnOf(t *testing.T, chType string) ColumnCore {
	t.Helper()
	c, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	return c
}

func TestVariantFixedStringInside(t *testing.T) {
	for _, tc := range []struct {
		chType string
		value  any
		member string
		want   any
	}{
		// A member that keeps the value as it is comes first.
		{"Variant(Array(Variant(FixedString(3), UInt8)), Array(Variant(String, UInt8)))",
			[]any{"ab"}, "Array(Variant(String, UInt8))", []any{"ab"}},
		{"Variant(Tuple(Variant(FixedString(3), UInt8)), Tuple(Variant(String, UInt8)))",
			[]any{"ab"}, "Tuple(Variant(String, UInt8))", []any{"ab"}},
		{"Variant(Array(Variant(FixedString(3), UInt8)), UInt8)",
			[]any{"ab", uint8(1)}, "Array(Variant(FixedString(3), UInt8))", []any{"ab\x00", uint8(1)}},
		{"Variant(Array(FixedString(9)), Array(FixedString(3)), Array(FixedString(1)))",
			[]string{"a", "ab"}, "Array(FixedString(3))", []string{"a\x00\x00", "ab\x00"}},
		{"Variant(Array(Array(FixedString(2))), UInt8)",
			[][]string{{"a"}, {"ab"}}, "Array(Array(FixedString(2)))", [][]string{{"a\x00"}, {"ab"}}},
		{"Variant(Array(FixedString(9)), UInt8)", []string{}, "Array(FixedString(9))", []string(nil)},
		{"Variant(Array(FixedString(3)), Array(String))", []string{"ab"}, "Array(String)", []string{"ab"}},
	} {
		v := columnOf(t, tc.chType).(*Variant)
		require.NoError(t, v.AppendAny(tc.value), tc.chType)
		require.NoError(t, v.ValidateInsert(), tc.chType)
		i, _ := v.RowPos(0)
		assert.Equal(t, tc.member, v.Columns()[i].FullType())
		assert.Equal(t, tc.want, v.Row(0))
	}
	v := columnOf(t, "Variant(Array(FixedString(3)), UInt8)").(*Variant)
	require.Error(t, v.AppendAny([]string{"ab", "abcd"}))
	assert.Zero(t, v.NumRow())
}

func TestVariantTimesInLists(t *testing.T) {
	epoch, before := time.UnixMilli(0).UTC(), time.UnixMilli(-1234).UTC()
	ms := time.UnixMilli(-1).UTC()
	for _, tc := range []struct {
		chType string
		value  any
		member string
	}{
		{"Variant(Array(DateTime64(0)), Array(DateTime64(1)))", []time.Time{epoch, before}, "Array(DateTime64(1))"},
		{"Variant(Array(DateTime64(0)), Array(DateTime64(3)))", []time.Time{ms}, "Array(DateTime64(3))"},
		{"Variant(Array(DateTime64(0)), Array(DateTime64(3)))", []any{ms}, "Array(DateTime64(3))"},
		{"Variant(Array(DateTime64(0)), Array(DateTime64(3)))", []*time.Time{&ms}, "Array(DateTime64(3))"},
		{"Variant(Array(Array(DateTime64(0))), Array(Array(DateTime64(3))))", [][]time.Time{{ms}}, "Array(Array(DateTime64(3)))"},
		{"Variant(Array(Array(DateTime64(0))), Array(Array(DateTime64(3))))", []any{[]any{ms}}, "Array(Array(DateTime64(3)))"},
	} {
		v := columnOf(t, tc.chType).(*Variant)
		if err := v.AppendAny(tc.value); err != nil {
			require.IsType(t, []*time.Time{}, tc.value, err) // no member takes pointers
			continue
		}
		i, _ := v.RowPos(0)
		assert.Equal(t, tc.member, v.Columns()[i].FullType(), "%T", tc.value)
	}
}

func TestVariantTooManyMembers(t *testing.T) {
	members := func(n int) (columns []ColumnCore) {
		for i := range n {
			columns = append(columns, NewFixedString(i+1))
		}
		return columns
	}
	v := NewVariant(members(255)...)
	require.NoError(t, v.AppendAny(strings.Repeat("x", 255)))
	require.NoError(t, v.ValidateInsert())
	assert.False(t, v.RowIsNil(0))
	for _, n := range []int{256, 300} {
		v = NewVariant(members(n)...)
		require.ErrorContains(t, v.AppendAny("x"), "at most 255")
		require.ErrorContains(t, v.ValidateInsert(), "at most 255")
		assert.Zero(t, v.NumRow())
	}
	_, err := ColumnByType([]byte("Variant("+strings.Repeat("UInt8, ", 255)+"UInt8)"), 0, false, false, "UTC")
	require.ErrorContains(t, err, "at most 255")
}

func TestDynamicAppendMembers(t *testing.T) {
	type name string
	type number int64
	d := NewDynamic()
	require.Error(t, d.AppendAny(name("bad")))
	d.AppendMulti("ok", int64(1), number(2), int64(3))
	require.NoError(t, d.ValidateInsert())
	require.NoError(t, d.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	out := NewDynamic()
	roundTripDynamicJSON(t, d, out)
	assert.Len(t, d.variant.Columns(), 3, "String, Int64 and the shared one")
	assert.Equal(t, []any{"ok", int64(1), int64(2), int64(3)}, out.Data())
}

// A string that a FixedString in a Nullable holds is taken too.
func TestVariantStringToNullableFixedString(t *testing.T) {
	c, err := ColumnByType([]byte("Variant(Array(Nullable(FixedString(3))), UInt8)"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, c.AppendAny([]any{nil, "ab"}))
	require.Error(t, c.AppendAny([]any{nil, "abcd"}))
	s := "ab"
	require.NoError(t, c.AppendAny([]*string{nil, &s}))
	require.NoError(t, c.ValidateInsert())
	assert.Equal(t, 2, c.NumRow())
	assert.Equal(t, `[null,"ab\u0000"]`, string(c.ToJSON(1, false, nil)))
	assert.Equal(t, `[null,"ab\u0000"]`, string(c.ToJSON(0, false, nil)))
}

// A list that holds itself is an error like any other value no member takes.
func TestVariantAppendListInItself(t *testing.T) {
	loop := make([]any, 2)
	loop[0], loop[1] = loop, loop
	for _, c := range []ColumnCore{
		NewVariant(NewString(), New[int64]()),
		NewVariant(NewDate[types.DateTime64]().Array(), NewFixedString(3).Array()),
		NewTuple(NewString(), New[int64]()),
		NewDynamic(),
	} {
		require.Error(t, c.AppendAny(loop))
		assert.Zero(t, c.NumRow())
	}
}

// The typed tuples take a string for a FixedString as Tuple does.
func TestVariantStringToFixedStringInTypedTuple(t *testing.T) {
	pair := func() ColumnCore {
		return NewTupleOf[types.Tuple2[string, uint8]](NewFixedString(3), New[uint8]())
	}
	c := NewVariant(pair(), New[uint8]())
	require.NoError(t, c.AppendAny([]any{"ab", uint8(1)}))
	require.Error(t, c.AppendAny([]any{"abcd", uint8(1)}))
	require.Error(t, c.AppendAny([]string{"ab", "c"}))
	require.NoError(t, c.ValidateInsert())
	assert.Equal(t, types.Tuple2[string, uint8]{Col1: "ab\x00", Col2: 1}, c.Row(0))
	assert.Equal(t, 1, c.NumRow())

	one := NewVariant(NewTupleOf[struct{ S string }](NewFixedString(3)), New[uint8]())
	require.NoError(t, one.AppendAny(struct{ S string }{"ab"}))
	require.NoError(t, one.ValidateInsert())
	assert.Equal(t, struct{ S string }{"ab\x00"}, one.Row(0))
}

// Lists of times of any shape go to the member that keeps them.
func TestVariantTimesOfAnyShape(t *testing.T) {
	stamp := time.Unix(1700000000, 123_000_000).UTC()
	type list []time.Time
	for _, tc := range []struct {
		member string
		value  any
	}{
		{"Array(DateTime64(%d))", list{stamp}},
		{"Array(Nullable(DateTime64(%d)))", []any{nil, &stamp}},
		{"Array(Nullable(DateTime64(%d)))", []*time.Time{nil, &stamp}},
		{"Array(Array(Nullable(DateTime64(%d))))", [][]*time.Time{{nil, &stamp}}},
		{"Array(Array(DateTime64(%d)))", [][]any{{stamp}}},
	} {
		want := fmt.Sprintf(tc.member, 3)
		typ := "Variant(" + fmt.Sprintf(tc.member, 0) + ", " + want + ")"
		c, err := ColumnByType([]byte(typ), 0, false, false, "UTC")
		require.NoError(t, err, typ)
		require.NoError(t, c.AppendAny(tc.value), typ)
		v := c.(*Variant)
		assert.Equal(t, want, v.columns[v.discriminators.Row(0)].FullType(), "%T", tc.value)
	}
}

// A column of times takes a time before one of another kind, also the epoch,
// which it reads as no time.
func TestVariantEpochStaysATime(t *testing.T) {
	for _, value := range []any{time.Unix(0, 0), []time.Time{time.Unix(0, 0)}} {
		date, json := ColumnCore(NewDate[types.DateTime64]().SetPrecision(3)), ColumnCore(NewJSON())
		if _, list := value.([]time.Time); list {
			date, json = NewDate[types.DateTime64]().SetPrecision(3).Array(), NewDynamic().Array()
		}
		c := NewVariant(date, json)
		require.NoError(t, c.AppendAny(value))
		assert.Equal(t, 1, date.NumRow(), "%T", value)
	}
}
