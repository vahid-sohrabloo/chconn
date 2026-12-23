package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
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
		require.ErrorContains(t, v.ValidateInsert(), "is not allowed in a Variant")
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
		"Tuple2": {NewTuple2[types.Tuple2[uint8, any]](New[uint8](), NewDynamic()),
			[]any{uint8(1), "a"}, []any{uint8(2), struct{}{}}},
		"Tuple3": {NewTuple3[types.Tuple3[uint8, uint8, any]](New[uint8](), New[uint8](), NewDynamic()),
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
