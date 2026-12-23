package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A tuple that is refused leaves no error of its values in a LowCardinality.
func TestTupleRollbackClearsLowCardinalityError(t *testing.T) {
	c := NewTuple(NewFixedString(3).LC(), New[int64]())
	require.NoError(t, c.AppendAny([]any{"abc", int64(1)}))
	require.Error(t, c.AppendAny([]any{"wxyz", "bad"}))
	require.NoError(t, c.AppendAny([]any{"wxy", int64(2)}))
	require.NoError(t, c.ValidateInsert())
	assert.Equal(t, []any{"wxy", int64(2)}, c.RowAny(1))
	// The error of a row that stays is kept.
	require.NoError(t, c.AppendAny([]any{"wxyz", int64(3)}))
	require.Error(t, c.AppendAny([]any{"abc", "bad"}))
	require.Error(t, c.ValidateInsert())
}

// A value of a named type is a row that is not NULL.
func TestNullableAppendAnyOfNamedType(t *testing.T) {
	type id int64
	three := id(3)
	c := New[int64]().Nullable()
	for _, v := range []any{id(1), nil, &three, (*id)(nil)} {
		require.NoError(t, c.AppendAny(v))
	}
	require.Error(t, c.AppendAny("a"))
	var null any
	require.NoError(t, c.AppendAny(&null))
	require.Equal(t, 5, c.NumRow())
	one, three64 := int64(1), int64(3)
	assert.Equal(t, []*int64{&one, nil, &three64, nil, nil}, c.DataP())
	c.Remove(1)
	require.Equal(t, 1, c.NumRow())
}

// A list that holds itself is refused at once, however many items it has.
func TestVariantRefusesListOfItself(t *testing.T) {
	loop := make([]any, 1000)
	for i := range loop {
		loop[i] = loop
	}
	require.Error(t, NewVariant(NewString(), New[int64]()).AppendAny(loop))
}

// A value cut to the size of the FixedString is an error, also when the
// dictionary has the cut one.
func TestLowCardinalityTooLongValueOfKnownPrefix(t *testing.T) {
	for _, c := range []Column[string]{NewFixedString(3).LC(), NewFixedString(3).LC().Nullable()} {
		c.Append("wxy")
		c.Append("wxyz")
		require.Error(t, c.ValidateInsert(), "%T", c)
		c.Remove(1)
		require.NoError(t, c.ValidateInsert(), "%T", c)
		for _, remove := range []func(){
			func() { c.Delete(1, 2) },
			func() { c.DeleteFunc(func(row int) bool { return row == 1 }) },
		} {
			c.Append("wxyz")
			require.Error(t, c.ValidateInsert(), "%T", c)
			remove()
			require.NoError(t, c.ValidateInsert(), "%T", c)
		}
		c.AppendMulti("abc", "wxy")
		require.NoError(t, c.ValidateInsert(), "%T", c)
		assert.Equal(t, []string{"wxy", "abc", "wxy"}, []string{c.Row(0), c.Row(1), c.Row(2)}, "%T", c)
	}
}

// A value that was cut refuses its own row only, wherever that row moves to.
func TestTooLongValueOfRemovedRow(t *testing.T) {
	newColumns := map[string]func() Column[string]{
		"FixedString":              func() Column[string] { return NewFixedString(3) },
		"LowCardinality":           func() Column[string] { return NewFixedString(3).LC() },
		"LowCardinality(Nullable)": func() Column[string] { return NewFixedString(3).LC().Nullable() },
	}
	deletes := map[string]func(c Column[string], row int){
		"Delete":     func(c Column[string], row int) { c.Delete(row, row+1) },
		"DeleteFunc": func(c Column[string], row int) { c.DeleteFunc(func(i int) bool { return i == row }) },
	}
	for name, newColumn := range newColumns {
		for how, del := range deletes {
			t.Run(name+"/"+how, func(t *testing.T) {
				c := newColumn()
				c.AppendMulti("abc", "wxyz", "wxy", "abcd", "abc")
				del(c, 1)
				require.Error(t, c.ValidateInsert()) // of "abcd"
				del(c, 0)
				require.Error(t, c.ValidateInsert())
				del(c, 1)
				require.NoError(t, c.ValidateInsert())
				assert.Equal(t, []string{"wxy", "abc"}, c.Data())
				c.Append("wxyz")
				require.Error(t, c.ValidateInsert())
				c.Remove(2)
				require.NoError(t, c.ValidateInsert())
			})
		}
	}
	a := NewArray[string](NewFixedString(3).LC())
	a.AppendMulti([]string{"wxyz"}, []string{"wxy", "abc"}, []string{"abcd"})
	a.DeleteFunc(func(row int) bool { return row == 0 })
	require.Error(t, a.ValidateInsert())
	a.Delete(1, 2)
	require.NoError(t, a.ValidateInsert())
	assert.Equal(t, [][]string{{"wxy", "abc"}}, a.Data())

	lc := NewFixedString(3).LC()
	lc.AppendMulti("abc", "wxyz", "abc", "abcd")
	lc.gather([]int{2, 3})
	require.ErrorContains(t, lc.ValidateInsert(), "row 1")
	lc.gather([]int{0})
	require.NoError(t, lc.ValidateInsert())

	type named struct{ *FixedString } // a column that has one embedded
	wrapped := NewLC[string](named{NewFixedString(3)})
	wrapped.AppendMulti("abc", "abcd")
	require.Error(t, wrapped.ValidateInsert())
	wrapped.Remove(1)
	require.NoError(t, wrapped.ValidateInsert())

	f := NewFixedString(3)
	f.AppendMulti("wxyz", "abc")
	f.gather([]int{1, -1, 0})
	require.ErrorContains(t, f.ValidateInsert(), "row 2")
	f.gather([]int{0, 1})
	require.NoError(t, f.ValidateInsert())
}

// All the times of a list choose the member, however many levels it has.
func TestVariantTimesInFourLevels(t *testing.T) {
	type timeList []time.Time
	near := time.Date(2020, 1, 1, 0, 0, 0, 123_000_000, time.UTC)
	far := time.Date(2280, 1, 1, 0, 0, 0, 0, time.UTC) // past the range of DateTime64(9)
	newMember := func(precision int, chType string) (*Date[types.DateTime64], ColumnCore) {
		d := NewDate[types.DateTime64]().SetPrecision(precision).SetLocation(time.UTC)
		d.SetType([]byte(chType))
		return d, NewArrayBase(NewArrayBase(NewArrayBase(NewArrayBase(d))))
	}
	millis, millisArray := newMember(3, "DateTime64(3)")
	_, nanosArray := newMember(9, "DateTime64(9)")
	v := NewVariant(millisArray, nanosArray)
	require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(v.FullType())}))
	require.NoError(t, v.AppendAny([][][]any{{{[]time.Time{near}, timeList{far}}}}))
	assert.Equal(t, []time.Time{near, far}, millis.Data())
}
