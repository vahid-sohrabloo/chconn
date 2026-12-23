package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	times, _ := appendTimes(nil, []any{time.Unix(1, 0), loop}, 1)
	assert.Len(t, times, 1) // what comes before it counts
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
