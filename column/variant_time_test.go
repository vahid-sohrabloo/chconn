package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A time goes to the member that keeps the most of it, in whatever order the
// members are: the server lists a Date before a DateTime64.
func TestVariantTimeMember(t *testing.T) {
	tm := time.Date(2020, 1, 2, 5, 6, 7, 123e6, time.UTC)
	date, date32 := NewDate[types.Date](), NewDate[types.Date32]()
	dateTime := NewDate[types.DateTime]()
	milli, micro := NewDate[types.DateTime64]().SetPrecision(3), NewDate[types.DateTime64]().SetPrecision(6)
	for _, tc := range []struct {
		members []ColumnCore
		want    ColumnCore
	}{
		{[]ColumnCore{date, milli, NewString()}, milli},
		{[]ColumnCore{milli, date}, milli},
		{[]ColumnCore{milli, micro}, micro},
		{[]ColumnCore{date, date32, dateTime}, dateTime},
		{[]ColumnCore{date, date32}, date32},
		{[]ColumnCore{NewString(), date}, date},
	} {
		v := NewVariant(tc.members...)
		require.NoError(t, v.AppendAny(tm))
		assert.Equal(t, 1, tc.want.NumRow())
		v.Reset()
	}

	dates, times := NewDate[types.Date]().Array(), NewDate[types.DateTime64]().SetPrecision(3).Array()
	v := NewVariant(dates, times)
	require.NoError(t, v.AppendAny([]time.Time{tm}))
	assert.Equal(t, 0, dates.NumRow())
	assert.Equal(t, 1, times.NumRow())

	// A value of a member's own type still goes to that member.
	v = NewVariant(date, milli)
	require.NoError(t, v.AppendAny(types.TimeToDate(tm)))
	assert.Equal(t, 1, date.NumRow())
	// And an integer to the integer, not to a time.
	n := New[int64]()
	v = NewVariant(milli, n)
	require.NoError(t, v.AppendAny(int64(5)))
	assert.Equal(t, 1, n.NumRow())
}
