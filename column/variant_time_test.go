package column

import (
	"reflect"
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
	nano := NewDate[types.DateTime64]().SetPrecision(9)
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
		{[]ColumnCore{milli, nano}, nano},
	} {
		v := NewVariant(tc.members...)
		require.NoError(t, v.AppendAny(tm))
		assert.Equal(t, 1, tc.want.NumRow())
		v.Reset()
	}

	v := NewVariant(date, milli, nano)
	require.NoError(t, v.AppendAny(time.Date(2280, 1, 1, 0, 0, 0, 0, time.UTC)))
	assert.Equal(t, 1, milli.NumRow())
	v.Reset()
	v = NewVariant(date, dateTime)
	require.NoError(t, v.AppendAny(time.Unix(1, 0)))
	require.NoError(t, v.AppendAny(time.Date(2140, 1, 1, 5, 0, 0, 0, time.UTC))) // past what a DateTime holds
	assert.Equal(t, 1, dateTime.NumRow())
	assert.Equal(t, 1, date.NumRow())
	v.Reset()
	// An integer is no time: it goes to the first member, as before.
	require.NoError(t, v.AppendAny(int64(43205)))
	assert.Equal(t, 1, date.NumRow())
	v.Reset()

	dates, times := NewDate[types.Date]().Array(), NewDate[types.DateTime64]().SetPrecision(3).Array()
	v = NewVariant(dates, times)
	require.NoError(t, v.AppendAny([]time.Time{tm}))
	assert.Equal(t, 0, dates.NumRow())
	assert.Equal(t, 1, times.NumRow())

	v = NewVariant(milli, nano)
	require.NoError(t, v.AppendAny(time.Date(2262, 4, 12, 0, 0, 0, 0, time.UTC))) // a few minutes past nanoseconds
	assert.Equal(t, 1, milli.NumRow())
	v.Reset()
	byDate, byTime := NewMap(NewDate[types.Date](), NewString()), NewMap(NewDate[types.DateTime](), NewString())
	v = NewVariant(byDate, byTime)
	require.NoError(t, v.AppendAny(map[time.Time]string{tm: "x"}))
	assert.Equal(t, 1, byTime.NumRow())
	v.Reset()
	// Keys and values are looked at apart: this value is past a DateTime.
	apart := NewMap(NewDate[types.Date](), NewDate[types.DateTime64]().SetPrecision(3))
	v = NewVariant(NewMap(NewDate[types.DateTime64]().SetPrecision(9), NewDate[types.DateTime]()), apart)
	require.NoError(t, v.AppendAny(map[time.Time]time.Time{
		time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC): time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC),
	}))
	assert.Equal(t, 1, apart.NumRow())
	// A side without times does not count, and precision only where it is used.
	old := NewMap(NewDate[types.Date32](), New[int64]())
	v = NewVariant(NewMap(NewDate[types.Date](), NewDate[types.DateTime]()), old)
	require.NoError(t, v.AppendAny(map[time.Time]int64{time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC): 1}))
	assert.Equal(t, 1, old.NumRow())
	dt64 := func(precision int) *Date[types.DateTime64] {
		return NewDate[types.DateTime64]().SetPrecision(precision)
	}
	fits := NewMap(dt64(6), dt64(4))
	v = NewVariant(NewMap(dt64(9), dt64(3)), fits)
	require.NoError(t, v.AppendAny(map[time.Time]time.Time{
		time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC): time.Date(2280, 1, 1, 0, 0, 0, 123_400_000, time.UTC),
	}))
	assert.Equal(t, 1, fits.NumRow())
	v = NewVariant(nano, milli)
	require.NoError(t, v.AppendAny(time.Date(2262, 4, 11, 23, 47, 17, 0, time.UTC))) // 145 ms past nanoseconds
	assert.Equal(t, 1, milli.NumRow())
	v.Reset()
	// However many there are, all count.
	many := make([]time.Time, 1<<20+1)
	for i := range many {
		many[i] = tm
	}
	many[len(many)-1] = time.Date(2280, 1, 1, 0, 0, 0, 0, time.UTC)
	allMilli := dt64(3).Array()
	v = NewVariant(dt64(9).Array(), allMilli)
	require.NoError(t, v.AppendAny(many))
	assert.Equal(t, 1, allMilli.NumRow())
	// The member that keeps more of them, when none keeps all.
	some := dt64(3).Array()
	v = NewVariant(dt64(9).Array(), some)
	far := time.Date(2280, 1, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, v.AppendAny([]time.Time{time.Unix(0, 1), far, far}))
	assert.Equal(t, 1, some.NumRow())
	// A time before 1970 is no day of a Date, however near.
	seconds := NewDate[types.DateTime]().Array()
	v = NewVariant(NewDate[types.Date]().Array(), seconds)
	require.NoError(t, v.AppendAny([]time.Time{time.Date(1969, 12, 31, 12, 0, 0, 0, time.UTC), tm}))
	assert.Equal(t, 1, seconds.NumRow())
	// The members of LowCardinality too, also beside others.
	lcTime := NewDate[types.DateTime]().LC()
	v = NewVariant(NewDate[types.Date]().LC(), lcTime)
	require.NoError(t, v.AppendAny(tm))
	assert.Equal(t, 1, lcTime.NumRow())
	lcTimes := NewDate[types.DateTime]().LC().Nullable().Array()
	v = NewVariant(NewDate[types.Date]().LC().Nullable().Array(), lcTimes)
	require.NoError(t, v.AppendAny([]time.Time{tm}))
	assert.Equal(t, 1, lcTimes.NumRow())
	plain := NewDate[types.DateTime]()
	v = NewVariant(NewDate[types.Date]().LC(), plain)
	require.NoError(t, v.AppendAny(tm))
	assert.Equal(t, 1, plain.NumRow())
	// An integer beside a time does not go to a Date.
	key := time.Date(2024, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	ints := NewMap(dt64(3), New[int64]())
	v = NewVariant(NewMap(dt64(9), NewDate[types.Date]()), ints)
	require.NoError(t, v.AppendAny(map[time.Time]int64{key: 123}))
	require.NoError(t, v.AppendAny(map[any]any{key: int64(123)}))
	assert.Equal(t, 2, ints.NumRow())
	// A value of shared parts is not walked where no member holds times.
	var shared any = 1
	for range 60 {
		shared = map[string]any{"a": shared, "b": shared}
	}
	v = NewVariant(NewDynamic().Array())
	require.NoError(t, v.AppendAny([]any{shared}))
	require.Error(t, v.ValidateInsert())
	// Also not where one does, beside a map without times.
	v = NewVariant(
		NewMap[time.Time, any](NewDate[types.Date](), NewDynamic()),
		NewMap[time.Time, any](NewDate[types.DateTime](), NewDynamic()))
	require.NoError(t, v.AppendAny(map[time.Time]any{tm: shared}))
	shared = tm // the times where no member has a column for them
	for range 60 {
		shared = map[string]any{"a": shared, "b": shared}
	}
	require.NoError(t, v.AppendAny(map[time.Time]any{tm: shared}))
	require.Error(t, v.ValidateInsert())
	type nested []nested
	require.NotPanics(t, func() { _ = NewVariant(NewMap(NewString(), New[int64]())).AppendAny(map[string]listA{}) })
	require.NoError(t, NewVariant(NewDynamic().Array()).AppendAny(nested{}))
	cyclic := map[string]any{}
	cyclic["a"] = cyclic
	require.Error(t, NewVariant(NewMapBase(NewString(), NewDynamic())).AppendAny(cyclic))

	nullDates, nullTimes := NewDate[types.Date]().Nullable().Array(), NewDate[types.DateTime64]().SetPrecision(3).Nullable().Array()
	v = NewVariant(nullDates, nullTimes)
	require.NoError(t, v.AppendAny([]*time.Time{&tm, nil}))
	assert.Equal(t, 1, nullTimes.NumRow())

	// A Dynamic counts only the rows its columns took.
	d := NewDynamic()
	require.Error(t, d.AppendAny((*int64)(nil)))
	require.NoError(t, d.AppendAny(int64(5)))
	assert.Equal(t, []any{int64(5)}, []any{d.RowAny(0)})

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

func TestTimeWalk(t *testing.T) {
	tm := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	walk := func(value any) *timeWalk {
		w := &timeWalk{times: make(valueTimes), sides: map[string]bool{"": true, "v": true, "vv": true}, seen: make(map[timesAt]bool)}
		w.add("", reflect.ValueOf(value))
		return w
	}

	// The two slices start at the same place, and one has no times.
	s := []any{int64(1), tm}
	w := walk([]any{s[:1], s, s[:1], s})
	require.False(t, w.endless)
	require.Len(t, w.times[""], 2)

	// A value that contains itself, also as another type.
	type named []any
	self := []any{nil, tm}
	self[0] = named(self)
	require.True(t, walk(self).endless)
	// Through a map it ends where no column has times.
	m := map[string]any{"t": tm}
	m["self"] = m
	w = walk(m)
	require.False(t, w.endless)
	require.Len(t, w.times["v"], 1)
	require.Len(t, w.times["vv"], 1)

	// The same map on two sides is searched on both.
	many := make(map[string]any)
	for i := range 9 {
		many[string(rune('a'+i))] = tm
	}
	w = &timeWalk{times: make(valueTimes), sides: map[string]bool{"": true, "v": true}, seen: make(map[timesAt]bool)}
	w.add("", reflect.ValueOf([]any{map[string]any{"x": many}, many}))
	require.Len(t, w.times["v"], 9)
}

func TestTimeScore(t *testing.T) {
	require.True(t, timeScore{inRange: 2}.better(timeScore{inRange: 1, exact: 1 << 30, precision: 13}))
	require.True(t, timeScore{exact: 2}.better(timeScore{exact: 1, precision: 1 << 20}))
	require.False(t, timeScore{}.better(timeScore{}))
	require.True(t, timeScore{}.better(timeScore{misplaced: 1, exact: 9}))
	require.True(t, timeScore{inRange: 1, misplaced: 1}.better(timeScore{}))
}

type listA []listB

type listB []listA
