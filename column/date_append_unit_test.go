package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// rawDates are values of the four date types, and 1970-01-01 of each.
func rawDates[T DateType[T]](t *testing.T, name string, values ...T) {
	t.Run(name, func(t *testing.T) {
		raw := func(c *Date[T]) []T { return c.Base.Data() }
		for _, v := range values {
			plain := NewDate[T]()
			require.NoError(t, plain.AppendAny(v))
			assert.Equal(t, []T{v}, raw(plain))
			assert.Nil(t, plain.loc, "the type of the block may still name one")

			inner := NewDate[T]()
			nullable := inner.Nullable()
			require.NoError(t, nullable.AppendAny(v))
			require.NoError(t, nullable.AppendAny((*T)(nil)))
			require.NoError(t, nullable.AppendAny(&v))
			assert.Equal(t, []T{v, 0, v}, raw(inner))
			assert.Equal(t, []bool{false, true, false}, nullable.DataNil())

			inner = NewDate[T]()
			array := inner.Array()
			require.NoError(t, array.AppendAny([]T{v, v}))
			require.NoError(t, array.AppendAny([]any{v}))
			assert.Equal(t, []T{v, v, v}, raw(inner))

			inner = NewDate[T]()
			arrayNullable := inner.Nullable().Array()
			require.NoError(t, arrayNullable.AppendAny([]*T{&v, nil}))
			require.NoError(t, arrayNullable.AppendAny([]any{v, nil}))
			assert.Equal(t, []T{v, 0, v, 0}, raw(inner))

			inner = NewDate[T]()
			lc := inner.LowCardinality()
			require.NoError(t, lc.AppendAny(v))
			require.NoError(t, lc.AppendAny(v))
			assert.Equal(t, []T{v}, raw(inner))
			assert.Equal(t, 2, lc.NumRow())

			inner = NewDate[T]()
			lcNullable := inner.LowCardinality().Nullable()
			require.NoError(t, lcNullable.AppendAny(v))
			require.NoError(t, lcNullable.AppendAny(&v))
			require.NoError(t, lcNullable.AppendAny(nil))
			assert.Equal(t, v, raw(inner)[lcNullable.keys[0]])
			assert.Equal(t, v, raw(inner)[lcNullable.keys[1]])
			assert.True(t, lcNullable.RowIsNil(2))
		}
	})
}

func TestAppendRawDateWithoutLocation(t *testing.T) {
	rawDates[types.Date](t, "Date", 0, 5, 65535)
	rawDates[types.Date32](t, "Date32", -5, 0, 5)
	rawDates[types.DateTime](t, "DateTime", 0, 5, 1<<32-1)
	rawDates[types.DateTime64](t, "DateTime64", -1<<62, -5, 0, 5)
}

func TestAppendRawDateRefused(t *testing.T) {
	c := NewDate[types.DateTime]().Nullable()
	require.Error(t, c.AppendAny(types.Date(1)))
	assert.Equal(t, 0, c.NumRow())
	assert.Empty(t, c.DataNil())
	require.NoError(t, c.AppendAny(time.Unix(5, 0)))
	assert.Equal(t, 1, c.NumRow())
}

// The raw 0 is 1970-01-01, and NULL is not.
func TestNullableRawEpoch(t *testing.T) {
	epoch, zero := time.Unix(0, 0).UTC(), types.DateTime64(0)
	c := NewDate[types.DateTime64]().SetPrecision(3).SetLocation(time.UTC).Nullable()
	for _, v := range []any{zero, &zero, nil, epoch, &epoch} {
		require.NoError(t, c.AppendAny(v))
	}
	assert.Equal(t, []types.DateTime64{0, 0, 0, 0, 0}, c.dataColumn.Base.Data())
	assert.Equal(t, []*time.Time{&epoch, &epoch, nil, &epoch, &epoch}, c.DataP())
}
