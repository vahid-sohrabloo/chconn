package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// So is one of a FixedString: the empty string, not the zero bytes that the server has for it.
func TestLowCardinalityNullFixedString(t *testing.T) {
	const chType = "LowCardinality(Nullable(FixedString(3)))"
	written := kindsColumn(t, kindsCase{chType: chType}, []any{nil, "abc", "\x00\x00\x00"})
	prefix, data := columnData(t, written)
	read, err := readKindsColumn(chType, ColumnHeader{}, 3, append(prefix, data...))
	require.NoError(t, err)
	for name, col := range map[string]ColumnCore{"appended": written, "read": read} {
		c := col.(*LowCardinalityNullable[string])
		want := []string{"", "abc", "\x00\x00\x00"}
		assert.Equal(t, want, c.Data(), name)
		assert.Equal(t, want, c.Read(nil), name)
		assert.Equal(t, []string{c.Row(0), c.Row(1), c.Row(2)}, want, name)
		got := "old"
		require.NoError(t, c.Scan(0, &got))
		assert.Empty(t, got, name)
		assert.Equal(t, []*string{nil, new("abc"), new("\x00\x00\x00")}, c.DataP(), name)
	}
	again, data := columnData(t, read)
	assert.Equal(t, prefix, again)
	_, first := columnData(t, written)
	assert.Equal(t, first, data, "written back as it was")
}

// A NULL is the zero time, as in a Nullable, not the value the server has for it.
func TestLowCardinalityNullDate(t *testing.T) {
	day := time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, chType := range []string{
		"LowCardinality(Nullable(Date))", "LowCardinality(Nullable(Date32))", "LowCardinality(Nullable(DateTime('UTC')))",
	} {
		written := kindsColumn(t, kindsCase{chType: chType}, []any{nil, day})
		prefix, data := columnData(t, written)
		read, err := readKindsColumn(chType, ColumnHeader{}, 2, append(prefix, data...))
		require.NoError(t, err)
		for name, col := range map[string]ColumnCore{"appended": written, "read": read} {
			c := col.(*LowCardinalityNullable[time.Time])
			want := []time.Time{{}, day}
			assert.True(t, c.Row(0).IsZero(), "%s %s: %s", name, chType, c.Row(0))
			for _, got := range [][]time.Time{c.Data(), c.Read(nil)} {
				require.Len(t, got, 2)
				for i := range want {
					assert.True(t, want[i].Equal(got[i]), "%s %s: %s", name, chType, got[i])
				}
			}
			assert.Nil(t, c.RowP(0))
			got := day
			require.NoError(t, c.Scan(0, &got))
			assert.True(t, got.IsZero())

			// The row of NULL is still not a value of the dictionary.
			c.Append(time.Unix(0, 0).UTC())
			c.AppendNil()
			_, _ = columnData(t, c)
			assert.Equal(t, []bool{true, false, false, true}, []bool{c.RowIsNil(0), c.RowIsNil(1), c.RowIsNil(2), c.RowIsNil(3)})
			assert.True(t, c.Row(2).Equal(time.Unix(0, 0)))
		}
	}
}
