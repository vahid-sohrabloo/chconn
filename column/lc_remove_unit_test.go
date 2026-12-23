package column

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lcRemovals are the ways to take rows 1, 3 and 4 from five.
var lcRemovals = map[string]func(c ColumnCore){
	"Remove": func(c ColumnCore) {
		c.Delete(1, 2)
		c.Remove(2)
	},
	"Delete": func(c ColumnCore) {
		c.Delete(3, 5)
		c.Delete(1, 2)
	},
	"DeleteFunc": func(c ColumnCore) {
		c.DeleteFunc(func(row int) bool { return row == 1 || row >= 3 })
	},
	"batch delete": func(c ColumnCore) {
		c.startBatchDelete()
		c.batchDeleteKeep(0, 1)
		c.batchDeleteKeep(2, 3)
		c.endBatchDelete()
	},
}

// A dictionary value that only removed rows had is not sent.
func TestLowCardinalityRemoveDictionary(t *testing.T) {
	for _, c := range []struct {
		chType string
		// rows has the values kept in rows 0 and 2, and one of them in row 4 too.
		rows    []any
		removed []string
		dict    int
		added   any
	}{
		{"LowCardinality(String)", []any{"keep1", "gone1", "keep2", "gone2", "keep1"}, []string{"gone1", "gone2"}, 2, "gone2"},
		{"LowCardinality(FixedString(5))", []any{"keep1", "gone1", "keep2", "gone2", "keep1"}, []string{"gone1", "gone2"}, 2, "gone2"},
		{"LowCardinality(Nullable(String))", []any{nil, "gone1", "keep2", "gone2", "keep2"}, []string{"gone1", "gone2"}, 2, "gone2"},
		{"LowCardinality(Nullable(String))", []any{"keep1", "gone1", "keep2", nil, "keep1"}, []string{"gone1"}, 3, "gone1"},
		{
			"LowCardinality(UInt64)",
			[]any{uint64(7), uint64(8), uint64(9), uint64(10), uint64(7)},
			[]string{"\x08\x00\x00", "\x0a\x00\x00"}, 2, uint64(8),
		},
	} {
		for name, remove := range lcRemovals {
			for _, again := range []bool{false, true} { // a block that was read, too
				t.Run(c.chType+" "+name, func(t *testing.T) {
					kc := kindsCase{chType: c.chType}
					col := kindsColumn(t, kc, c.rows)
					if again {
						prefix, data := columnData(t, col)
						var err error
						col, err = readKindsColumn(c.chType, ColumnHeader{}, 5, append(prefix, data...))
						require.NoError(t, err)
					}
					remove(col)
					requireRows(t, kindsColumn(t, kc, []any{c.rows[0], c.rows[2]}), col)
					_, data := columnData(t, col)
					for _, v := range c.removed {
						assert.NotContains(t, string(data), v)
					}
					assert.Equal(t, uint64(c.dict), lcDictSize(data))

					// Values go on to get the right key, one that was dropped as well.
					for _, v := range []any{c.added, c.rows[2], c.added, c.rows[0]} {
						require.NoError(t, col.AppendAny(v))
					}
					requireRows(t, kindsColumn(t, kc, []any{c.rows[0], c.rows[2], c.added, c.rows[2], c.added, c.rows[0]}), col)
					_, data = columnData(t, col)
					assert.Equal(t, uint64(c.dict+1), lcDictSize(data))
				})
			}
		}
	}
}

// lcDictSize is the size of the dictionary in the data of a LowCardinality.
func lcDictSize(data []byte) uint64 {
	return uint64(data[8]) | uint64(data[9])<<8
}

func TestLowCardinalityRemoveRefusedRow(t *testing.T) {
	col := kindsColumn(t, kindsCase{chType: "Array(Tuple(LowCardinality(String), Int64))"}, []any{[]any{[]any{"before", int64(1)}}})
	require.Error(t, col.AppendAny([]any{[]any{"refused value", "no number"}}))
	require.NoError(t, col.AppendAny([]any{[]any{"after", int64(3)}}))
	_, data := columnData(t, col)
	assert.NotContains(t, string(data), "refused value")
	assert.Equal(t, `[["after","3"]]`, string(col.ToJSON(1, false, nil)))
}

func TestLowCardinalityRemoveNaN(t *testing.T) {
	c := New[float64]().LowCardinality()
	c.AppendMulti(math.NaN(), 1, math.NaN(), 2, math.NaN())
	c.Delete(0, 2)
	_, data := columnData(t, c)
	assert.Equal(t, uint64(3), lcDictSize(data))
	assert.True(t, math.IsNaN(c.Row(0)))
	assert.InDelta(t, 2, c.Row(1), 0)
	assert.True(t, math.IsNaN(c.Row(2)))
	c.AppendMulti(2, 1)
	assert.Equal(t, []uint32{0, 1, 2, 1, 3}, c.Keys())
}

func TestLowCardinalityRemoveTooLong(t *testing.T) {
	c := NewFixedString(2).LowCardinality()
	c.AppendMulti("xx", "abc", "ab", "yy")
	c.Delete(0, 1)
	_, _ = columnData(t, c)
	require.Error(t, c.ValidateInsert())
	c.Delete(0, 1)
	_, data := columnData(t, c)
	require.NoError(t, c.ValidateInsert())
	assert.Equal(t, uint64(2), lcDictSize(data))
	c.Append("ab")
	assert.Equal(t, []uint32{0, 1, 0}, c.Keys())
}

// The index type is that of the dictionary that is sent.
func TestLowCardinalityRemoveIndexType(t *testing.T) {
	c := NewString().LowCardinality()
	for i := range 300 {
		c.Append(strings.Repeat("a", i))
	}
	_, data := columnData(t, c)
	assert.Equal(t, byte(1), data[0])
	c.Remove(200)
	_, data = columnData(t, c)
	assert.Equal(t, byte(0), data[0])
	assert.Equal(t, uint64(200), lcDictSize(data))
	assert.Equal(t, strings.Repeat("a", 199), c.Row(199))
}

// A dictionary value that SetAt overwrote is not sent.
func TestLowCardinalitySetAtDictionary(t *testing.T) {
	c := NewString().LowCardinality()
	c.AppendMulti("old", "b", "b")
	c.SetAt(0, "new")
	c.SetAt(1, "new")
	_, data := columnData(t, c)
	assert.NotContains(t, string(data), "old")
	assert.Equal(t, uint64(2), lcDictSize(data))
	assert.Equal(t, []string{"new", "new", "b"}, []string{c.Row(0), c.Row(1), c.Row(2)})
	c.Append("old")
	assert.Equal(t, "old", c.Row(3))
}

func TestLowCardinalityNullableSetAt(t *testing.T) {
	c := NewString().LowCardinality().Nullable()
	c.AppendMulti("old", "b")
	c.AppendNil()
	c.SetAt(0, "new")
	c.SetAt(2, "b")
	_, data := columnData(t, c)
	assert.NotContains(t, string(data), "old")
	assert.Equal(t, uint64(3), lcDictSize(data))
	requireRows(t, kindsColumn(t, kindsCase{chType: "LowCardinality(Nullable(String))"}, []any{"new", "b", "b"}), c)
}
