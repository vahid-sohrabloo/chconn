package column

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func date64() *Date[types.DateTime64] { return NewDate[types.DateTime64]().SetLocation(time.UTC) }

// dateForms are the columns a DateTime64 can be in, each with one row of a time.
var dateForms = []struct {
	name, before, after string
	of                  func(*Date[types.DateTime64]) ColumnCore
	row                 func(time.Time) any
}{
	{"plain", "", "", func(d *Date[types.DateTime64]) ColumnCore { return d }, func(v time.Time) any { return v }},
	{"Nullable", "Nullable(", ")", func(d *Date[types.DateTime64]) ColumnCore { return d.Nullable() },
		func(v time.Time) any { return v }},
	{"Array", "Array(", ")", func(d *Date[types.DateTime64]) ColumnCore { return d.Array() },
		func(v time.Time) any { return []time.Time{v} }},
	{"Array Nullable", "Array(Nullable(", "))", func(d *Date[types.DateTime64]) ColumnCore { return d.Nullable().Array() },
		func(v time.Time) any { return []*time.Time{&v} }},
	{"LowCardinality", "LowCardinality(", ")", func(d *Date[types.DateTime64]) ColumnCore { return d.LC() },
		func(v time.Time) any { return v }},
	{"Tuple", "Tuple(UInt8, ", ")", func(d *Date[types.DateTime64]) ColumnCore { return NewTuple(New[uint8](), d) },
		func(v time.Time) any { return []any{uint8(1), v} }},
	{"Map", "Map(UInt8, ", ")", func(d *Date[types.DateTime64]) ColumnCore { return NewMap[uint8, time.Time](New[uint8](), d) },
		func(v time.Time) any { return map[uint8]time.Time{1: v} }},
	{"Variant", "Variant(", ", UInt8)", func(d *Date[types.DateTime64]) ColumnCore { return NewVariant(d, New[uint8]()) },
		func(v time.Time) any { return v }},
}

func setPrecisionType(col ColumnCore, before, precision, after string) error {
	return col.SetColumnHeader(ColumnHeader{ChType: []byte(before + "DateTime64(" + precision + ")" + after)})
}

// The ticks are in the precision of the type, whatever SetPrecision said.
func TestDateReadsThePrecisionOfTheType(t *testing.T) {
	want := time.UnixMilli(1234).UTC()
	for _, form := range dateForms {
		t.Run(form.name, func(t *testing.T) {
			written := form.of(date64().SetPrecision(3))
			require.NoError(t, setPrecisionType(written, form.before, "3", form.after))
			require.NoError(t, written.AppendAny(form.row(want)))
			prefix, data := columnData(t, written)

			for _, precision := range []int{0, 3, 9} {
				date := date64().SetPrecision(precision)
				col := form.of(date)
				for range 2 { // the second block too
					require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
					r := readerwriter.NewReader(bytes.NewReader(append(bytes.Clone(prefix), data...)))
					require.NoError(t, col.ReadHeader(r, shared.EmptyServerInfo()))
					require.NoError(t, col.ReadRaw(1))
					assert.Equal(t, want, date.Row(date.NumRow()-1), "SetPrecision(%d)", precision)
				}
			}
		})
	}
}

func TestDateReadFromBytesPrecision(t *testing.T) {
	col := date64()
	setType(t, col, "DateTime64(3)")
	_, err := col.ReadFromBytes(1, binary.LittleEndian.AppendUint64(nil, 1234))
	require.NoError(t, err)
	assert.Equal(t, time.UnixMilli(1234).UTC(), col.Row(0))

	setType(t, col, "DateTime64(6)") // read rows go nowhere else
	require.Error(t, col.ValidateInsert())
}

// Times already cut to another precision are refused, not stored as other times.
func TestDateInsertOfAnotherPrecision(t *testing.T) {
	v := time.UnixMilli(1234).UTC()
	for _, form := range dateForms {
		t.Run(form.name, func(t *testing.T) {
			date := date64()
			col := form.of(date)
			require.NoError(t, col.AppendAny(form.row(v)))
			for range 2 { // the insert again
				require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
				err := col.ValidateInsert()
				require.ErrorContains(t, err, "precision 0")
				require.ErrorContains(t, err, "DateTime64(3)")
				require.ErrorContains(t, err, "SetPrecision(3)")
				assert.Equal(t, time.Unix(1, 0).UTC(), date.Row(date.NumRow()-1))
			}
			date.SetPrecision(3) // the rows are still the old ones
			require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
			require.Error(t, col.ValidateInsert())

			col.Reset()
			date.SetPrecision(3)
			require.NoError(t, col.AppendAny(form.row(v)))
			require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
			require.NoError(t, col.ValidateInsert())
			assert.Equal(t, types.DateTime64(1234), date.Base.Row(date.NumRow()-1))
		})
	}
}

// A column that goes on after the header has the precision of the type.
func TestDateAppendAfterTheHeader(t *testing.T) {
	v := time.UnixMilli(1234).UTC()
	for _, form := range dateForms {
		t.Run(form.name, func(t *testing.T) {
			date := date64().SetPrecision(9)
			col := form.of(date)
			for range 2 {
				require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
				require.NoError(t, col.ValidateInsert())
				require.NoError(t, col.AppendAny(form.row(v)))
				assert.Equal(t, types.DateTime64(1234), date.Base.Row(date.NumRow()-1))
			}
			require.NoError(t, setPrecisionType(col, form.before, "3", form.after))
			require.NoError(t, col.ValidateInsert())
		})
	}
}

func TestDateOfTwoPrecisions(t *testing.T) {
	col := date64().SetPrecision(3)
	col.Append(time.UnixMilli(1234))
	col.SetPrecision(6)
	col.AppendMulti(time.UnixMilli(1234))
	setType(t, col, "DateTime64(3)")
	require.ErrorContains(t, col.ValidateInsert(), "precision 6")

	// For a file, the type is of SetType.
	col = date64()
	col.SetType([]byte("DateTime64(3)"))
	col.Append(time.UnixMilli(1234))
	require.ErrorContains(t, col.ValidateInsert(), "precision 0")
}

// Times that are no longer in the column, or were never, do not count.
func TestDatePrecisionOfRemovedRows(t *testing.T) {
	v := time.UnixMilli(1234).UTC()
	for name, empty := range map[string]func(*Date[types.DateTime64]){
		"Remove":      func(c *Date[types.DateTime64]) { c.Append(v); c.Remove(0) },
		"Delete":      func(c *Date[types.DateTime64]) { c.Append(v); c.Delete(0, 1) },
		"DeleteFunc":  func(c *Date[types.DateTime64]) { c.Append(v); c.DeleteFunc(func(int) bool { return true }) },
		"gather":      func(c *Date[types.DateTime64]) { c.Append(v); c.gather(nil) },
		"AppendMulti": func(c *Date[types.DateTime64]) { c.AppendMulti() },
	} {
		t.Run(name, func(t *testing.T) {
			for _, multi := range []bool{false, true} {
				c := date64()
				empty(c)
				c.SetPrecision(3)
				if multi {
					c.AppendMulti(v)
				} else {
					c.Append(v)
				}
				c.SetPrecision(6)
				c.AppendMulti() // nor after a row
				setType(t, c, "DateTime64(3)")
				require.NoError(t, c.ValidateInsert())
				assert.Equal(t, []time.Time{v}, c.Data())
			}
		})
	}
}

// The type of a member of a Dynamic is of SetType too.
func TestDynamicDatePrecision(t *testing.T) {
	member := date64()
	member.SetType([]byte("DateTime64(3)"))
	col := NewDynamic(member)
	require.NoError(t, col.AppendAny(time.UnixMilli(1234)))
	require.ErrorContains(t, col.ValidateInsert(), "SetPrecision(3)")

	col.Reset()
	member.SetPrecision(3)
	require.NoError(t, col.AppendAny(time.UnixMilli(1234)))
	require.NoError(t, col.ValidateInsert())
	assert.Equal(t, time.UnixMilli(1234).UTC(), member.Row(0))
}

// Raw ticks are those of the type, and a NULL has none.
func TestDateRawTicksOfAnyPrecision(t *testing.T) {
	raw := New[types.DateTime64]()
	raw.Append(1234)
	setType(t, raw, "DateTime64(3)")
	require.NoError(t, raw.ValidateInsert())
	assert.Equal(t, types.DateTime64(1234), raw.Row(0))

	date := date64()
	require.NoError(t, date.AppendAny(types.DateTime64(1234)))
	setType(t, date, "DateTime64(3)")
	require.NoError(t, date.ValidateInsert())
	assert.Equal(t, time.UnixMilli(1234).UTC(), date.Row(0))

	nullable := date64().Nullable()
	ticks := types.DateTime64(1234)
	for _, v := range []any{nil, ticks, &ticks} {
		require.NoError(t, nullable.AppendAny(v))
	}
	setType(t, nullable, "Nullable(DateTime64(3))")
	require.NoError(t, nullable.ValidateInsert())
	assert.Equal(t, time.UnixMilli(1234).UTC(), nullable.Row(1))
	assert.Equal(t, time.UnixMilli(1234).UTC(), nullable.Row(2))
}
