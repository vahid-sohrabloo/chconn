package format

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A Go type that is not the one of SetType, but has the same bytes, is written.
func TestWriteBlockOtherGoType(t *testing.T) {
	seconds := column.New[uint32]()
	seconds.SetName([]byte("t"))
	seconds.SetType([]byte("DateTime"))
	seconds.Append(1234)
	list := column.New[uint32]().Array()
	list.SetName([]byte("l"))
	list.SetType([]byte("Array(DateTime)"))
	list.Append([]uint32{1234})
	var buf bytes.Buffer
	require.NoError(t, NewNativeWriter(&buf).WriteBlock(seconds, list))
	columns, err := NewNativeReader().ReadBlock(&buf, shared.EmptyServerInfo())
	require.NoError(t, err)
	assert.Equal(t, int64(1234), columns[0].(*column.Date[types.DateTime]).Row(0).Unix())
	assert.Equal(t, int64(1234), columns[1].(*column.Array[time.Time]).Row(0)[0].Unix())

	// Any other error of the type is returned.
	seconds.SetType([]byte("Decimal(x, 2)"))
	require.ErrorContains(t, NewNativeWriter(&buf).WriteBlock(seconds), "invalid precision")
}

// A date after such a column still knows its type.
func TestWriteBlockDateAfterOtherGoType(t *testing.T) {
	type date = *column.Date[types.DateTime64]
	v := time.UnixMilli(1234).UTC()
	for _, tc := range []struct {
		chType string
		of     func(date) column.ColumnCore
		row    any
	}{
		{"Tuple(DateTime, DateTime64(3, 'UTC'))", func(d date) column.ColumnCore {
			return column.NewTuple(column.New[uint32](), d)
		}, []any{uint32(1), v}},
		{"Map(DateTime, DateTime64(3, 'UTC'))", func(d date) column.ColumnCore {
			return column.NewMap[uint32, time.Time](column.New[uint32](), d)
		}, map[uint32]time.Time{1: v}},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			write := func(d date) (*bytes.Buffer, error) {
				col := tc.of(d)
				col.SetType([]byte(tc.chType))
				require.NoError(t, col.AppendAny(tc.row))
				var buf bytes.Buffer
				err := NewNativeWriter(&buf).WriteBlock(col)
				return &buf, err
			}
			_, err := write(column.NewDate[types.DateTime64]())
			require.ErrorContains(t, err, "SetPrecision(3)")

			buf, err := write(column.NewDate[types.DateTime64]().SetPrecision(3))
			require.NoError(t, err)
			columns, err := NewNativeReader().ReadBlock(buf, shared.EmptyServerInfo())
			require.NoError(t, err)
			assert.Contains(t, string(columns[0].ToJSON(0, false, nil)), "1970-01-01 00:00:01.234")
		})
	}
}

// One member of another Go type is the one type that is left. With more it is not
// known which is which, and a value could get the type of another member.
func TestWriteBlockVariantOfOtherGoTypes(t *testing.T) {
	for _, tc := range []struct {
		chType string
		of     func() *column.Variant
		row    any
		want   string // empty if refused
	}{
		{"Variant(DateTime, String)", func() *column.Variant {
			return column.NewVariant(column.New[uint32](), column.NewString())
		}, uint32(1234), "1970-01-01"},
		{"Variant(Date, DateTime)", func() *column.Variant {
			return column.NewVariant(column.NewDate[types.Date](), column.NewDate[types.DateTime]())
		}, time.Unix(1234, 0), "1970-01-01"},
		{"Variant(DateTime, Int64)", func() *column.Variant {
			return column.NewVariant(column.New[uint32](), column.New[int64]())
		}, uint32(1234), "1970-01-01"},
		{"Variant(Date, DateTime)", func() *column.Variant {
			return column.NewVariant(column.NewDate[types.DateTime](), column.NewDate[types.Date]())
		}, time.Unix(1234, 0), ""},
		{"Variant(DateTime, IPv4)", func() *column.Variant {
			return column.NewVariant(column.New[uint32](), column.New[int32]())
		}, uint32(1234), ""},
		{"Variant(Date, DateTime64(3, 'UTC'))", func() *column.Variant {
			return column.NewVariant(column.New[uint16](), column.NewDate[types.DateTime64]())
		}, uint16(1), ""},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			v := tc.of()
			require.NoError(t, v.AppendAny(tc.row))
			for name, w := range map[string]struct {
				col    column.ColumnCore
				chType string
			}{
				"variant": {v, tc.chType},
				"tuple":   {column.NewTuple(v), "Tuple(" + tc.chType + ")"},
			} {
				w.col.SetType([]byte(w.chType))
				for range 2 { // the second time the members have had a type
					var buf bytes.Buffer
					err := NewNativeWriter(&buf).WriteBlock(w.col)
					if tc.want == "" {
						require.ErrorContains(t, err, "cannot tell which member is which type of "+tc.chType, name)
						assert.Zero(t, buf.Len())
						continue
					}
					require.NoError(t, err, name)
					columns, err := NewNativeReader().ReadBlock(&buf, shared.EmptyServerInfo())
					require.NoError(t, err, name)
					assert.Contains(t, string(columns[0].ToJSON(0, false, nil)), tc.want, name)
				}
			}
		})
	}
}

// The type of a file is that of SetType on the column, also for a date inside it.
func TestWriteBlockDateInAnotherColumn(t *testing.T) {
	type date = *column.Date[types.DateTime64]
	v := time.UnixMilli(1234).UTC()
	for _, tc := range []struct {
		chType string
		of     func(date) column.ColumnCore
		row    any
	}{
		{"DateTime64(3, 'UTC')", func(d date) column.ColumnCore { return d }, v},
		{"Nullable(DateTime64(3, 'UTC'))", func(d date) column.ColumnCore { return d.Nullable() }, v},
		{"Array(DateTime64(3, 'UTC'))", func(d date) column.ColumnCore { return d.Array() }, []time.Time{v}},
		{"Map(UInt8, DateTime64(3, 'UTC'))", func(d date) column.ColumnCore {
			return column.NewMap[uint8, time.Time](column.New[uint8](), d)
		}, map[uint8]time.Time{1: v}},
		{"Tuple(UInt8, DateTime64(3, 'UTC'))", func(d date) column.ColumnCore {
			return column.NewTuple(column.New[uint8](), d)
		}, []any{uint8(1), v}},
		{"Variant(DateTime64(3, 'UTC'), UInt8)", func(d date) column.ColumnCore {
			return column.NewVariant(d, column.New[uint8]())
		}, v},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			write := func(d date) (*bytes.Buffer, error) {
				col := tc.of(d)
				col.SetName([]byte("d"))
				col.SetType([]byte(tc.chType))
				require.NoError(t, col.AppendAny(tc.row))
				var buf bytes.Buffer
				err := NewNativeWriter(&buf).WriteBlock(col)
				return &buf, err
			}
			buf, err := write(column.NewDate[types.DateTime64]())
			require.ErrorContains(t, err, "SetPrecision(3)")
			assert.Zero(t, buf.Len())

			buf, err = write(column.NewDate[types.DateTime64]().SetPrecision(3))
			require.NoError(t, err)
			columns, err := NewNativeReader().ReadBlock(buf, shared.EmptyServerInfo())
			require.NoError(t, err)
			assert.Contains(t, string(columns[0].ToJSON(0, false, nil)), "1970-01-01 00:00:01.234")
		})
	}
}
