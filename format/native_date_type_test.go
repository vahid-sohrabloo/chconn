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

	enum := column.New[uint8]()
	enum.SetType([]byte("Enum8('a' = 1)"))
	enum.Append(1)
	require.NoError(t, NewNativeWriter(&bytes.Buffer{}).WriteBlock(enum))
	price := column.New[int64]()
	price.SetType([]byte("Decimal(18,2)"))
	price.Append(125)
	require.NoError(t, NewNativeWriter(&bytes.Buffer{}).WriteBlock(price))
	wide := column.New[uint64]()
	wide.SetType([]byte("Enum8('a' = 1)"))
	wide.Append(1)
	require.NotPanics(t, func() { _ = NewNativeWriter(&bytes.Buffer{}).WriteBlock(wide) })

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
		{"Tuple(Variant(DateTime, UInt64), DateTime64(3, 'UTC'))", func(d date) column.ColumnCore {
			return column.NewTuple(column.NewVariant(column.New[uint32](), column.New[uint64]()), d)
		}, []any{uint64(5), v}},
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
