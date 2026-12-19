package column

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func u64Bytes(v uint64) []byte {
	return binary.LittleEndian.AppendUint64(nil, v)
}

func TestVariantReadHeaderDiscriminatorsMode(t *testing.T) {
	newCol := func() *Variant {
		c := NewVariant(New[int64](), NewString())
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(Int64, String)")}))
		return c
	}
	c := newCol()
	require.NoError(t, c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(0))), &shared.ServerInfo{}))

	c = newCol()
	err := c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(1))), &shared.ServerInfo{})
	require.EqualError(t, err, "Variant: compact discriminators are not supported; set use_compact_variant_discriminators_in_merge_tree=0")

	c = newCol()
	err = c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(7))), &shared.ServerInfo{})
	require.EqualError(t, err, "Variant: unknown discriminators mode 7")
}

func dynamicHeaderBytes(version uint64, extra ...byte) []byte {
	b := u64Bytes(version)
	b = append(b, extra...)
	return append(b, u64Bytes(0)...) // Variant discriminators mode
}

func TestDynamicReadHeaderVersion(t *testing.T) {
	read := func(b []byte) error {
		c := NewDynamic()
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
		return c.ReadHeader(readerwriter.NewReader(bytes.NewReader(b)), &shared.ServerInfo{})
	}
	require.NoError(t, read(dynamicHeaderBytes(1, 32, 0)), "V1: max_types, then no types")
	require.NoError(t, read(dynamicHeaderBytes(2, 0)), "V2: no types")
	require.ErrorContains(t, read(dynamicHeaderBytes(3, 0)),
		"output_format_native_use_flattened_dynamic_and_json_serialization")
	require.ErrorContains(t, read(dynamicHeaderBytes(0, 0, 0)), "unknown serialization version 0")
	require.ErrorContains(t, read(dynamicHeaderBytes(9, 0, 0)), "unknown serialization version 9")
}

func TestDynamicReadHeaderNotDynamic(t *testing.T) {
	c := NewDynamic()
	require.NotPanics(t, func() {
		err := c.ReadHeader(readerwriter.NewReader(bytes.NewReader(dynamicHeaderBytes(2, 0))), &shared.ServerInfo{})
		require.ErrorContains(t, err, "not a Dynamic type")
	})
}

// streamReader hides the input's length from Reader.CheckLen, as a network
// connection does.
func streamReader(b []byte) *readerwriter.Reader {
	return readerwriter.NewReader(bufio.NewReader(bytes.NewReader(b)))
}

func TestDynamicReadHeaderHugeTypeName(t *testing.T) {
	for _, n := range []uint64{maxDynamicTypeNameLen + 1, 1 << 62} {
		b := u64Bytes(2)
		b = binary.AppendUvarint(b, 1) // one type
		b = binary.AppendUvarint(b, n) // the length of its name
		c := NewDynamic()
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
		require.NotPanics(t, func() {
			err := c.ReadHeader(streamReader(b), &shared.ServerInfo{})
			require.ErrorContains(t, err, "type name length")
			require.NotErrorIs(t, err, io.ErrUnexpectedEOF, "a limit, not short data")
		})
	}
}

func TestDynamicReadHeaderTooManyTypes(t *testing.T) {
	b := u64Bytes(2)
	b = binary.AppendUvarint(b, 300)
	for i := range 300 {
		b = binary.AppendUvarint(b, uint64(len(fmt.Sprintf("FixedString(%d)", i+1))))
		b = fmt.Appendf(b, "FixedString(%d)", i+1)
	}
	b = append(b, u64Bytes(0)...)
	c := NewDynamic()
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	require.NotPanics(t, func() {
		err := c.ReadHeader(streamReader(b), &shared.ServerInfo{})
		require.ErrorContains(t, err, "300 types")
		require.NotErrorIs(t, err, io.ErrUnexpectedEOF, "a limit, not short data")
	})
}

func TestJSONReadHeaderTooManyDynamicPaths(t *testing.T) {
	b := u64Bytes(jsonObjectV2SerializationVersion)
	b = binary.AppendUvarint(b, maxJSONDynamicPaths+1)
	c := NewJSON()
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("JSON")}))
	err := c.ReadHeader(streamReader(b), &shared.ServerInfo{})
	require.ErrorContains(t, err, "10001 dynamic paths")
	require.NotErrorIs(t, err, io.ErrUnexpectedEOF, "a limit, not short data")
}

// A value goes to the member of its own Go type before a member that only
// converts it: an int64 is an Int64, not a Date of int64 seconds or a Decimal
// of int64 units.
func TestVariantAppendAnyPrefersExactType(t *testing.T) {
	for _, tc := range []struct {
		chType string
		cols   []ColumnCore
	}{
		{"Variant(Date, Int64)", []ColumnCore{NewDate[types.Date](), New[int64]()}},
		{"Variant(DateTime, Int64)", []ColumnCore{NewDate[types.DateTime](), New[int64]()}},
		{"Variant(Decimal(18, 2), Int64)", []ColumnCore{New[types.Decimal64](), New[int64]()}},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			c := NewVariant(tc.cols...)
			require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte(tc.chType)}))
			require.NoError(t, c.AppendAny(int64(5)))
			assert.Equal(t, int64(5), c.RowAny(0))
			require.NoError(t, c.ValidateInsert())
		})
	}

	// A value no member holds as its own type still goes to one that converts it.
	c := NewVariant(NewDate[types.Date](), NewString())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(Date, String)")}))
	require.NoError(t, c.AppendAny(int64(86400)))
	assert.Equal(t, types.Date(1), c.RowAny(0))
}

func TestVariantAppendAnyNilAndConvertedValues(t *testing.T) {
	// nil is NULL.
	c := NewVariant(NewDate[types.Date](), New[int64]())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(Date, Int64)")}))
	require.NoError(t, c.AppendAny(nil))
	assert.True(t, c.RowIsNil(0))
	require.NoError(t, c.ValidateInsert())

	// A time.Time is no member's own type, so it goes to the first member that
	// converts it: Date sorts before DateTime.
	c = NewVariant(NewDate[types.Date](), NewDate[types.DateTime]())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(Date, DateTime)")}))
	require.NoError(t, c.AppendAny(time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)))
	idx, _ := c.RowPos(0)
	assert.Equal(t, "Date", c.Columns()[idx].FullType())

	// A string goes to String; FixedString takes only a [N]byte.
	c = NewVariant(NewFixedString(3), NewString())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(FixedString(3), String)")}))
	require.NoError(t, c.AppendAny("abcdef"))
	require.NoError(t, c.AppendAny([3]byte{'a', 'b', 'c'}))
	idx, _ = c.RowPos(0)
	assert.Equal(t, "String", c.Columns()[idx].FullType())
	idx, _ = c.RowPos(1)
	assert.Equal(t, "FixedString(3)", c.Columns()[idx].FullType())
	require.NoError(t, c.ValidateInsert())
}
