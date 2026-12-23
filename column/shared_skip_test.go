package column

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// skipValue reads the same bytes, spends the same budget and meets the same
// limits as readValue.
func TestSkipSharedValue(t *testing.T) {
	list := func(elem string, n int, value ...byte) []byte {
		b := binary.AppendUvarint(append([]byte{0x1e}, sharedHex(t, elem)...), uint64(n))
		return append(b, bytes.Repeat(value, n)...)
	}
	values := map[string][]byte{
		"JSON":                  sharedJSONValue,
		"Array(JSON)":           append(append([]byte{0x1e}, sharedJSONValue[:14]...), append([]byte{1}, sharedJSONValue[14:]...)...),
		"Array(Dynamic)":        list("2b 08", 3, 0x01, 0x07),
		"Array(Point)":          list("2c 05 506f696e74", 3, make([]byte, 16)...),
		"Map(UInt8, UInt16)":    sharedHex(t, "27 01 02 02 01 0100 02 0200"),
		"Array(UInt8), long":    list("01", 1<<20, 1),
		"Array(Tuple(UInt8))":   list("1f 01 01", 1<<20+10, 1),
		"Array(Nothing), long":  list("00", 1<<20+10),
		"Array(Tuple(Nothing))": list("1f 01 00", 1<<20),
	}
	for _, tc := range sharedVariantCases {
		values[tc.name] = sharedHex(t, tc.hex)
	}
	limits := 0
	for name, data := range values {
		read, skip := newSharedReader(data, newJSONKeys(1), nil), newSharedReader(data, nil, nil)
		typ, err := read.readType(1)
		require.NoError(t, err, name)
		_, err = skip.readType(1)
		require.NoError(t, err, name)
		_, err = read.readValue(&typ)
		skipErr := skip.skipValue(&typ)
		assert.Equal(t, err, skipErr, name)
		assert.Equal(t, read.limitErr, skip.limitErr, name)
		if err != nil {
			limits++
			continue
		}
		assert.Empty(t, skip.data, name)
		assert.Equal(t, read.budget, skip.budget, name)
	}
	assert.Equal(t, 3, limits)
}

// The check of a large value allocates next to nothing.
func TestCheckSharedAllocates(t *testing.T) {
	d := NewDynamic()
	require.NoError(t, d.AppendAny(make([]uint8, 1<<20)))
	types := make(map[ColumnCore][]byte)
	data, err := d.appendShared(nil, 0, types)
	require.NoError(t, err)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, d.checkShared(data, 0, types))
	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<16))
}

// A Dynamic that is read again does not keep the columns of the last header.
func TestDynamicForgetsSentColumns(t *testing.T) {
	c := NewDynamic()
	require.NoError(t, c.AppendAny(int64(1)))
	block := new(bytes.Buffer)
	w := readerwriter.NewWriter()
	c.HeaderWriter(w)
	_, err := w.WriteTo(block)
	require.NoError(t, err)
	_, err = c.WriteTo(block)
	require.NoError(t, err)
	data := block.Bytes()

	read := NewDynamic()
	require.NoError(t, read.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	require.NoError(t, read.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), &shared.ServerInfo{}))
	require.NoError(t, read.ReadRaw(1))
	read.HeaderWriter(readerwriter.NewWriter())
	sent := read.sent
	require.NotEmpty(t, sent)
	require.NoError(t, read.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), &shared.ServerInfo{}))
	for _, col := range sent {
		assert.Nil(t, col)
	}

	require.NoError(t, read.ReadRaw(1))
	read.HeaderWriter(readerwriter.NewWriter())
	sent = read.sent
	require.NotEmpty(t, sent)
	read.Reset()
	require.NoError(t, read.AppendAny("x"))
	read.HeaderWriter(readerwriter.NewWriter())
	for _, col := range sent {
		assert.Nil(t, col)
	}
}
