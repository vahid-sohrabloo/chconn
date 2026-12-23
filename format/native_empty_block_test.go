package format_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/format"
)

// A block of no rows holds only the names and types of its columns, also of
// types with a serialization prefix.
func TestNativeEmptyBlockWithPrefix(t *testing.T) {
	const chType = "LowCardinality(String)"
	newColumn := func(rows int) *column.LowCardinality[string] {
		col := column.NewString().LowCardinality()
		col.SetName([]byte("lc"))
		col.SetType([]byte(chType))
		for range rows {
			col.Append("x")
		}
		return col
	}
	var empty bytes.Buffer
	require.NoError(t, format.NewNativeWriter(&empty).WriteBlock(newColumn(0)))
	assert.Equal(t, "\x01\x00\x02lc\x16"+chType, empty.String())

	var file bytes.Buffer
	w := format.NewNativeWriter(&file)
	for _, rows := range []int{2, 0, 1} {
		require.NoError(t, w.WriteBlock(newColumn(rows)))
	}
	data := file.Bytes()
	reader := format.NewNativeReader()
	r := bytes.NewReader(data)
	for _, rows := range []int{2, 0, 1} {
		cols, err := reader.ReadBlock(r, nil)
		require.NoError(t, err)
		assert.Equal(t, rows, cols[0].NumRow())
	}
	_, err := reader.ReadBlock(r, nil)
	require.ErrorIs(t, err, io.EOF)

	r, into := bytes.NewReader(data), newColumn(0)
	for _, rows := range []int{2, 0, 1} {
		require.NoError(t, reader.ReadBlockInto(r, nil, into))
		assert.Equal(t, rows, into.NumRow())
	}

	br := format.OpenBytes(data)
	for _, rows := range []int{2, 0, 1} {
		_, cols, err := br.ReadBlock()
		require.NoError(t, err)
		assert.Equal(t, rows, cols[0].NumRow())
	}
}

// The columns of an empty block can be read like any other, also of types that
// only know their members from the prefix.
func TestNativeEmptyBlockDynamic(t *testing.T) {
	for _, chType := range []string{"Dynamic", "JSON", "Variant(String, UInt8)", "Array(Dynamic)"} {
		data := append([]byte{1, 0, 1, 'c', byte(len(chType))}, chType...)
		fromStream, err := format.NewNativeReader().ReadBlock(bytes.NewReader(data), nil)
		require.NoError(t, err)
		_, fromBytes, err := format.OpenBytes(data).ReadBlock()
		require.NoError(t, err)
		for _, col := range []column.ColumnCore{fromStream[0], fromBytes[0]} {
			assert.Equal(t, 0, col.NumRow(), chType)
			if c, ok := col.(interface {
				Data() []any
				Read([]any) []any
			}); ok {
				assert.Empty(t, c.Data(), chType)
				assert.Empty(t, c.Read(nil), chType)
			}
		}
	}
}

// When a block ends early, no column keeps rows, of this block or the last one;
// at the end of the data they keep the last block.
func TestNativeReadIntoFails(t *testing.T) {
	block := func(a, b string) []byte {
		return []byte("\x02\x01\x01a\x06String" + a + "\x01b\x06String" + b)
	}
	newColumns := func() []column.ColumnCore { return []column.ColumnCore{column.NewString(), column.NewString()} }
	good := block("\x01x", "\x01y")
	bad := block("\x01z", "\x05y")
	reader := format.NewNativeReader()
	into := newColumns()
	r := bytes.NewReader(append(bytes.Clone(good), bad...))
	require.NoError(t, reader.ReadBlockInto(r, nil, into...))
	require.Error(t, reader.ReadBlockInto(r, nil, into...))
	for _, col := range into {
		assert.Equal(t, 0, col.NumRow())
	}
	r = bytes.NewReader(good)
	require.NoError(t, reader.ReadBlockInto(r, nil, into...))
	require.ErrorIs(t, reader.ReadBlockInto(r, nil, into...), io.EOF)
	assert.Equal(t, "y", into[1].(*column.String).Row(0))
}

// Data in memory that ends inside a column is not the end of the data.
func TestBytesReaderEndsInsideColumn(t *testing.T) {
	head := "\x02\x01\x01a\x06String\x01x\x01b\x16LowCardinality(String)"
	for _, rest := range []string{"", "\x01\x00\x00\x00\x00\x00\x00\x00"} {
		_, _, err := format.OpenBytes([]byte(head + rest)).ReadBlock()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NotErrorIs(t, err, io.EOF)

		path := filepath.Join(t.TempDir(), "block")
		require.NoError(t, os.WriteFile(path, []byte(head+rest), 0o600))
		fr, err := format.OpenFile(path)
		require.NoError(t, err)
		into := []column.ColumnCore{column.NewString(), column.NewString().LC()}
		_, err = fr.ReadBlockInto(into...)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, 0, into[0].NumRow())
		require.NoError(t, fr.Close())
	}
}

// A value that could not be appended is an error of the block, not a lost row.
func TestNativeWriteBlockAppendError(t *testing.T) {
	col := column.NewDynamic()
	col.SetName([]byte("d"))
	col.SetType([]byte("Dynamic"))
	col.Append(int64(1))
	col.Append(struct{}{})
	require.Error(t, format.NewNativeWriter(io.Discard).WriteBlock(col))
}
