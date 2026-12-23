package readerwriter

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type onlyReader struct{ io.Reader }

func TestStringLengths(t *testing.T) {
	reader := func(n uint64, data string) *Reader {
		b := append(binary.AppendUvarint(nil, n), data...)
		return NewReader(onlyReader{bytes.NewReader(b)})
	}
	for _, n := range []uint64{1<<40 + 1, 1 << 63, 1<<64 - 1, 1 << 39} {
		_, err := reader(n, "abc").ByteString()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		_, err = reader(n, "abc").ReadBytes(nil)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}
	for _, size := range []int{1, maxStringChunk - 1, maxStringChunk, maxStringChunk + 1, 5*maxStringChunk + 7} {
		want := strings.Repeat("x", size-1) + "y"
		got, err := reader(uint64(size), want).ByteString()
		require.NoError(t, err)
		assert.True(t, want == string(got))
		got, err = reader(uint64(size), want).ReadBytes(make([]byte, 0, 10))
		require.NoError(t, err)
		assert.True(t, want == string(got))
		_, err = reader(uint64(size)+1, want).ByteString()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}
}
