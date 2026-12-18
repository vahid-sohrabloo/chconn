package column

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

func encodeStrings(vals []string) []byte {
	var b []byte
	for _, v := range vals {
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
	}
	return b
}

func readStrings(r *readerwriter.Reader, num int) (*String, error) {
	c := NewString()
	c.setReader(r)
	err := c.ReadRaw(num)
	return c, err
}

// plainReader hides the reader's type, so ReadRaw reads it value by value.
func plainReader(b []byte) *readerwriter.Reader {
	return readerwriter.NewReader(struct{ io.Reader }{bytes.NewReader(b)})
}

func TestStringReadRawBuffered(t *testing.T) {
	var vals []string
	for i := range 300 {
		switch i % 5 {
		case 0:
			vals = append(vals, "")
		case 1:
			vals = append(vals, strings.Repeat("x", 128+i)) // two-byte length
		case 2:
			vals = append(vals, strings.Repeat("y", 20000+i)) // three-byte length, longer than the window
		default:
			vals = append(vals, strconv.Itoa(i)+"é")
		}
	}
	data := encodeStrings(vals)

	readers := map[string]func([]byte) *readerwriter.Reader{
		"bufio16": func(b []byte) *readerwriter.Reader {
			return readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(b), 16))
		},
		"bufio4096": func(b []byte) *readerwriter.Reader {
			return readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(b), 4096))
		},
		"compress": func(b []byte) *readerwriter.Reader {
			var w bytes.Buffer
			cw := readerwriter.NewCompressWriter(&w, byte(readerwriter.CompressChecksum))
			// several compressed blocks so entries straddle block ends
			for len(b) > 0 {
				n := min(len(b), 1000)
				_, err := cw.Write(b[:n])
				require.NoError(t, err)
				b = b[n:]
				require.NoError(t, cw.(interface{ Flush() error }).Flush())
			}
			r := readerwriter.NewReader(&w)
			r.SetCompress(true)
			return r
		},
	}

	ref, err := readStrings(plainReader(data), len(vals))
	require.NoError(t, err)
	require.Equal(t, vals, ref.Data())

	for name, mk := range readers {
		t.Run(name, func(t *testing.T) {
			c, err := readStrings(mk(data), len(vals))
			require.NoError(t, err)
			require.Equal(t, vals, c.Data())
			require.Equal(t, ref.vals, c.vals)
			require.Equal(t, ref.pos, c.pos)

			// a second block reuses the column
			c.setReader(mk(data))
			require.NoError(t, c.ReadRaw(len(vals)))
			require.Equal(t, vals, c.Data())

			for _, cut := range []int{0, 1, 2, 5, 130, 131, 20000, len(data) / 2, len(data) - 1} {
				_, refErr := readStrings(plainReader(data[:cut]), len(vals))
				_, gotErr := readStrings(mk(data[:cut]), len(vals))
				require.Error(t, gotErr, "cut %d", cut)
				if name == "compress" {
					// the compress reader reports a stream that ends between blocks as io.EOF
					continue
				}
				require.Equal(t, refErr.Error(), gotErr.Error(), "cut %d", cut)
			}
		})
	}
}

func TestStringReadRawHugeLength(t *testing.T) {
	// a length far beyond the data must fail without allocating it
	data := binary.AppendUvarint(nil, 1<<40)
	data = append(data, "abc"...)
	_, err := readStrings(readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(data), 16)), 1)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestStringReadRawLengthAboveMaxInt32(t *testing.T) {
	// on 32-bit targets int(1<<40) is 0, which must not read as an empty string
	data := binary.AppendUvarint(nil, 1<<40)
	data = append(data, "abc"...)
	for name, r := range map[string]*readerwriter.Reader{
		"bufio16": readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(data), 16)),
		"plain":   plainReader(data),
	} {
		_, err := readStrings(r, 1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, name)
	}
}

func TestStringReadRawNonMinimalLength(t *testing.T) {
	// "", "a" with a two-byte length prefix (81 00), "b"
	data := []byte{0x00, 0x81, 0x00, 'a', 0x01, 'b'}
	for name, r := range map[string]*readerwriter.Reader{
		"bufio16": readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(data), 16)),
		"plain":   plainReader(data),
	} {
		c, err := readStrings(r, 3)
		require.NoError(t, err, name)
		require.Equal(t, []string{"", "a", "b"}, c.Data(), name)
		// vals keeps minimal prefixes, which Delete relies on
		require.Equal(t, []byte{0x00, 0x01, 'a', 0x01, 'b'}, c.vals, name)
		c.Delete(1, 2)
		require.Equal(t, []string{"", "b"}, c.Data(), name)
		require.Equal(t, []byte{0x00, 0x01, 'b'}, c.vals, name)
	}
}

func BenchmarkStringReadRaw(b *testing.B) {
	const rows = 65536
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = strconv.Itoa(i * 7919)
	}
	data := encodeStrings(vals)
	br := bytes.NewReader(data)
	buf := bufio.NewReaderSize(br, 1<<16)
	c := NewString()
	c.setReader(readerwriter.NewReader(buf))
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		br.Reset(data)
		buf.Reset(br)
		if err := c.ReadRaw(rows); err != nil {
			b.Fatal(err)
		}
	}
}
