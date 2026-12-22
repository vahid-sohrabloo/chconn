package column

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

const sizeStream = helper.DbmsMinRevisionWithStringSizeStream

// encodeSizeStream lays vals out as from revision 54492.
func encodeSizeStream(vals []string) []byte {
	var b []byte
	end := 0
	for _, v := range vals {
		end += len(v)
		b = binary.LittleEndian.AppendUint64(b, uint64(end))
	}
	for _, v := range vals {
		b = append(b, v...)
	}
	return b
}

func revisionReader(r *readerwriter.Reader, revision uint64) *readerwriter.Reader {
	r.SetRevision(revision)
	return r
}

// writeColumn returns what col writes for a server of the given revision.
func writeColumn(t *testing.T, col ColumnCore, revision uint64) []byte {
	t.Helper()
	var buf bytes.Buffer
	_, err := col.WriteTo(&readerwriter.RevisionWriter{Writer: &buf, Revision: revision})
	require.NoError(t, err)
	return buf.Bytes()
}

var sizeStreamValues = []string{"", "a", "", "hello", "é€", "", "last value"}

func TestStringReadSizeStream(t *testing.T) {
	data := encodeSizeStream(sizeStreamValues)
	for name, r := range map[string]*readerwriter.Reader{
		"bytes":    readerwriter.NewReader(bytes.NewReader(data)),
		"plain":    plainReader(data),
		"buffered": readerwriter.NewReader(bufio.NewReaderSize(bytes.NewReader(data), 16)),
	} {
		c, err := readStrings(revisionReader(r, sizeStream), len(sizeStreamValues))
		require.NoError(t, err, name)
		require.Equal(t, sizeStreamValues, c.Data(), name)
		for i, v := range sizeStreamValues {
			require.Equal(t, v, c.Row(i), name)
		}
		// Nothing is left unread.
		_, err = r.ReadByte()
		require.ErrorIs(t, err, io.EOF, name)
	}
}

func TestStringReadSizeStreamZeroRows(t *testing.T) {
	c, err := readStrings(revisionReader(readerwriter.NewReader(bytes.NewReader(nil)), sizeStream), 0)
	require.NoError(t, err)
	require.Equal(t, 0, c.NumRow())
	require.Empty(t, writeColumn(t, c, sizeStream))
	require.Empty(t, writeColumn(t, c, 0))
}

// The same column reads blocks of both layouts, and writes each in both.
func TestStringLayouts(t *testing.T) {
	c := NewString()
	other := []string{"x", "", "yz"}
	for _, block := range []struct {
		revision uint64
		vals     []string
	}{
		{sizeStream, sizeStreamValues},
		{0, other},
		{sizeStream + 1, other},
		{sizeStream - 1, sizeStreamValues},
		{sizeStream, nil},
	} {
		data := encodeStrings(block.vals)
		if block.revision >= sizeStream {
			data = encodeSizeStream(block.vals)
		}
		c.setReader(revisionReader(readerwriter.NewReader(bytes.NewReader(data)), block.revision))
		require.NoError(t, c.ReadRaw(len(block.vals)))
		require.Equal(t, block.vals, c.Data())
		require.Equal(t, encodeSizeStream(block.vals), writeColumn(t, c, sizeStream))
		require.Equal(t, encodeStrings(block.vals), writeColumn(t, c, sizeStream-1))
		var plain bytes.Buffer
		_, err := c.WriteTo(&plain)
		require.NoError(t, err)
		require.Equal(t, encodeStrings(block.vals), plain.Bytes())
	}
}

// Changes after a read keep the values right in either layout.
func TestStringChangesAfterRead(t *testing.T) {
	for _, revision := range []uint64{0, sizeStream} {
		read := func() *String {
			data := encodeStrings(sizeStreamValues)
			if revision >= sizeStream {
				data = encodeSizeStream(sizeStreamValues)
			}
			c, err := readStrings(revisionReader(readerwriter.NewReader(bytes.NewReader(data)), revision), len(sizeStreamValues))
			require.NoError(t, err)
			return c
		}
		check := func(c *String, want []string) {
			t.Helper()
			require.Equal(t, want, c.Data(), "revision %d", revision)
			require.Equal(t, len(want), c.NumRow())
			var got []string
			c.Each(func(_ int, b []byte) bool {
				got = append(got, string(b))
				return true
			})
			require.Equal(t, want, got)
			require.Equal(t, encodeSizeStream(want), writeColumn(t, c, sizeStream))
			require.Equal(t, encodeStrings(want), writeColumn(t, c, 0))
		}
		all := sizeStreamValues

		c := read()
		c.Append("new")
		c.AppendBytes([]byte("bytes"))
		c.AppendMulti("m1", "")
		check(c, append(append([]string{}, all...), "new", "bytes", "m1", ""))

		c = read()
		c.Delete(1, 4)
		check(c, []string{"", "é€", "", "last value"})
		c.Append("after")
		check(c, []string{"", "é€", "", "last value", "after"})

		c = read()
		c.Remove(4)
		check(c, all[:4])

		c = read()
		c.DeleteFunc(func(row int) bool { return row%2 == 0 })
		check(c, []string{"a", "hello", ""})

		c = read()
		c.startBatchDelete()
		c.batchDeleteKeep(1, 2)
		c.batchDeleteKeep(4, 6)
		c.endBatchDelete()
		check(c, []string{"a", "é€", ""})

		c = read()
		c.appendEmpty()
		check(c, append(append([]string{}, all...), ""))

		c = read()
		c.gather([]int{6, -1, 3, 3})
		check(c, []string{"last value", "", "hello", "hello"})

		c = read()
		c.Reset()
		c.Append("one")
		check(c, []string{"one"})
	}
}

// A column written to a server of one revision appends the next block in its
// layout, and still writes right to a server of the other.
func TestStringWriteThenAppend(t *testing.T) {
	c := NewString()
	c.Append("a")
	c.Append("bc")
	require.Equal(t, encodeSizeStream([]string{"a", "bc"}), writeColumn(t, c, sizeStream))
	c.Reset()
	require.True(t, c.bare)
	c.Append("d")
	require.Equal(t, []byte("d"), c.vals)
	require.Equal(t, encodeStrings([]string{"d"}), writeColumn(t, c, 0))
	require.Equal(t, encodeSizeStream([]string{"d"}), writeColumn(t, c, sizeStream))
	c.Reset()
	c.Append("e")
	require.Equal(t, encodeStrings([]string{"e"}), writeColumn(t, c, 0))
	c.Reset()
	require.False(t, c.bare)
}

func TestStringReadSizeStreamCorrupt(t *testing.T) {
	sizes := func(ends ...uint64) []byte {
		var b []byte
		for _, e := range ends {
			b = binary.LittleEndian.AppendUint64(b, e)
		}
		return b
	}
	for name, tc := range map[string]struct {
		data []byte
		rows int
		eof  bool
	}{
		"decreasing":      {append(sizes(2, 1, 3), "abc"...), 3, false},
		"past the data":   {append(sizes(1, 5), "abc"...), 2, true},
		"sizes cut short": {sizes(1, 2)[:12], 2, true},
		"no bytes":        {sizes(1), 1, true},
		"huge":            {append(sizes(1, math.MaxInt64), "ab"...), 2, true},
		"past int":        {append(sizes(1, math.MaxUint64), "ab"...), 2, false},
		"rows past data":  {sizes(1), 1 << 40, true},
	} {
		for _, r := range []*readerwriter.Reader{readerwriter.NewReader(bytes.NewReader(tc.data)), plainReader(tc.data)} {
			_, err := readStrings(revisionReader(r, sizeStream), tc.rows)
			require.Error(t, err, name)
			if tc.eof {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, name)
			}
		}
	}
}

// A size far past the data allocates about what the data holds, not the size.
func TestStringReadSizeStreamHugeSizeBounded(t *testing.T) {
	data := append(binary.LittleEndian.AppendUint64(nil, 1<<40), "abc"...)
	c, err := readStrings(revisionReader(plainReader(data), sizeStream), 1)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.LessOrEqual(t, cap(c.vals), 2*maxStringChunk)
}

// Every nested String the server sends in the size stream layout reads and
// writes in it, while the dictionary of a LowCardinality column and a JSON
// column sent as strings keep the layout of before.
func TestStringLayoutNested(t *testing.T) {
	for _, tc := range []struct {
		chType string
		values []any
	}{
		{"Array(String)", []any{[]string{"a", ""}, []string{}, []string{"bcd"}}},
		{"Array(Array(String))", []any{[][]string{{"a"}, {}}, [][]string{{"b", "c"}}}},
		{"Nullable(String)", []any{"a", nil, "", "xyz"}},
		{"Array(Nullable(String))", []any{[]*string{new("a"), nil}, []*string{}}},
		{"Map(String, String)", []any{map[string]string{"k": "v"}, map[string]string{}}},
		{"Map(String, Array(String))", []any{map[string][]string{"k": {"v", ""}}}},
		{"Tuple(String, UInt8, Array(String))", []any{[]any{"a", uint8(1), []string{"x"}}, []any{"", uint8(2), []string{}}}},
		{"Variant(String, UInt64)", []any{"a", uint64(1), nil, ""}},
		{"Dynamic", []any{"a", int64(1), nil, "bc"}},
		{"LowCardinality(String)", []any{"a", "b", "a", ""}},
		{"LowCardinality(Nullable(String))", []any{"a", nil, "a"}},
		{"Array(LowCardinality(String))", []any{[]string{"a", "b"}, []string{"a"}}},
		{"Map(LowCardinality(String), String)", []any{map[string]string{"k": "v"}}},
	} {
		col := kindsColumn(t, kindsCase{chType: tc.chType}, tc.values)
		prefix, _ := columnData(t, col)
		old := writeColumn(t, col, 0)
		data := writeColumn(t, col, sizeStream)
		if bytes.Contains([]byte(tc.chType), []byte("LowCardinality")) && !bytes.Contains([]byte(tc.chType), []byte("Map")) {
			require.Equal(t, old, data, "%s: a dictionary keeps the old layout", tc.chType)
		} else {
			require.NotEqual(t, old, data, tc.chType)
		}
		for _, rev := range []uint64{0, sizeStream} {
			block := old
			if rev == sizeStream {
				block = data
			}
			got, err := ColumnByType([]byte(tc.chType), 0, false, false, "")
			require.NoError(t, err)
			require.NoError(t, got.SetColumnHeader(ColumnHeader{ChType: []byte(tc.chType)}))
			r := revisionReader(readerwriter.NewReader(bytes.NewReader(append(append([]byte{}, prefix...), block...))), rev)
			require.NoError(t, got.ReadHeader(r, shared.EmptyServerInfo()), tc.chType)
			require.NoError(t, got.ReadRaw(len(tc.values)), tc.chType)
			_, err = r.ReadByte()
			require.ErrorIs(t, err, io.EOF, "%s: all read", tc.chType)
			requireRows(t, col, got)
			// Written back to either server, the bytes are those it sends.
			require.Equal(t, old, writeColumn(t, got, 0), tc.chType)
			require.Equal(t, data, writeColumn(t, got, sizeStream), tc.chType)
		}
	}
}

func BenchmarkStringReadSizeStream(b *testing.B) {
	const rows = 65536
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = strconv.Itoa(i * 7919)
	}
	data := encodeSizeStream(vals)
	br := bytes.NewReader(data)
	buf := bufio.NewReaderSize(br, 1<<16)
	c := NewString()
	c.setReader(revisionReader(readerwriter.NewReader(buf), sizeStream))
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

func BenchmarkStringWriteSizeStream(b *testing.B) {
	const rows = 65536
	c := NewString()
	for i := range rows {
		c.Append(strconv.Itoa(i * 7919))
	}
	w := &readerwriter.RevisionWriter{Writer: io.Discard, Revision: sizeStream}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.WriteTo(w); err != nil {
			b.Fatal(err)
		}
	}
}

// The buffers of a String column are reused from block to block.
func TestStringReadAllocs(t *testing.T) {
	const rows = 1000
	for _, revision := range []uint64{0, helper.DbmsMinRevisionWithStringSizeStream} {
		src := NewString()
		for i := range rows {
			src.Append(strconv.Itoa(i))
		}
		var data bytes.Buffer
		_, err := src.WriteTo(&readerwriter.RevisionWriter{Writer: &data, Revision: revision})
		require.NoError(t, err)

		in := bytes.NewReader(nil)
		r := readerwriter.NewReader(in)
		r.SetRevision(revision)
		col := NewString()
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("String")}))
		require.NoError(t, col.ReadHeader(r, shared.EmptyServerInfo()))
		read := func() {
			in.Reset(data.Bytes())
			if err := col.ReadRaw(rows); err != nil {
				t.Fatal(err)
			}
		}
		read()
		assert.Zero(t, testing.AllocsPerRun(20, read), "revision %d", revision)
		assert.Equal(t, "999", col.Row(rows-1))
	}
}
