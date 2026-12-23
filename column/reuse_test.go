package column

import (
	"bytes"
	"encoding/binary"
	"io"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

func readBlock(t testing.TB, c ColumnCore, rows int, data []byte) {
	t.Helper()
	require.NoError(t, c.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), &shared.ServerInfo{}))
	require.NoError(t, c.ReadRaw(rows))
}

func uint64Block(first, rows uint64) []byte {
	var b []byte
	for i := range rows {
		b = binary.LittleEndian.AppendUint64(b, first+i)
	}
	return b
}

// A column reads block after block into the same memory, also when a block is
// smaller than the one before.
func TestBaseReusesMemory(t *testing.T) {
	c := New[uint64]()
	readBlock(t, c, 100, uint64Block(0, 100))
	first := &c.Data()[0]
	kept := c.Read(nil)
	for i, rows := range []uint64{100, 10, 0, 100, 60} {
		from := uint64(1000 * (i + 1))
		readBlock(t, c, int(rows), uint64Block(from, rows))
		assert.Equal(t, int(rows), c.NumRow())
		if rows > 0 {
			assert.Same(t, first, &c.Data()[0])
			assert.Equal(t, from, c.Row(0))
			assert.Equal(t, from+rows-1, c.Row(int(rows)-1))
		}
	}
	assert.Equal(t, uint64(99), kept[99], "Read copies")

	block := uint64Block(5, 1000)
	r := bytes.NewReader(block)
	reader := readerwriter.NewReader(r)
	require.NoError(t, c.ReadHeader(reader, &shared.ServerInfo{}))
	require.NoError(t, c.ReadRaw(1000))
	assert.Zero(t, testing.AllocsPerRun(20, func() {
		r.Reset(block)
		if err := c.ReadRaw(1000); err != nil {
			t.Fatal(err)
		}
	}))
}

// A block that ends early leaves no rows, of this block or the last one.
func TestFailedReadLeavesNoRows(t *testing.T) {
	numbers, fixed := New[uint64](), NewFixedString(8)
	for _, c := range []ColumnCore{numbers, fixed} {
		readBlock(t, c, 2, uint64Block(1, 2))
		// Not a bytes.Reader, whose length would tell at once.
		short := struct{ io.Reader }{bytes.NewReader(uint64Block(9, 1))}
		require.NoError(t, c.ReadHeader(readerwriter.NewReader(short), &shared.ServerInfo{}))
		require.Error(t, c.ReadRaw(2))
		assert.Equal(t, 0, c.NumRow())
	}
	assert.Empty(t, numbers.Data())
}

// Rows of arrays, strings and nullable values are copies: they stay as they
// are when the next block is read.
func TestRowsOutliveTheirBlock(t *testing.T) {
	block := func(first uint64) []byte {
		b := uint64Block(3, 1) // one row of three elements
		return append(b, uint64Block(first, 3)...)
	}
	c := New[uint64]().Array()
	readBlock(t, c, 1, block(1))
	row, data := c.Row(0), c.Data()
	readBlock(t, c, 1, block(100))
	assert.Equal(t, []uint64{1, 2, 3}, row)
	assert.Equal(t, [][]uint64{{1, 2, 3}}, data)

	n := New[uint64]().Nullable()
	readBlock(t, n, 2, append([]byte{0, 1}, uint64Block(1, 2)...))
	p, all := n.RowP(0), n.DataP()
	readBlock(t, n, 2, append([]byte{0, 0}, uint64Block(100, 2)...))
	assert.Equal(t, uint64(1), *p)
	assert.Equal(t, uint64(1), *all[0])
	assert.Nil(t, all[1])
}

// Memory given to ReadFromBytes, which can be a file mapped for reading, is
// never written to when the column is used again.
func TestReadFromBytesMemoryIsNotReused(t *testing.T) {
	data := uint64Block(1, 100)
	before := slices.Clone(data)
	for name, use := range map[string]func(c *Base[uint64]){
		"read":         func(c *Base[uint64]) { readBlock(t, c, 50, uint64Block(7, 50)) },
		"append":       func(c *Base[uint64]) { c.Reset(); c.Append(7) },
		"remove":       func(c *Base[uint64]) { c.Remove(1); c.Append(7) },
		"delete":       func(c *Base[uint64]) { c.Delete(0, 1) },
		"set":          func(c *Base[uint64]) { c.SetAt(0, 7) },
		"gather twice": func(c *Base[uint64]) { c.gather([]int{1, 0}); c.gather([]int{1, 0}); c.gather([]int{0, 1}) },
	} {
		c := New[uint64]()
		_, err := c.ReadFromBytes(100, data)
		require.NoError(t, err)
		use(c)
		assert.Equal(t, before, data, name)
	}

	text := []byte("\x01a\x02bc\x01d")
	beforeText := slices.Clone(text)
	for name, use := range map[string]func(c *String){
		"read":              func(c *String) { readBlock(t, c, 1, []byte("\x01z")) },
		"append":            func(c *String) { c.Reset(); c.Append("z") },
		"remove and append": func(c *String) { c.Remove(1); c.Append("z") },
		"delete":            func(c *String) { c.Delete(0, 1) },
		"delete func":       func(c *String) { c.DeleteFunc(func(row int) bool { return row == 0 }) },
		"gather twice":      func(c *String) { c.gather([]int{2, 0}); c.gather([]int{1, 0}); c.gather([]int{0, 1}) },
	} {
		c := NewString()
		_, err := c.ReadFromBytes(3, text)
		require.NoError(t, err)
		use(c)
		assert.Equal(t, beforeText, text, name)
	}
}

// A type name of a Dynamic is kept with its column in the pool, not in memory
// that the next block is read into.
func TestDynamicTypeNamesAreNotReused(t *testing.T) {
	first, second, dst := NewDynamic(), NewDynamic(), NewDynamic()
	first.AppendMulti("a", int64(1))
	second.AppendMulti(uint8(1), float32(2))
	roundTripDynamicJSON(t, first, dst)
	held := slices.Clone(dst.variant.columns)
	names := make([]string, len(held))
	for i, col := range held {
		names[i] = string(col.Type())
	}
	dst.Reset()
	roundTripDynamicJSON(t, second, dst)
	for i, col := range held {
		assert.Equal(t, names[i], string(col.Type()))
	}
}
