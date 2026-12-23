package column

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// stream hides how many bytes are left, as a connection does.
type stream struct{ io.Reader }

// silent is a connection on which nothing more comes.
type silent struct{ t *testing.T }

func (s silent) Read([]byte) (int, error) {
	s.t.Error("a read waits for bytes that never come")
	return 0, io.EOF
}

var lengthTypes = []string{
	"UInt8", "Int64", "Decimal(76, 3)", "DateTime64(3)", "FixedString(1000)", "Nothing",
	"Nullable(Int64)", "Nullable(FixedString(7))", "Nullable(DateTime)", "Nullable(Nothing)",
	"Array(Int64)", "Map(String, Int64)", "Tuple(Int64, String)", "Variant(Int64, String)",
}

func columnReading(t *testing.T, typ string, r io.Reader) ColumnCore {
	t.Helper()
	c, err := ColumnByType([]byte(typ), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte(typ)}))
	header := io.LimitReader(zeros{}, 0)
	if typ == "Variant(Int64, String)" {
		header = bytes.NewReader(make([]byte, 8))
	}
	require.NoError(t, c.ReadHeader(readerwriter.NewReader(stream{io.MultiReader(header, r)}), &shared.ServerInfo{Timezone: "UTC"}))
	return c
}

// smallChunks makes readValues grow from 1 MiB for the test.
func smallChunks(t *testing.T) {
	old := maxValuesChunk
	maxValuesChunk = 1 << 20
	t.Cleanup(func() { maxValuesChunk = old })
}

type zeros struct{}

func (zeros) Read(b []byte) (int, error) { clear(b); return len(b), nil }

// A number of rows no data has is an error, without a read or a panic.
func TestReadImpossibleRows(t *testing.T) {
	counts := []int{-1}
	if strconv.IntSize == 64 {
		// With 32 bits, a type of one byte can have as many rows as an int holds.
		counts = append(counts, math.MaxInt/8+1, math.MaxInt)
	}
	for _, typ := range lengthTypes {
		for _, n := range counts {
			assert.ErrorIs(t, columnReading(t, typ, silent{t}).ReadRaw(n), io.ErrUnexpectedEOF, "%s of %d", typ, n)
		}
	}
}

// manyRows is possible for every type but far more than there is data for.
const manyRows = min(math.MaxInt/64, 1<<35)

// One that is possible allocates little more than the data that came.
func TestReadShortRows(t *testing.T) {
	smallChunks(t)
	for _, typ := range lengthTypes {
		if typ == "FixedString(1000)" {
			continue // 1<<37 of them are impossible
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := columnReading(t, typ, bytes.NewReader(make([]byte, 100))).ReadRaw(manyRows)
		runtime.ReadMemStats(&after)
		require.Error(t, err, typ)
		assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<23), typ)
	}
}

// The last offset of an Array is the number of its values.
func TestReadImpossibleOffset(t *testing.T) {
	for _, typ := range []string{"Array(Int64)", "Map(Int64, Int64)", "Array(Nullable(Int64))"} {
		offset := binary.LittleEndian.AppendUint64(nil, 1<<60)
		c := columnReading(t, typ, io.MultiReader(bytes.NewReader(offset), silent{t}))
		assert.ErrorIs(t, c.ReadRaw(1), io.ErrUnexpectedEOF, typ)
	}
}

func TestReadLowCardinalityLengths(t *testing.T) {
	le := binary.LittleEndian.AppendUint64
	for name, data := range map[string][]byte{
		"dictionary": le(le(le(nil, 1), 0x600), 1<<60),
		"indices":    append(le(le(le(nil, 1), 0x600), 1), append(make([]byte, 8), le(nil, 3)...)...),
	} {
		c := columnReading(t, "LowCardinality(Int64)", io.MultiReader(bytes.NewReader(data), silent{t}))
		assert.ErrorIs(t, c.ReadRaw(2), io.ErrUnexpectedEOF, name)
	}
}

// Values past the first chunk are read as the others are.
func TestReadValuesGrowing(t *testing.T) {
	smallChunks(t)
	n := 3*maxValuesChunk/1024 + 3
	type big [1024]byte
	data := make([]byte, n*1024)
	data[0], data[len(data)-1] = 1, 2
	got, err := readValues[big](readerwriter.NewReader(stream{bytes.NewReader(data)}), nil, n, 1024, true)
	require.NoError(t, err)
	require.Len(t, got, n)
	assert.Equal(t, byte(1), got[0][0])
	assert.Equal(t, byte(2), got[n-1][1023])

	got, err = readValues[big](readerwriter.NewReader(stream{bytes.NewReader(data[:2*maxValuesChunk+2048])}), nil, n, 1024, true)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Len(t, got, 2*maxValuesChunk/1024)
}
