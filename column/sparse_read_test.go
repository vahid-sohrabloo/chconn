package column

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

const endOfGranule = 1 << 62

// readSparseRows reads num rows of a sparse chType column from data and every
// row it returns, and turns a panic into an error.
func readSparseRows(chType string, num int, data []byte) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	col, err := ColumnByType([]byte(chType), 0, false, false, "")
	if err != nil {
		return err
	}
	if err := col.SetColumnHeader(ColumnHeader{ChType: []byte(chType), IsSparse: true}); err != nil {
		return err
	}
	if err := col.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), shared.EmptyServerInfo()); err != nil {
		return err
	}
	if err := col.ReadRaw(num); err != nil {
		return err
	}
	for row := range col.NumRow() {
		col.RowAny(row)
	}
	return nil
}

func TestSparseReadValuesCutShort(t *testing.T) {
	// Row 0 holds a value, rows 1 and 2 the default; the value is missing.
	data := binary.AppendUvarint(binary.AppendUvarint(nil, 0), endOfGranule|2)
	for _, chType := range []string{"UInt64", "String", "FixedString(2)"} {
		if err := readSparseRows(chType, 3, data); err == nil || strings.HasPrefix(err.Error(), "panic") {
			t.Fatalf("%s: want an error, got %v", chType, err)
		}
	}
}

func TestSparseReadMoreRowsThanTheBlock(t *testing.T) {
	for _, defaults := range []uint64{1 << 26, 1 << 61} {
		// All rows hold the default, and there are far more of them than the 3 rows read.
		data := binary.AppendUvarint(nil, endOfGranule|defaults)
		for _, chType := range []string{"UInt64", "String", "FixedString(2)"} {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := readSparseRows(chType, 3, data)
			runtime.ReadMemStats(&after)
			if err == nil || strings.HasPrefix(err.Error(), "panic") {
				t.Fatalf("%s %d: want an error, got %v", chType, defaults, err)
			}
			if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
				t.Fatalf("%s %d: allocated %d bytes for a %d byte column", chType, defaults, alloc, len(data))
			}
		}
	}
}
