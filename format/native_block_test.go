package format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

func floatCol(name string, vals ...float64) *column.Base[float64] {
	c := column.New[float64]()
	c.SetName([]byte(name))
	c.SetType([]byte("Float64"))
	c.AppendMulti(vals...)
	return c
}

func strCol(name string, vals ...string) *column.String {
	c := column.NewString()
	c.SetName([]byte(name))
	c.SetType([]byte("String"))
	for _, v := range vals {
		c.Append(v)
	}
	return c
}

func TestBlockRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	nw := NewNativeWriter(&buf)
	if err := nw.WriteBlock(
		floatCol("cpm", 1.5, 2.5, 3.5),
		strCol("bidder", "a", "bb", "ccc"),
	); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}

	nr := NewNativeReader()
	cols, err := nr.ReadBlock(&buf, nil)
	if err != nil {
		t.Fatalf("ReadBlock: %v", err)
	}
	if len(cols) != 2 {
		t.Fatalf("len(cols) = %d, want 2", len(cols))
	}
	if string(cols[0].Name()) != "cpm" || string(cols[1].Name()) != "bidder" {
		t.Fatalf("names = %q,%q", cols[0].Name(), cols[1].Name())
	}
	gotF := cols[0].(*column.Base[float64])
	if gotF.Row(0) != 1.5 || gotF.Row(2) != 3.5 {
		t.Fatalf("float values wrong: %v %v", gotF.Row(0), gotF.Row(2))
	}
	gotS := cols[1].(*column.String)
	if gotS.Row(1) != "bb" {
		t.Fatalf("string value wrong: %q", gotS.Row(1))
	}
}

func TestWriteBlockRequiresType(t *testing.T) {
	c := column.New[float64]()
	c.SetName([]byte("x"))
	c.Append(1) // no SetType — WriteFile must reject this
	if err := WriteFile(t.TempDir()+"/noType.native", []column.ColumnCore{c}); err == nil {
		t.Fatal("expected error for missing type, got nil")
	}
}

func TestWriteBlockRowMismatch(t *testing.T) {
	nw := NewNativeWriter(io.Discard)
	err := nw.WriteBlock(
		floatCol("a", 1, 2),
		floatCol("b", 1),
	)
	if err == nil {
		t.Fatal("expected row-count mismatch error, got nil")
	}
}

func TestReadBlockIntoCountMismatch(t *testing.T) {
	var buf bytes.Buffer
	nw := NewNativeWriter(&buf)
	if err := nw.WriteBlock(floatCol("a", 1.0), floatCol("b", 2.0)); err != nil {
		t.Fatal(err)
	}
	nr := NewNativeReader()
	if err := nr.ReadBlockInto(&buf, nil, floatCol("a", 0)); err == nil {
		t.Fatal("expected count mismatch error")
	}
}

func TestReadBlockIntoIncompatibleColumn(t *testing.T) {
	// Write one Float64 row (8 bytes data). A Nullable(UInt64) column needs
	// null-bitmap (1 byte) + uint64 data (8 bytes) = 9 bytes — more than available,
	// so ReadRaw must fail.
	var buf bytes.Buffer
	nw := NewNativeWriter(&buf)
	if err := nw.WriteBlock(floatCol("x", 1.0)); err != nil {
		t.Fatal(err)
	}
	nr := NewNativeReader()
	dst := column.New[uint64]().Nullable()
	dst.SetName([]byte("x"))
	dst.SetType([]byte("Nullable(UInt64)"))
	if err := nr.ReadBlockInto(&buf, nil, dst); err == nil {
		t.Fatal("expected error reading structurally incompatible column data")
	}
}

func TestReadBlockEOFAtBoundary(t *testing.T) {
	var buf bytes.Buffer
	nw := NewNativeWriter(&buf)
	if err := nw.WriteBlock(floatCol("v", 1.0)); err != nil {
		t.Fatal(err)
	}
	nr := NewNativeReader()
	if _, err := nr.ReadBlock(&buf, nil); err != nil {
		t.Fatalf("first read: %v", err)
	}
	if _, err := nr.ReadBlock(&buf, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("second read: want io.EOF, got %v", err)
	}
}

func TestNativeReaderHugeColumnCount(t *testing.T) {
	var b []byte
	b = binary.AppendUvarint(b, uint64(1)<<40) // absurd num_columns
	b = binary.AppendUvarint(b, 0)             // num_rows
	nr := NewNativeReader()
	if _, err := nr.ReadBlock(bytes.NewReader(b), nil); err == nil {
		t.Fatal("expected error for implausible column count")
	}
}

func mixedBlock(t *testing.T, w *NativeWriter, first int64) {
	t.Helper()
	lc := column.NewString().LowCardinality()
	lc.SetName([]byte("lc"))
	lc.SetType([]byte("LowCardinality(String)"))
	n := column.New[uint64]().Nullable()
	n.SetName([]byte("n"))
	n.SetType([]byte("Nullable(UInt64)"))
	arr := column.NewArray[string](column.NewString())
	arr.SetName([]byte("arr"))
	arr.SetType([]byte("Array(String)"))
	m := column.NewMap[string, uint64](column.NewString(), column.New[uint64]())
	m.SetName([]byte("m"))
	m.SetType([]byte("Map(String, UInt64)"))
	last := column.New[int64]()
	last.SetName([]byte("last"))
	last.SetType([]byte("Int64"))
	for i := range int64(3) {
		lc.Append([]string{"x", "y"}[i%2])
		n.AppendP(nil)
		arr.Append([]string{"a", "bb"}[:i%3])
		m.Append(map[string]uint64{"k": uint64(i)})
		last.Append(first + i)
	}
	if err := w.WriteBlock(floatCol("f", 1, 2, 3), strCol("s", "p", "q", "r"), lc, n, arr, m, last); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
}

func TestReadBlockColumnsSkipsTheOthers(t *testing.T) {
	var buf bytes.Buffer
	w := NewNativeWriter(&buf)
	mixedBlock(t, w, 10)
	mixedBlock(t, w, 20)

	nr := NewNativeReader()
	keepNames := func(names ...string) func(string, string) bool {
		return func(name, _ string) bool { return slices.Contains(names, name) }
	}
	rows, cols, err := nr.ReadBlockColumns(&buf, nil, keepNames("s", "last"))
	if err != nil {
		t.Fatalf("first block: %v", err)
	}
	if rows != 3 || len(cols) != 2 || string(cols[0].Name()) != "s" || string(cols[1].Name()) != "last" {
		t.Fatalf("first block: rows=%d cols=%d", rows, len(cols))
	}
	if got := cols[1].(*column.Base[int64]).Row(2); got != 12 {
		t.Fatalf("last after skipped columns = %d, want 12", got)
	}

	rows, cols, err = nr.ReadBlockColumns(&buf, nil, func(string, string) bool { return false })
	if err != nil {
		t.Fatalf("second block: %v", err)
	}
	if rows != 3 || len(cols) != 0 {
		t.Fatalf("second block: rows=%d cols=%d, want 3 rows and no columns", rows, len(cols))
	}
	if _, _, err := nr.ReadBlockColumns(&buf, nil, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("third read: want io.EOF, got %v", err)
	}
}

func TestReadBlockColumnsPassesTheType(t *testing.T) {
	var buf bytes.Buffer
	mixedBlock(t, NewNativeWriter(&buf), 0)
	var types []string
	_, cols, err := NewNativeReader().ReadBlockColumns(&buf, nil, func(_, chType string) bool {
		types = append(types, chType)
		return chType == "Int64"
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"Float64", "String", "LowCardinality(String)", "Nullable(UInt64)", "Array(String)", "Map(String, UInt64)", "Int64"}
	if strings.Join(types, ";") != strings.Join(want, ";") || len(cols) != 1 || string(cols[0].Name()) != "last" {
		t.Fatalf("types = %q, kept %d", types, len(cols))
	}
}

func TestReadBlockColumnsTruncatedBlock(t *testing.T) {
	var buf bytes.Buffer
	mixedBlock(t, NewNativeWriter(&buf), 0)
	full := buf.Bytes()
	for _, cut := range []int{1, 3, len(full) / 2, len(full) - 1} {
		_, _, err := NewNativeReader().ReadBlockColumns(bytes.NewReader(full[:cut]), nil, nil)
		if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			t.Fatalf("cut at %d of %d: want io.ErrUnexpectedEOF, got %v", cut, len(full), err)
		}
	}
}

// oneColumnBlock writes a one-column block and returns it with the column data
// replaced by patch(data).
func oneColumnBlock(t *testing.T, col column.ColumnCore, patch func(data []byte) []byte) []byte {
	t.Helper()
	var block, data bytes.Buffer
	if err := NewNativeWriter(&block).WriteBlock(col); err != nil {
		t.Fatal(err)
	}
	if _, err := col.WriteTo(&data); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasSuffix(block.Bytes(), data.Bytes()) {
		t.Fatal("block does not end with the column data")
	}
	head := block.Bytes()[:block.Len()-data.Len()]
	return append(slices.Clone(head), patch(slices.Clone(data.Bytes()))...)
}

func TestReadBlockColumnsHugeCount(t *testing.T) {
	for _, count := range []uint64{1 << 26, 1 << 62} {
		rows := func() []byte {
			b := binary.AppendUvarint(binary.AppendUvarint(nil, 1), min(count, math.MaxInt))
			var buf bytes.Buffer
			if err := NewNativeWriter(&buf).WriteBlock(floatCol("f", 1.5)); err != nil {
				t.Fatal(err)
			}
			return append(b, buf.Bytes()[2:]...)
		}
		str := func() []byte {
			return oneColumnBlock(t, strCol("s", "abc"), func(d []byte) []byte {
				return append(binary.AppendUvarint(nil, count), d[1:]...)
			})
		}
		arr := func() []byte {
			c := column.NewArray[float64](column.New[float64]())
			c.SetName([]byte("a"))
			c.SetType([]byte("Array(Float64)"))
			c.Append([]float64{1.5})
			return oneColumnBlock(t, c, func(d []byte) []byte {
				binary.LittleEndian.PutUint64(d, count)
				return d
			})
		}
		lcDict := func() []byte {
			c := column.NewString().LowCardinality()
			c.SetName([]byte("lc"))
			c.SetType([]byte("LowCardinality(String)"))
			c.Append("x")
			return oneColumnBlock(t, c, func(d []byte) []byte {
				binary.LittleEndian.PutUint64(d[8:], count)
				return d
			})
		}
		for name, build := range map[string]func() []byte{
			"rows": rows, "string length": str, "array offset": arr, "lc dictionary": lcDict,
		} {
			b := build()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, _, err := NewNativeReader().ReadBlockColumns(bytes.NewReader(b), nil, nil)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("%s %d: want io.ErrUnexpectedEOF, got %v", name, count, err)
			}
			if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
				t.Fatalf("%s %d: allocated %d bytes for a %d byte block", name, count, alloc, len(b))
			}
		}
	}
}

func TestReadBlockColumnsOffsetsGoDown(t *testing.T) {
	c := column.NewArray[float64](column.New[float64]())
	c.SetName([]byte("a"))
	c.SetType([]byte("Array(Float64)"))
	c.Append([]float64{1.5, 2.5, 3.5})
	c.Append([]float64{})
	b := oneColumnBlock(t, c, func(d []byte) []byte {
		// The offsets are 3, 3. With 1<<30, 3 the first row would reach far past the 3 values read.
		binary.LittleEndian.PutUint64(d, 1<<30)
		return d
	})
	_, _, err := NewNativeReader().ReadBlockColumns(bytes.NewReader(b), nil, nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "is below the offset before it") {
		t.Fatalf("want an error for offsets that go down, got %v", err)
	}
}

func TestReadBlockColumnsOffsetsBeyondLowCardinality(t *testing.T) {
	c := column.NewArray[string](column.NewString().LowCardinality())
	c.SetName([]byte("a"))
	c.SetType([]byte("Array(LowCardinality(String))"))
	c.Append([]string{"x"})
	b := oneColumnBlock(t, c, func(d []byte) []byte {
		// The offset says 1<<40 values; the LowCardinality column holds its own count of keys, 1.
		binary.LittleEndian.PutUint64(d, 1<<40)
		return d
	})
	_, _, err := NewNativeReader().ReadBlockColumns(bytes.NewReader(b), nil, nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want io.ErrUnexpectedEOF for an offset beyond the LowCardinality keys, got %v", err)
	}
}

// rawBlock returns a block of one column of type chType with numRows rows,
// whose header and data are the given bytes, as is.
func rawBlock(numRows uint64, chType string, data ...[]byte) []byte {
	b := binary.AppendUvarint(binary.AppendUvarint(nil, 1), numRows)
	b = append(binary.AppendUvarint(b, 1), 'c')
	b = append(binary.AppendUvarint(b, uint64(len(chType))), chType...)
	for _, d := range data {
		b = append(b, d...)
	}
	return b
}

func u64(v uint64) []byte {
	return binary.LittleEndian.AppendUint64(nil, v)
}

// lcData returns LowCardinality(String) data with UInt8 keys: the dictionary,
// the count of keys it claims, then the keys.
func lcData(dict []string, numKeys uint64, keys ...byte) []byte {
	b := u64(1 << 9) // UInt8 keys, with additional keys
	b = binary.LittleEndian.AppendUint64(b, uint64(len(dict)))
	for _, v := range dict {
		b = append(binary.AppendUvarint(b, uint64(len(v))), v...)
	}
	b = binary.LittleEndian.AppendUint64(b, numKeys)
	return append(b, keys...)
}

// readEveryRow reads one block from b and every row of every column it
// returns, and turns a panic into an error.
func readEveryRow(b []byte) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	numRows, cols, err := NewNativeReader().ReadBlockColumns(bytes.NewReader(b), nil, nil)
	if err != nil {
		return err
	}
	for _, c := range cols {
		for row := range numRows {
			c.RowAny(row)
		}
	}
	return nil
}

func TestReadBlockColumnsOffsetAboveMaxInt(t *testing.T) {
	for _, chType := range []string{"Array(String)", "Array(Tuple(String))", "Map(String, String)"} {
		err := readEveryRow(rawBlock(1, chType, u64(1<<63)))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("%s: want io.ErrUnexpectedEOF, got %v", chType, err)
		}
	}
}

func TestReadBlockColumnsMemberRowCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		b    []byte
	}{
		// The LowCardinality member holds 0 keys for the 1 value of the offset.
		{"tuple member", rawBlock(1, "Array(Tuple(Float64, LowCardinality(String)))",
			u64(1), u64(1), u64(math.Float64bits(1.5)), lcData([]string{"x"}, 0))},
		// The one row is of the LowCardinality variant, which holds 0 keys.
		{"variant member", rawBlock(1, "Variant(Float64, LowCardinality(String))",
			u64(0), u64(1), []byte{1}, lcData([]string{"x"}, 0))},
		// The typed path's LowCardinality column holds 0 keys for the 1 row.
		{"json typed path", rawBlock(1, "JSON(a LowCardinality(String))",
			u64(0), []byte{0, 0}, u64(1), lcData([]string{"", "x"}, 0), u64(0))},
		// Discriminator 7 names no variant.
		{"variant discriminator", rawBlock(1, "Variant(Float64, LowCardinality(String))",
			u64(0), u64(1), []byte{7})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := readEveryRow(tc.b); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("want io.ErrUnexpectedEOF, got %v", err)
			}
		})
	}
}

func TestReadBlockColumnsColumnRowCount(t *testing.T) {
	// The LowCardinality column holds 0 keys for the 1 row of the block.
	b := rawBlock(1, "LowCardinality(String)", u64(1), lcData([]string{"x"}, 0))
	if err := readEveryRow(b); !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "has 0 rows, want 1") {
		t.Fatalf("want io.ErrUnexpectedEOF for 0 rows, want 1, got %v", err)
	}
	col, err := column.ColumnByType([]byte("LowCardinality(String)"), 0, false, false, "")
	if err != nil {
		t.Fatal(err)
	}
	err = NewNativeReader().ReadBlockInto(bytes.NewReader(b), nil, col)
	if !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "has 0 rows, want 1") {
		t.Fatalf("ReadBlockInto: want io.ErrUnexpectedEOF, got %v", err)
	}
}

func TestReadBlockIntoTruncatedBlock(t *testing.T) {
	var buf bytes.Buffer
	mixedBlock(t, NewNativeWriter(&buf), 0)
	full := buf.Bytes()
	cols, err := NewNativeReader().ReadBlock(bytes.NewReader(full), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{1, 3, len(full) / 2, len(full) - 1} {
		err := NewNativeReader().ReadBlockInto(bytes.NewReader(full[:cut]), nil, cols...)
		if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			t.Fatalf("cut at %d of %d: want io.ErrUnexpectedEOF, got %v", cut, len(full), err)
		}
	}
	b := rawBlock(1<<63, "Float64")
	err = NewNativeReader().ReadBlockInto(bytes.NewReader(b), nil, floatCol("c"))
	if err == nil || !strings.Contains(err.Error(), "implausible row count") {
		t.Fatalf("want an implausible row count, got %v", err)
	}
}

func TestReadBlockColumnsHugeHeaderCount(t *testing.T) {
	for _, count := range []uint64{1 << 26, 1 << 62} {
		for _, tc := range []struct {
			name string
			b    []byte
		}{
			// Serialization version 2, then the count of dynamic paths.
			{"json dynamic paths", rawBlock(1, "JSON", u64(2), binary.AppendUvarint(nil, count))},
			// Serialization version 0, no dynamic paths, then 8 bytes of shared data per row.
			{"json v1 shared data", rawBlock(min(count, math.MaxInt), "JSON", u64(0), []byte{0, 0})},
			// Serialization version 1, no max types, one type, then the length of its name.
			{"dynamic type name", rawBlock(1, "Dynamic", u64(1), []byte{0, 1}, binary.AppendUvarint(nil, count))},
		} {
			t.Run(fmt.Sprintf("%s %d", tc.name, count), func(t *testing.T) {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				err := readEveryRow(tc.b)
				runtime.ReadMemStats(&after)
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("want io.ErrUnexpectedEOF, got %v", err)
				}
				if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
					t.Fatalf("allocated %d bytes for a %d byte block", alloc, len(tc.b))
				}
			})
		}
	}
}

func TestReadBlockColumnsKeyBeyondDictionary(t *testing.T) {
	for _, tc := range []struct {
		chType string
		data   []byte
	}{
		{"LowCardinality(String)", lcData([]string{"x"}, 1, 5)},
		// Key 0 is NULL, key 1 is "x".
		{"LowCardinality(Nullable(String))", lcData([]string{"", "x"}, 1, 2)},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			if err := readEveryRow(rawBlock(1, tc.chType, u64(1), tc.data)); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("want io.ErrUnexpectedEOF, got %v", err)
			}
		})
	}
}

func TestReadBlockColumnsLengthAboveMaxInt(t *testing.T) {
	for _, tc := range []struct {
		name string
		b    []byte
	}{
		{"column name", binary.AppendUvarint([]byte{1, 1}, 1<<63)},
		{"string", rawBlock(1, "String", binary.AppendUvarint(nil, 1<<63))},
		{"lc dictionary", rawBlock(1, "LowCardinality(String)", u64(1), u64(1<<9), u64(1<<63))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := readEveryRow(tc.b); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("want io.ErrUnexpectedEOF, got %v", err)
			}
		})
	}
}

func TestReadBlockColumnsNullableErrorPrefix(t *testing.T) {
	for _, chType := range []string{"Nullable(UInt64)", "Nullable(String)", "Nullable(Date)", "Nullable(Nothing)"} {
		err := readEveryRow(rawBlock(1, chType))
		if !errors.Is(err, io.ErrUnexpectedEOF) || strings.Count(err.Error(), "read nullable data") != 1 {
			t.Fatalf("%s: want one read nullable data prefix, got %v", chType, err)
		}
	}
}

// bufferedLen reads from Reader but its Len is the bytes buffered so far, not
// the bytes left in the input.
type bufferedLen struct{ io.Reader }

func (bufferedLen) Len() int { return 0 }

func TestReadBlockColumnsReaderWithLen(t *testing.T) {
	var buf bytes.Buffer
	mixedBlock(t, NewNativeWriter(&buf), 0)
	if _, _, err := NewNativeReader().ReadBlockColumns(bufferedLen{&buf}, nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestReadBlockColumnsMalformedType(t *testing.T) {
	for _, chType := range []string{
		"Variant(,00000000000000", "Variant()", "Tuple(Strin,,0000000)", "Tuple(String,",
		"Tuple(`a", "Tuple(``)", "SimpleAggregateFunction(sum)", "SimpleAggregateFunction(sum,)",
	} {
		t.Run(chType, func(t *testing.T) {
			if err := readEveryRow(rawBlock(1, chType)); err == nil || strings.HasPrefix(err.Error(), "panic") {
				t.Fatalf("want an error, got %v", err)
			}
			col, err := column.ColumnByType([]byte("Tuple(String, UInt64)"), 0, false, false, "")
			if err != nil {
				t.Fatal(err)
			}
			err = func() (err error) {
				defer func() {
					if p := recover(); p != nil {
						err = fmt.Errorf("panic: %v", p)
					}
				}()
				return NewNativeReader().ReadBlockInto(bytes.NewReader(rawBlock(1, chType)), nil, col)
			}()
			if err == nil || strings.HasPrefix(err.Error(), "panic") {
				t.Fatalf("ReadBlockInto: want an error, got %v", err)
			}
		})
	}
}

func TestReadBlockColumnsUnknownKeyType(t *testing.T) {
	// Key type 7 is not one of UInt8, UInt16, UInt32 and UInt64.
	b := rawBlock(1, "LowCardinality(String)", u64(1), u64(1<<9|7), u64(1), []byte{1, 'x'}, u64(1), []byte{0})
	if err := readEveryRow(b); err == nil || strings.HasPrefix(err.Error(), "panic") {
		t.Fatalf("want an error, got %v", err)
	}
}
