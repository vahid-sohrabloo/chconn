package column

import (
	"bytes"
	"encoding/binary"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// typeBlocks are two blocks of the same size, with other values, for each type.
var typeBlocks = []struct {
	chType        string
	first, second []any
}{
	{"UInt64", []any{uint64(1), uint64(2)}, []any{uint64(8), uint64(9)}},
	{"Bool", []any{true, false}, []any{false, true}},
	{"Enum8('a' = 1, 'b' = 2)", []any{int8(1), int8(2)}, []any{int8(2), int8(1)}},
	{"UUID", []any{types.UUID{1}, types.UUID{2}}, []any{types.UUID{8}, types.UUID{9}}},
	{"DateTime64(3, 'UTC')", []any{time.UnixMilli(1), time.UnixMilli(2)}, []any{time.UnixMilli(8), time.UnixMilli(9)}},
	{"String", []any{"one", "two"}, []any{"six", "ten"}},
	{"FixedString(3)", []any{"one", "two"}, []any{"six", "ten"}},
	{"Nullable(UInt64)", []any{uint64(1), nil}, []any{nil, uint64(9)}},
	{"Nullable(String)", []any{"one", nil}, []any{nil, "ten"}},
	{"Nullable(FixedString(3))", []any{"one", nil}, []any{nil, "ten"}},
	{"Nullable(DateTime64(3, 'UTC'))", []any{time.UnixMilli(1), nil}, []any{nil, time.UnixMilli(9)}},
	{"LowCardinality(String)", []any{"one", "two"}, []any{"six", "ten"}},
	{"LowCardinality(Nullable(String))", []any{"one", nil}, []any{nil, "ten"}},
	{"LowCardinality(FixedString(3))", []any{"one", "two"}, []any{"six", "ten"}},
	{"Array(UInt64)", []any{[]uint64{1, 2}, []uint64{3}}, []any{[]uint64{7}, []uint64{8, 9}}},
	{"Array(String)", []any{[]string{"one", "two"}, []string{"abc"}}, []any{[]string{"six"}, []string{"ten", "xyz"}}},
	{"Array(Nullable(UInt64))", []any{[]*uint64{new(uint64(1)), nil}, []*uint64{nil}}, []any{[]*uint64{nil}, []*uint64{nil, new(uint64(9))}}},
	{"Array(Array(UInt64))", []any{[][]uint64{{1}, {2}}, [][]uint64{{3}}}, []any{[][]uint64{{7}}, [][]uint64{{8}, {9}}}},
	{"Map(String, UInt64)", []any{map[string]uint64{"one": 1}, map[string]uint64{"two": 2}},
		[]any{map[string]uint64{"six": 8}, map[string]uint64{"ten": 9}}},
	{"Map(String, Array(UInt64))", []any{map[string][]uint64{"one": {1}}, map[string][]uint64{"two": {2}}},
		[]any{map[string][]uint64{"six": {8}}, map[string][]uint64{"ten": {9}}}},
	{"Array(Map(String, UInt64))", []any{[]map[string]uint64{{"one": 1}}, []map[string]uint64{{"two": 2}}},
		[]any{[]map[string]uint64{{"six": 8}}, []map[string]uint64{{"ten": 9}}}},
	{"Tuple(UInt64, String)", []any{[]any{uint64(1), "one"}, []any{uint64(2), "two"}},
		[]any{[]any{uint64(8), "six"}, []any{uint64(9), "ten"}}},
	{"Variant(Array(UInt64), String)", []any{[]uint64{1, 2}, "two"}, []any{[]uint64{8, 9}, "ten"}},
	{"Dynamic", []any{[]uint64{1, 2}, "two"}, []any{[]uint64{8, 9}, "ten"}},
	{"Map(Dynamic, UInt64)", []any{map[any]uint64{[2]int64{1, 2}: 1}, map[any]uint64{"two": 2}},
		[]any{map[any]uint64{[2]int64{8, 9}: 8}, map[any]uint64{"ten": 9}}},
	// One path: the order of more is that of a Go map.
	{"JSON", []any{map[string]any{"a": "one"}, map[string]any{"a": []int64{1, 2}}},
		[]any{map[string]any{"a": "six"}, map[string]any{"a": []int64{8, 9}}}},
}

// typedColumns are the columns with Go types for some of typeBlocks.
var typedColumns = map[string]func() ColumnCore{
	"Array(UInt64)":              func() ColumnCore { return New[uint64]().Array() },
	"Array(Array(UInt64))":       func() ColumnCore { return New[uint64]().Array().Array() },
	"Array(Nullable(UInt64))":    func() ColumnCore { return New[uint64]().Nullable().Array() },
	"Map(String, UInt64)":        func() ColumnCore { return NewMap(NewString(), New[uint64]()) },
	"Map(String, Array(UInt64))": func() ColumnCore { return NewMap(NewString(), New[uint64]().Array()) },
	"Array(Map(String, UInt64))": func() ColumnCore { return NewMap(NewString(), New[uint64]()).Array() },
	"Map(Dynamic, UInt64)":       func() ColumnCore { return NewMap(NewDynamic(), New[uint64]()) },
	"Tuple(UInt64, String)": func() ColumnCore {
		return NewTuple2[struct {
			Col1 uint64
			Col2 string
		}](New[uint64](), NewString())
	},
}

// handedOut are all the values that the column gives for its rows, but for the
// slice of Data that is the memory of the column.
func handedOut(t *testing.T, col ColumnCore) map[string]any {
	t.Helper()
	got := map[string]any{}
	v := reflect.ValueOf(col)
	for _, name := range []string{"Row", "RowP", "RowAny", "RowBytes"} {
		if m := v.MethodByName(name); m.IsValid() {
			for row := range col.NumRow() {
				got[name+string(rune('0'+row))] = m.Call([]reflect.Value{reflect.ValueOf(row)})[0].Interface()
			}
		}
	}
	for _, name := range []string{"Read", "ReadP", "ReadNil", "ReadBytes"} {
		if m := v.MethodByName(name); m.IsValid() {
			got[name] = m.Call([]reflect.Value{reflect.Zero(m.Type().In(0))})[0].Interface()
		}
	}
	for _, name := range []string{"Data", "DataP", "DataBytes"} {
		ofBase := strings.HasPrefix(reflect.TypeOf(col).Elem().Name(), "Base") && name == "Data"
		if m := v.MethodByName(name); m.IsValid() && !ofBase {
			got[name] = m.Call(nil)[0].Interface()
		}
	}
	for row := range col.NumRow() {
		at := string(rune('0' + row))
		var a any
		if col.Scan(row, &a) == nil {
			got["Scan any"+at] = a
		}
		var b []byte
		if col.Scan(row, &b) == nil {
			got["Scan bytes"+at] = b
		}
		if s, ok := col.(interface {
			ScanValue(int, reflect.Value) error
		}); ok && s.ScanValue(row, reflect.ValueOf(&b)) == nil {
			got["ScanValue bytes"+at] = b
		}
		if m := v.MethodByName("Row"); m.IsValid() {
			dest := reflect.New(m.Type().Out(0))
			if col.Scan(row, dest.Interface()) == nil {
				got["Scan row"+at] = dest.Elem().Interface()
			}
		}
	}
	return got
}

func readTypeBlock(t *testing.T, col ColumnCore, chType string, rows int, block []byte) {
	t.Helper()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	r := readerwriter.NewReader(bytes.NewReader(block))
	require.NoError(t, col.ReadHeader(r, shared.EmptyServerInfo()))
	require.NoError(t, col.ReadRaw(rows))
}

func typeBlock(t *testing.T, chType string, rows []any) []byte {
	t.Helper()
	prefix, data := columnData(t, kindsColumn(t, kindsCase{chType: chType}, rows))
	return append(prefix, data...)
}

// What a column gave for a block stays right when it reads the next one, when it
// is filled for an insert, and after a block that ends early.
func TestValuesOutliveTheirBlock(t *testing.T) {
	for _, tc := range typeBlocks {
		byType := func() ColumnCore {
			col, err := ColumnByType([]byte(tc.chType), 0, false, false, "")
			require.NoError(t, err)
			return col
		}
		t.Run(tc.chType, func(t *testing.T) { valuesOutliveTheirBlock(t, tc.chType, tc.first, tc.second, byType) })
		if typed := typedColumns[tc.chType]; typed != nil {
			t.Run("typed "+tc.chType, func(t *testing.T) { valuesOutliveTheirBlock(t, tc.chType, tc.first, tc.second, typed) })
		}
	}
}

func valuesOutliveTheirBlock(t *testing.T, chType string, firstRows, secondRows []any, newColumn func() ColumnCore) {
	t.Helper()
	first, second := typeBlock(t, chType, firstRows), typeBlock(t, chType, secondRows)
	fresh := func(block []byte) ColumnCore {
		col := newColumn()
		readTypeBlock(t, col, chType, 2, block)
		return col
	}
	want := handedOut(t, fresh(first))
	for name, next := range map[string]func(ColumnCore){
		"read": func(col ColumnCore) {
			readTypeBlock(t, col, chType, 2, second)
			assert.Equal(t, handedOut(t, fresh(second)), handedOut(t, col), "the next block")
		},
		"insert": func(col ColumnCore) {
			col.Reset()
			for _, v := range secondRows {
				require.NoError(t, col.AppendAny(v))
			}
			require.NoError(t, col.ValidateInsert())
			requireRows(t, kindsColumn(t, kindsCase{chType: chType}, secondRows), col)
		},
		"failed read": func(col ColumnCore) {
			// Not a bytes.Reader, whose length would tell at once.
			short := struct{ io.Reader }{bytes.NewReader(second[:len(second)-1])}
			require.NoError(t, col.ReadHeader(readerwriter.NewReader(short), shared.EmptyServerInfo()))
			require.Error(t, col.ReadRaw(2))
			col.Reset()
			assert.Equal(t, 0, col.NumRow())
			readTypeBlock(t, col, chType, 2, second)
			assert.Equal(t, handedOut(t, fresh(second)), handedOut(t, col), "a good block after it")
		},
	} {
		col := fresh(first)
		kept := handedOut(t, col)
		require.Equal(t, want, kept)
		next(col)
		assert.Equal(t, want, kept, name)
	}
}

// A FixedString and a Date from memory of the caller do not write to it either,
// nor does a String that is changed after an append.
func TestReadFromBytesOtherColumns(t *testing.T) {
	data := []byte("\x01a\x02bc\x01d\x01e\x02fg")
	data = append(data, uint64Block(1, 4)...)
	data = data[:len(data)/8*8]
	before := slices.Clone(data)
	rows := map[string]int{"fixed": len(data) / 8, "date": len(data) / 8, "string": 5}
	for name, newColumn := range map[string]func() ColumnCore{
		"fixed":  func() ColumnCore { return NewFixedString(8) },
		"date":   func() ColumnCore { return NewDate[types.DateTime64]().SetPrecision(3) },
		"string": func() ColumnCore { return NewString() },
	} {
		add := func(col ColumnCore) {
			var v any = "12345678"
			if name == "date" {
				v = time.UnixMilli(77)
			}
			require.NoError(t, col.AppendAny(v))
		}
		for change, use := range map[string]func(ColumnCore){
			"reset":            func(col ColumnCore) { col.Reset(); add(col) },
			"append":           func(col ColumnCore) { add(col); col.Delete(0, 1); add(col) },
			"remove":           func(col ColumnCore) { col.Remove(1); add(col) },
			"delete":           func(col ColumnCore) { col.Delete(0, 1) },
			"delete func":      func(col ColumnCore) { col.DeleteFunc(func(row int) bool { return row == 0 }) },
			"write buffer":     func(col ColumnCore) { col.SetWriteBufferSize(1); add(col) },
			"reset and buffer": func(col ColumnCore) { col.Reset(); col.SetWriteBufferSize(1); add(col) },
			"batch delete": func(col ColumnCore) {
				col.startBatchDelete()
				col.batchDeleteKeep(1, 2)
				col.endBatchDelete()
				add(col)
			},
			"set at": func(col ColumnCore) {
				switch col := col.(type) {
				case *Date[types.DateTime64]:
					col.SetAt(0, 77)
				case interface{ SetAt(int, string) }:
					col.SetAt(0, "x")
				}
			},
			"read": func(col ColumnCore) { readBlock(t, col, 1, []byte("\x0712345678")) },
			"read again": func(col ColumnCore) {
				_, err := col.(ZeroCopyColumn).ReadFromBytes(1, data)
				require.NoError(t, err)
				add(col)
			},
			"failed": func(col ColumnCore) {
				_, err := col.(ZeroCopyColumn).ReadFromBytes(1, nil)
				require.Error(t, err)
				add(col)
			},
		} {
			col := newColumn()
			_, err := col.(ZeroCopyColumn).ReadFromBytes(rows[name], data)
			require.NoError(t, err)
			use(col)
			col.Reset()
			add(col)
			assert.Equal(t, before, data, "%s %s", name, change)
		}
	}
}

// The times of the NULL rows are cleared in the slice of the caller only for the
// rows of the block, and not in the column.
func TestDateNullableZeroNullsMemory(t *testing.T) {
	c := NewDate[types.DateTime64]().SetPrecision(3).SetLocation(time.UTC).Nullable()
	readBlock(t, c, 3, append([]byte{0, 1, 1}, uint64Block(5, 3)...))
	day := time.UnixMilli(99).UTC()
	own := make([]time.Time, 8)
	for i := range own {
		own[i] = day
	}
	got := c.Read(own[:2])
	assert.Equal(t, []time.Time{day, day, time.UnixMilli(5).UTC(), {}, {}}, got)
	assert.Equal(t, []time.Time{day, day, day}, own[5:], "past the rows")
	data := c.Data()
	assert.Equal(t, got[2:], data)
	assert.Equal(t, []types.DateTime64{5, 6, 7}, c.dataColumn.Base.Data(), "the column has its values")

	readBlock(t, c, 3, append([]byte{0, 0, 1}, uint64Block(50, 3)...))
	assert.Equal(t, []time.Time{day, day, time.UnixMilli(5).UTC(), {}, {}}, got)
	assert.Equal(t, got[2:], data)
	assert.Equal(t, []time.Time{time.UnixMilli(50).UTC(), time.UnixMilli(51).UTC(), {}}, c.Data())
}

// The memory of a block is used again also when it was read in pieces.
func TestReadValuesInChunksReusesMemory(t *testing.T) {
	old := maxValuesChunk
	maxValuesChunk = 64
	defer func() { maxValuesChunk = old }()
	c := New[uint64]()
	readBlock(t, c, 100, uint64Block(0, 100))
	first := &c.Data()[0]
	readBlock(t, c, 90, uint64Block(1000, 90))
	assert.Same(t, first, &c.Data()[0])
	assert.Equal(t, binary.LittleEndian.Uint64(uint64Block(1089, 1)), c.Row(89))
}
