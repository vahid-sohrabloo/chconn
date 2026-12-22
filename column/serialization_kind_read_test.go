package column

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// kindsCase is a column type, distinct values of it, and its default value.
type kindsCase struct {
	chType string
	values []any
	def    any
}

var kindsCases = []kindsCase{
	{"UInt64", []any{uint64(7), uint64(1 << 40), uint64(3)}, uint64(0)},
	{"Int8", []any{int8(-1), int8(5), int8(9)}, int8(0)},
	{"Float64", []any{1.5, -2.25, 3.0}, 0.0},
	{"Bool", []any{true, false, true}, false},
	{"Date", []any{time.Unix(86400, 0).UTC(), time.Unix(86400*20000, 0).UTC(), time.Unix(3*86400, 0).UTC()}, time.Unix(0, 0).UTC()},
	{"UUID", []any{[16]byte{1}, [16]byte{2, 3}, [16]byte{4}}, [16]byte{}},
	{"String", []any{"a", "", "a longer value é"}, ""},
	{"FixedString(3)", []any{"abc", "x", "zz"}, ""},
	{"Nullable(UInt64)", []any{uint64(7), nil, uint64(9)}, nil},
	{"Nullable(String)", []any{"x", nil, "yy"}, nil},
	{"Nullable(FixedString(2))", []any{"ab", nil, "c"}, nil},
	{"Nullable(DateTime)", []any{time.Unix(1, 0), nil, time.Unix(2, 0)}, nil},
	{"LowCardinality(String)", []any{"a", "b", "a"}, nil},
	{"LowCardinality(Nullable(String))", []any{"a", nil, "c"}, nil},
	{"Array(String)", []any{[]string{"a", "b"}, []string{}, []string{"c"}}, []string{}},
	{"Array(Nullable(Int32))", []any{[]*int32{nil, new(int32(4))}, []*int32{}, []*int32{new(int32(5))}}, []*int32{}},
	{"Array(Array(String))", []any{[][]string{{"a"}, {}}, [][]string{}, [][]string{{"b", "c"}}}, [][]string{}},
	{"Map(String, UInt64)", []any{map[string]uint64{"a": 1}, map[string]uint64{}, map[string]uint64{"b": 2}}, map[string]uint64{}},
	{
		"Map(String, Array(String))",
		[]any{map[string][]string{"a": {"x"}}, map[string][]string{}, map[string][]string{"b": {}}},
		map[string][]string{},
	},
	{"Tuple(UInt8, String)", []any{[]any{uint8(1), "a"}, []any{uint8(2), ""}, []any{uint8(3), "c"}}, []any{uint8(0), ""}},
	{
		"Tuple(a Int32, b Array(String))",
		[]any{[]any{int32(1), []string{"x"}}, []any{int32(2), []string{}}, []any{int32(3), []string{"y", "z"}}},
		[]any{int32(0), []string{}},
	},
	{"Variant(String, UInt64)", []any{"a", uint64(2), nil}, nil},
	{"Dynamic", []any{"a", int64(2), nil}, nil},
}

// kindsColumn returns a column of the case's type holding values.
func kindsColumn(t *testing.T, c kindsCase, values []any) ColumnCore {
	t.Helper()
	col, err := ColumnByType([]byte(c.chType), 0, false, false, "")
	require.NoError(t, err)
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(c.chType)}))
	for _, v := range values {
		require.NoError(t, col.AppendAny(v), "%s %v", c.chType, v)
	}
	return col
}

// columnData returns the state prefix and the data of col, as a block holds them.
func columnData(t *testing.T, col ColumnCore) (prefix, data []byte) {
	t.Helper()
	w := readerwriter.NewWriter()
	col.HeaderWriter(w)
	var header bytes.Buffer
	_, err := w.WriteTo(&header)
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = col.WriteTo(&buf)
	require.NoError(t, err)
	return header.Bytes(), buf.Bytes()
}

func replicatedIndexes(width, rows, distinct int, idx []int) []byte {
	b := binary.AppendUvarint(nil, uint64(rows))
	b = append(b, byte(width))
	for _, j := range idx {
		switch width {
		case 1:
			b = append(b, byte(j))
		case 2:
			b = binary.LittleEndian.AppendUint16(b, uint16(j))
		case 4:
			b = binary.LittleEndian.AppendUint32(b, uint32(j))
		default:
			b = binary.LittleEndian.AppendUint64(b, uint64(j))
		}
	}
	return binary.AppendUvarint(b, uint64(distinct))
}

// sparseGroups encodes where the values of rows are: -1 is a default row.
func sparseGroups(idx []int) []byte {
	var b []byte
	run := uint64(0)
	for _, j := range idx {
		if j < 0 {
			run++
			continue
		}
		b = binary.AppendUvarint(b, run)
		run = 0
	}
	return binary.AppendUvarint(b, run|endOfGranule)
}

// readKindsColumn reads num rows of chType from data, with the given kinds.
func readKindsColumn(chType string, header ColumnHeader, num int, data []byte) (ColumnCore, error) {
	col, err := ColumnByType([]byte(chType), 0, false, false, "")
	if err != nil {
		return nil, err
	}
	header.ChType = []byte(chType)
	if err := col.SetColumnHeader(header); err != nil {
		return nil, err
	}
	r := readerwriter.NewReader(bytes.NewReader(data))
	if err := col.ReadHeader(r, shared.EmptyServerInfo()); err != nil {
		return nil, err
	}
	if err := col.ReadRaw(num); err != nil {
		return nil, err
	}
	if _, err := r.ReadByte(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("data left after the column: %w", err)
	}
	return col, nil
}

// requireRows checks got holds the rows of want, read back as a block holds it.
func requireRows(t *testing.T, want, got ColumnCore) {
	t.Helper()
	prefix, data := columnData(t, want)
	want, err := readKindsColumn(string(want.Type()), ColumnHeader{}, want.NumRow(), append(prefix, data...))
	require.NoError(t, err)
	require.Equal(t, want.NumRow(), got.NumRow())
	for i := range want.NumRow() {
		require.Equal(t, string(want.ToJSON(i, false, nil)), string(got.ToJSON(i, false, nil)), "row %d", i)
	}
}

func TestReadReplicated(t *testing.T) {
	idx := []int{2, 0, 0, 1, 2, 2, 1, 0}
	for _, c := range kindsCases {
		for _, width := range []int{1, 2, 4, 8} {
			prefix, data := columnData(t, kindsColumn(t, c, c.values))
			data = append(append(prefix, replicatedIndexes(width, len(idx), len(c.values), idx)...), data...)
			expected := make([]any, len(idx))
			for i, j := range idx {
				expected[i] = c.values[j]
			}
			// The same column reads two blocks, the second one smaller.
			col, err := ColumnByType([]byte(c.chType), 0, false, false, "")
			require.NoError(t, err)
			for _, block := range [][]byte{data, data} {
				require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(c.chType), isReplicated: true}))
				r := readerwriter.NewReader(bytes.NewReader(block))
				require.NoError(t, col.ReadHeader(r, shared.EmptyServerInfo()), c.chType)
				require.NoError(t, col.ReadRaw(len(idx)), c.chType)
				requireRows(t, kindsColumn(t, c, expected), col)
			}
		}
	}
}

// sparseValues returns the values of a Sparse column of the case's type, and
// their data: a Sparse Nullable column holds the values that are not NULL,
// without a null map. It returns the first n of them at most.
func sparseValues(t *testing.T, c kindsCase, n int) (values []any, prefix, data []byte) {
	t.Helper()
	inner := c
	if strings.HasPrefix(c.chType, "Nullable(") {
		inner.chType = c.chType[len("Nullable(") : len(c.chType)-1]
	}
	for _, v := range c.values {
		if v != nil {
			values = append(values, v)
		}
	}
	values = values[:min(n, len(values))]
	prefix, data = columnData(t, kindsColumn(t, inner, values))
	return values, prefix, data
}

func TestReadSparse(t *testing.T) {
	for _, c := range kindsCases {
		// The server sends only these types Sparse.
		if c.def == nil && !strings.HasPrefix(c.chType, "Nullable") ||
			strings.HasPrefix(c.chType, "Array") || strings.HasPrefix(c.chType, "Map") || strings.HasPrefix(c.chType, "Tuple") {
			continue
		}
		values, prefix, data := sparseValues(t, c, 3)
		idx := []int{-1, 0, -1, -1, 1, -1}
		if len(values) == 3 {
			idx = append(idx, 2)
		}
		data = append(append(prefix, sparseGroups(idx)...), data...)
		expected := make([]any, len(idx))
		for i, j := range idx {
			expected[i] = c.def
			if j >= 0 {
				expected[i] = values[j]
			}
		}
		col, err := ColumnByType([]byte(c.chType), 0, false, false, "")
		require.NoError(t, err)
		// The second block is read into the column of the first one.
		for range 2 {
			require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(c.chType), IsSparse: true}))
			require.NoError(t, col.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), shared.EmptyServerInfo()))
			require.NoError(t, col.ReadRaw(len(idx)), c.chType)
			requireRows(t, kindsColumn(t, c, expected), col)
		}
	}
}

func TestReadSparseInReplicated(t *testing.T) {
	// Four distinct rows, two of them not the default.
	sparse := []int{0, -1, 1, -1}
	idx := []int{3, 1, 0, 0, 3, 2, 2}
	for _, c := range []kindsCase{kindsCases[0], kindsCases[6], kindsCases[7], kindsCases[9]} {
		values, prefix, data := sparseValues(t, c, 2)
		data = append(append(append(prefix, replicatedIndexes(1, len(idx), len(sparse), idx)...), sparseGroups(sparse)...), data...)
		expected := make([]any, len(idx))
		for i, j := range idx {
			expected[i] = c.def
			if sparse[j] >= 0 {
				expected[i] = values[sparse[j]]
			}
		}
		col, err := readKindsColumn(c.chType, ColumnHeader{IsSparse: true, isReplicated: true}, len(idx), data)
		require.NoError(t, err, c.chType)
		requireRows(t, kindsColumn(t, c, expected), col)
	}
}

// A Tuple holds Sparse elements, the whole of it Replicated.
func TestReadSparseTupleElementInReplicated(t *testing.T) {
	values := NewTuple(New[uint64](), NewString())
	values.SetType([]byte("Tuple(UInt64, String)"))
	// Distinct rows: (5, ""), (0, "b"), (6, "c")
	data := sparseGroups([]int{0, -1, 1})
	data = append(data, binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, 5), 6)...)
	data = append(data, sparseGroups([]int{-1, 0, 1})...)
	data = append(data, 1, 'b', 1, 'c')
	data = append(replicatedIndexes(2, 4, 3, []int{2, 2, 0, 1}), data...)

	tuple := ColumnHeader{isReplicated: true, elements: &[]ColumnHeader{{IsSparse: true}, {IsSparse: true}}}
	col, err := readKindsColumn("Tuple(UInt64, String)", tuple, 4, data)
	require.NoError(t, err)
	want := []string{`["6","c"]`, `["6","c"]`, `["5",""]`, `["0","b"]`}
	for i, w := range want {
		require.Equal(t, w, string(col.ToJSON(i, false, nil)))
	}
}

func TestReadReplicatedCorrupt(t *testing.T) {
	values := kindsColumn(t, kindsCases[6], kindsCases[6].values)
	_, data := columnData(t, values)
	for name, block := range map[string][]byte{
		"rows":        append(replicatedIndexes(1, 3, 3, []int{0, 1, 2}), data...),
		"index":       append(replicatedIndexes(1, 4, 3, []int{0, 1, 3, 2}), data...),
		"width":       append(replicatedIndexes(3, 4, 3, []int{0, 1, 2, 2}), data...),
		"short":       replicatedIndexes(1, 4, 3, []int{0, 1, 2, 2}),
		"indexes cut": replicatedIndexes(8, 4, 3, []int{0, 1})[:10],
		"huge":        replicatedIndexes(1, 4, 1<<30, []int{0, 1, 2, 2}),
	} {
		_, err := readKindsColumn("String", ColumnHeader{isReplicated: true}, 4, block)
		require.Error(t, err, name)
		if name != "rows" && name != "width" {
			require.True(t, errors.Is(err, io.ErrUnexpectedEOF), "%s: %v", name, err)
		}
	}
}

func TestReadSparseCorrupt(t *testing.T) {
	for name, block := range map[string][]byte{
		// The groups cover 2 of the 3 rows.
		"few rows": sparseGroups([]int{-1, 0}),
		// A value past the last row.
		"value past the rows": append(sparseGroups([]int{-1, -1, -1, 0})[:1], 0),
	} {
		_, err := readKindsColumn("UInt8", ColumnHeader{IsSparse: true}, 3, append(block, 1, 2, 3))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, name)
	}
}

// Nullable nested columns inside a Replicated Tuple give the expanded rows
// through their pointer accessors, which read data cached from the block.
func TestReadReplicatedNestedNullable(t *testing.T) {
	ptr := func(s string) *string { return &s }
	newColumns := func() (*Tuple, *MapNullable[string, string], *ArrayNullable[string], *Array2Nullable[string], *Array3Nullable[string]) {
		m := NewMapNullable[string, string](NewString(), NewString().Nullable())
		a := NewString().Nullable().Array()
		a2 := NewString().Nullable().Array().Array()
		a3 := NewString().Nullable().Array().Array().Array()
		return NewTuple(m, a, a2, a3), m, a, a2, a3
	}
	const chType = "Tuple(Map(String, Nullable(String)), Array(Nullable(String)), " +
		"Array(Array(Nullable(String))), Array(Array(Array(Nullable(String)))))"
	maps := []map[string]*string{{"a": ptr("1")}, {"b": nil, "c": ptr("3")}}
	arrays := [][]*string{{ptr("x")}, {nil, ptr("y")}}

	src, m, a, a2, a3 := newColumns()
	for i := range maps {
		m.AppendP(maps[i])
		a.AppendP(arrays[i])
		a2.AppendP([][]*string{arrays[i], {}})
		a3.AppendP([][][]*string{{arrays[i]}, {}})
	}
	prefix, data := columnData(t, src)
	idx := []int{1, 0, 1, 1}
	data = append(append(prefix, replicatedIndexes(1, len(idx), len(maps), idx)...), data...)

	got, gm, ga, ga2, ga3 := newColumns()
	for range 2 { // the second block is read into the columns of the first
		require.NoError(t, got.SetColumnHeader(ColumnHeader{ChType: []byte(chType), isReplicated: true}))
		require.NoError(t, got.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), shared.EmptyServerInfo()))
		require.NoError(t, got.ReadRaw(len(idx)))
		require.Len(t, gm.DataP(), len(idx))
		for i, j := range idx {
			require.Equal(t, maps[j], gm.DataP()[i], "row %d", i)
			require.Equal(t, maps[j], gm.RowP(i), "row %d", i)
			require.Equal(t, arrays[j], ga.DataP()[i], "row %d", i)
			require.Equal(t, arrays[j], ga.RowP(i), "row %d", i)
			require.Equal(t, [][]*string{arrays[j], nil}, ga2.RowP(i), "row %d", i)
			require.Equal(t, [][][]*string{{arrays[j]}, nil}, ga3.RowP(i), "row %d", i)
		}
	}
}
