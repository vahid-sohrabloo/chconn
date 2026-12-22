package chconn

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// columnHeader appends to b the header of a column as a server of revision
// 54492 sends it: its name, its type, then kinds, the custom serialization.
func columnHeader(b []byte, name, chType string, kinds ...byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(name)))
	b = append(b, name...)
	b = binary.AppendUvarint(b, uint64(len(chType)))
	b = append(b, chType...)
	if len(kinds) == 0 {
		return append(b, 0)
	}
	return append(append(b, 1), kinds...)
}

// columnData returns the data of col as a server of revision 54492 sends it.
func columnData(t *testing.T, col column.ColumnCore) []byte {
	t.Helper()
	w := readerwriter.NewWriter()
	col.HeaderWriter(w)
	var data bytes.Buffer
	_, err := w.WriteTo(&data)
	require.NoError(t, err)
	_, err = col.WriteTo(&readerwriter.RevisionWriter{Writer: &data, Revision: helper.DbmsMinRevisionWithStringSizeStream})
	require.NoError(t, err)
	return data.Bytes()
}

// requireNoHeaderAllocs reads blocks into the same columns: a block of rows
// rows, from data, then blocks of no rows, from headers, which must allocate
// nothing, then the block of rows again. check checks the rows read.
func requireNoHeaderAllocs(t *testing.T, headers, data []byte, rows int, check func(), columns ...column.ColumnCore) {
	t.Helper()
	input := bytes.NewReader(nil)
	c := &conn{reader: readerwriter.NewReader(input), serverInfo: &shared.ServerInfo{Revision: helper.ClientTCPVersion}}
	c.reader.SetRevision(helper.ClientTCPVersion)
	b := newBlock(c)
	read := func(block []byte, rows int) {
		input.Reset(block)
		b.NumRows = uint64(rows)
		if err := b.readColumnsData(false, columns...); err != nil {
			t.Fatal(err)
		}
		if input.Len() != 0 {
			t.Fatalf("%d bytes left", input.Len())
		}
	}
	read(data, rows)
	check()
	require.Zero(t, testing.AllocsPerRun(100, func() { read(headers, 0) }))
	read(data, rows)
	check()
}

func TestBlockHeaderNoAllocs(t *testing.T) {
	values := []string{"a", "", "bcd", "é", "last"}
	ids := []uint64{0, 1, 2, 3, 4}

	t.Run("columns", func(t *testing.T) {
		k, s := column.New[uint64](), column.NewString()
		k.AppendMulti(ids...)
		s.AppendMulti(values...)
		headers := columnHeader(columnHeader(nil, "k", "UInt64"), "s", "String")
		data := append(columnHeader(nil, "k", "UInt64"), columnData(t, k)...)
		data = append(columnHeader(data, "s", "String"), columnData(t, s)...)

		gotK, gotS := column.New[uint64](), column.NewString()
		requireNoHeaderAllocs(t, headers, data, len(values), func() {
			require.Equal(t, "k", string(gotK.Name()))
			require.Equal(t, "String", string(gotS.Type()))
			require.Equal(t, ids, gotK.Data())
			require.Equal(t, values, gotS.Data())
		}, gotK, gotS)
	})

	t.Run("tuple", func(t *testing.T) {
		const chType = "Tuple(a UInt64, b Tuple(String))"
		a, s := column.New[uint64](), column.NewString()
		a.AppendMulti(ids...)
		s.AppendMulti(values...)
		tuple := column.NewTuple(a, column.NewTuple(s))
		headers := columnHeader(nil, "t", chType)
		data := append(columnHeader(nil, "t", chType), columnData(t, tuple)...)

		gotA, gotS := column.New[uint64](), column.NewString()
		got := column.NewTuple(gotA, column.NewTuple(gotS))
		requireNoHeaderAllocs(t, headers, data, len(values), func() {
			require.Equal(t, chType, string(got.Type()))
			require.Equal(t, "a", string(gotA.Name()))
			require.Equal(t, "String", string(gotS.Type()))
			require.Equal(t, ids, gotA.Data())
			require.Equal(t, values, gotS.Data())
		}, got)
	})

	t.Run("sparse tuple", func(t *testing.T) {
		const chType = "Tuple(a UInt64, b Tuple(c String, d UInt64))"
		// The Tuple's kind, then those of its elements, recursively: a and d
		// are Sparse.
		kinds := []byte{0, 1, 0, 0, 1}
		headers := columnHeader(nil, "st", chType, kinds...)
		data := columnHeader(nil, "st", chType, kinds...)
		// Values 7 and 9 at rows 1 and 3 of 5, then the defaults of row 4.
		sparse := binary.AppendUvarint(nil, 1)
		sparse = binary.AppendUvarint(sparse, 1)
		sparse = binary.AppendUvarint(sparse, 1|1<<62)
		sparse = binary.LittleEndian.AppendUint64(sparse, 7)
		sparse = binary.LittleEndian.AppendUint64(sparse, 9)
		s := column.NewString()
		s.AppendMulti(values...)
		data = append(append(append(data, sparse...), columnData(t, s)...), sparse...)

		gotA, gotC, gotD := column.New[uint64](), column.NewString(), column.New[uint64]()
		got := column.NewTuple(gotA, column.NewTuple(gotC, gotD))
		requireNoHeaderAllocs(t, headers, data, len(values), func() {
			require.Equal(t, []uint64{0, 7, 0, 9, 0}, gotA.Data())
			require.Equal(t, values, gotC.Data())
			require.Equal(t, []uint64{0, 7, 0, 9, 0}, gotD.Data())
		}, got)
	})
}

// A column read for another type, by the same block, gets that type.
func TestBlockHeaderTypeChange(t *testing.T) {
	input := bytes.NewReader(nil)
	c := &conn{reader: readerwriter.NewReader(input), serverInfo: &shared.ServerInfo{Revision: helper.ClientTCPVersion}}
	b := newBlock(c)
	a, s := column.New[uint64](), column.NewString()
	got := column.NewTuple(a, s)
	for _, h := range [][]byte{
		columnHeader(nil, "x", "Tuple(UInt64, String)", 0, 1, 0),
		columnHeader(nil, "y", "Tuple(a UInt64, b String)", 0, 0, 1),
		columnHeader(nil, "y", "Tuple(a UInt64, b String)"),
		columnHeader(nil, "y", "Tuple(a UInt64, b String)", 0, 1, 1),
	} {
		input.Reset(h)
		require.NoError(t, b.readColumnsData(false, got))
		name, chType := b.dataHeaders[0].Name, b.dataHeaders[0].ChType
		require.Equal(t, string(name), string(got.Name()))
		require.Equal(t, string(chType), string(got.Type()))
	}
	require.Equal(t, "a", string(a.Name()))
	require.Equal(t, "b", string(s.Name()))

	// What the column holds is not the memory the block reads into.
	name, chType := got.Name(), got.Type()
	input.Reset(columnHeader(nil, "z", "Tuple(c UInt64, d String)"))
	require.NoError(t, b.readColumnsData(false, got))
	require.Equal(t, "y", string(name))
	require.Equal(t, "Tuple(a UInt64, b String)", string(chType))
	require.Equal(t, "z", string(got.Name()))
	require.Equal(t, "c", string(a.Name()))
}
