package column

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

func TestReadSerializationKinds(t *testing.T) {
	read := func(chType string, kinds ...byte) (ColumnHeader, error) {
		h := ColumnHeader{ChType: []byte(chType)}
		err := h.ReadSerializationKinds(readerwriter.NewReader(bytes.NewReader(kinds)))
		return h, err
	}
	h, err := read("Tuple(a UInt8, b Tuple(String, Int8))", 0, 1, 0, 0, 1)
	require.NoError(t, err)
	assert.False(t, h.IsSparse)
	require.Len(t, *h.elements, 2)
	nested := *(*h.elements)[1].elements
	assert.True(t, (*h.elements)[0].IsSparse)
	assert.False(t, nested[0].IsSparse)
	assert.True(t, nested[1].IsSparse)

	h, err = read("String", 4)
	require.NoError(t, err)
	assert.True(t, h.isReplicated)
	assert.False(t, h.IsSparse)

	// Sparse inside Replicated.
	h, err = read("Nullable(String)", 5, 3, 0, 1, 3)
	require.NoError(t, err)
	assert.True(t, h.isReplicated)
	assert.True(t, h.IsSparse)

	// A replicated Tuple with a sparse element. The server erases Sparse on a
	// Tuple itself.
	h, err = read("Tuple(UInt8, String)", 5, 3, 0, 1, 3, 0, 1)
	require.NoError(t, err)
	assert.True(t, h.isReplicated)
	assert.False(t, h.IsSparse)
	assert.False(t, (*h.elements)[0].IsSparse)
	assert.True(t, (*h.elements)[1].IsSparse)

	// Kinds the columns cannot read are an error, not misread data: Detached
	// is never sent to a client.
	for _, kind := range []byte{2, 3, 6, 255} {
		_, err = read("String", kind)
		require.ErrorContains(t, err, fmt.Sprintf("unsupported serialization kind %d ", kind))
	}
	for _, stack := range [][]byte{
		{0},             // no kinds
		{5},             // more kinds than there are
		{1, 1},          // not starting with the default one
		{2, 0, 2},       // detached
		{2, 0, 4},       // unknown
		{3, 0, 3, 1},    // out of order
		{3, 0, 1, 1},    // repeated
		{4, 0, 1, 3, 3}, // repeated
	} {
		_, err = read("String", append([]byte{5}, stack...)...)
		require.ErrorContains(t, err, "kind", "%v", stack)
	}
	_, err = read("Tuple(UInt8, String)", 0, 0, 4)
	require.ErrorContains(t, err, "tuple element 1: replicated serialization of tuple element of type String")
	_, err = read("Tuple(UInt8, String)", 0, 0)
	require.Error(t, err)
}

// A header read again, as for each block, keeps its element headers while the
// type does not change, and follows a type that does.
func TestReadSerializationKindsReused(t *testing.T) {
	var h ColumnHeader
	read := func(chType string, kinds ...byte) {
		t.Helper()
		h.ChType = []byte(chType)
		if len(kinds) == 0 {
			h.ClearSerializationKinds()
			return
		}
		require.NoError(t, h.ReadSerializationKinds(readerwriter.NewReader(bytes.NewReader(kinds))))
	}
	sparse := func() []bool {
		var out []bool
		for _, e := range *h.elements {
			out = append(out, e.IsSparse)
		}
		return out
	}

	read("Tuple(UInt8, String)", 0, 1, 0)
	first := h.elements
	assert.Equal(t, []bool{true, false}, sparse())
	read("Tuple(UInt8, String)", 0, 0, 1)
	assert.Same(t, first, h.elements)
	assert.Equal(t, []bool{false, true}, sparse())
	read("Tuple(UInt8, String)")
	assert.Nil(t, h.elements)
	read("Tuple(UInt8, String)", 0, 1, 1)
	assert.Same(t, first, h.elements)
	assert.Equal(t, []bool{true, true}, sparse())

	read("Tuple(UInt8, String, Tuple(Int8))", 0, 0, 1, 0, 1)
	assert.NotSame(t, first, h.elements)
	assert.Equal(t, []bool{false, true, false}, sparse())
	assert.Equal(t, "Tuple(Int8)", string((*h.elements)[2].ChType))
	assert.True(t, (*(*h.elements)[2].elements)[0].IsSparse)

	read("String", 1)
	assert.Nil(t, h.elements)
	assert.True(t, h.IsSparse)
	read("String", 4)
	assert.False(t, h.IsSparse)
	assert.True(t, h.isReplicated)
	read("String")
	assert.False(t, h.isReplicated)

	// The element types do not point into the type read, which the caller
	// may reuse.
	chType := []byte("Tuple(UInt8, String)")
	h.ChType = chType
	require.NoError(t, h.ReadSerializationKinds(readerwriter.NewReader(bytes.NewReader([]byte{0, 1, 0}))))
	copy(chType, "XXXXXXXXXXXXXXXXXXXX")
	assert.Equal(t, "UInt8", string((*h.elements)[0].ChType))
}
