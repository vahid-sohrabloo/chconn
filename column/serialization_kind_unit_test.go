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

	// Kinds the columns cannot read are an error, not misread data.
	for _, kind := range []byte{2, 3, 4, 5, 255} {
		_, err = read("String", kind)
		require.ErrorContains(t, err, fmt.Sprintf("unsupported serialization kind %d of type String", kind))
	}
	_, err = read("Tuple(UInt8, String)", 0, 0, 4)
	require.ErrorContains(t, err, "tuple element 1: unsupported serialization kind 4 of type String")
	_, err = read("Tuple(UInt8, String)", 0, 0)
	require.Error(t, err)
}
