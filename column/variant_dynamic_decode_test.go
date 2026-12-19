package column

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

func u64Bytes(v uint64) []byte {
	return binary.LittleEndian.AppendUint64(nil, v)
}

func TestVariantReadHeaderDiscriminatorsMode(t *testing.T) {
	newCol := func() *Variant {
		c := NewVariant(New[int64](), NewString())
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(Int64, String)")}))
		return c
	}
	c := newCol()
	require.NoError(t, c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(0))), &shared.ServerInfo{}))

	c = newCol()
	err := c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(1))), &shared.ServerInfo{})
	require.ErrorContains(t, err, "use_compact_variant_discriminators_in_merge_tree=0")

	c = newCol()
	err = c.ReadHeader(readerwriter.NewReader(bytes.NewReader(u64Bytes(7))), &shared.ServerInfo{})
	require.ErrorContains(t, err, "unknown discriminators mode 7")
}
