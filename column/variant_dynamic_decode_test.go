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

func dynamicHeaderBytes(version uint64, extra ...byte) []byte {
	b := u64Bytes(version)
	b = append(b, extra...)
	return append(b, u64Bytes(0)...) // Variant discriminators mode
}

func TestDynamicReadHeaderVersion(t *testing.T) {
	read := func(b []byte) error {
		c := NewDynamic()
		require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
		return c.ReadHeader(readerwriter.NewReader(bytes.NewReader(b)), &shared.ServerInfo{})
	}
	require.NoError(t, read(dynamicHeaderBytes(1, 32, 0)), "V1: max_types, then no types")
	require.NoError(t, read(dynamicHeaderBytes(2, 0)), "V2: no types")
	require.ErrorContains(t, read(dynamicHeaderBytes(3, 0)),
		"output_format_native_use_flattened_dynamic_and_json_serialization")
	require.ErrorContains(t, read(dynamicHeaderBytes(0, 0, 0)), "unknown serialization version 0")
	require.ErrorContains(t, read(dynamicHeaderBytes(9, 0, 0)), "unknown serialization version 9")
}

func TestDynamicReadHeaderNotDynamic(t *testing.T) {
	c := NewDynamic()
	require.NotPanics(t, func() {
		err := c.ReadHeader(readerwriter.NewReader(bytes.NewReader(dynamicHeaderBytes(2, 0))), &shared.ServerInfo{})
		require.ErrorContains(t, err, "not a Dynamic type")
	})
}
