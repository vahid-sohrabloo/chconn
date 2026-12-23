package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func setType(t *testing.T, col ColumnCore, chType string) {
	t.Helper()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}), chType)
}

// A Date column used for another query has the time zone of its type.
func TestDateLocationOfTheLastType(t *testing.T) {
	col := NewDate[types.DateTime]()
	for _, zone := range []string{"UTC", "America/New_York", "America/New_York", "Asia/Tokyo"} {
		setType(t, col, "DateTime('"+zone+"')")
		assert.Equal(t, zone, col.Location().String())
	}
	setType(t, col, "DateTime")
	assert.Equal(t, time.Local, col.Location())

	own := time.FixedZone("own", 3600)
	col.SetLocation(own)
	for _, chType := range []string{"DateTime('UTC')", "DateTime", "DateTime('Asia/Tokyo')"} {
		setType(t, col, chType)
		assert.Same(t, own, col.Location())
	}

	col64 := NewDate[types.DateTime64]()
	setType(t, col64, "DateTime64(3, 'UTC')")
	setType(t, col64, "Decimal(18, 2)")
}

// The same header again keeps members with names in place.
func TestVariantNamedMembersKeepTheirRows(t *testing.T) {
	const chType = "Variant(a Tuple(select UInt8), b Tuple(a UInt8))"
	col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	v := col.(*Variant)
	for i, value := range []uint8{11, 22} {
		require.NoError(t, v.columns[i].AppendAny([]any{value}))
		v.AppendDiscriminators(uint8(i))
	}
	for range 2 {
		setType(t, v, chType)
		assert.Equal(t, []uint8{0, 1}, v.discriminators.Data())
		assert.JSONEq(t, `{"select":11}`, string(v.ToJSON(0, false, nil)))
		assert.JSONEq(t, `{"a":22}`, string(v.ToJSON(1, false, nil)))
	}
}

func TestDynamicReadHeaderWithoutServerInfo(t *testing.T) {
	w := readerwriter.NewWriter()
	w.Uint64(2)
	w.Uvarint(0)
	w.Uint64(0)
	w.Uint8(0)
	w.Uvarint(2)
	w.Uint8(uint8(helper.BinaryTypeIndexUInt8))
	w.Uint8(19)
	col := NewDynamic()
	setType(t, col, "Dynamic")
	require.NoError(t, col.ReadHeader(readerwriter.NewReader(w.Output()), nil))
	require.NoError(t, col.ReadRaw(1))
	assert.Equal(t, uint8(19), col.Row(0))
}

func TestDynamicOfTwoSharedVariants(t *testing.T) {
	require.ErrorContains(t, NewDynamic(New[uint8](), NewSharedVariant(), NewSharedVariant()).ValidateInsert(), "one SharedVariant")
	require.NoError(t, NewDynamic(New[uint8](), NewSharedVariant()).ValidateInsert())
}
