package column

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func TestWordSize(t *testing.T) {
	for want, values := range map[int][]any{
		1: {uint8(0), false, types.UUID{}, types.IPv6{}, types.IPv4{}, [3]byte{}},
		2: {int16(0), types.Date(0)},
		4: {float32(0), types.Date32(0), types.Decimal32(0)},
		8: {
			int64(0), types.DateTime64(0), types.Int128{}, types.Uint128{}, types.Int256{}, types.Uint256{},
			types.Decimal128{}, types.Decimal256{},
		},
	} {
		for _, v := range values {
			assert.Equal(t, want, wordSize(reflect.TypeOf(v)), "%T", v)
		}
	}
}

func TestSwapWords(t *testing.T) {
	b := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	swapWords(b, 1)
	assert.Equal(t, []byte{1, 2, 3, 4, 5, 6, 7, 8}, b)
	swapWords(b, 4)
	assert.Equal(t, []byte{4, 3, 2, 1, 8, 7, 6, 5}, b)
}

// The bytes written are the server's on every machine, each time.
func TestBaseBytesOnEveryMachine(t *testing.T) {
	wide := New[types.Uint128]()
	wide.Append(types.Uint128{Lo: 1, Hi: 2})
	uuid := New[types.UUID]()
	uuid.Append(types.UUID{1, 2, 3, 15: 16})
	small := New[uint32]()
	small.Append(7)
	want := binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, 1), 2)
	for _, tc := range []struct {
		col interface {
			ColumnCore
			appendRowBinary(b []byte, row int) ([]byte, error)
		}
		want []byte
	}{{wide, want}, {uuid, []byte{1, 2, 3, 15: 16}}, {small, []byte{7, 0, 0, 0}}} {
		for range 2 {
			var b bytes.Buffer
			_, err := tc.col.WriteTo(&b)
			require.NoError(t, err)
			assert.Equal(t, tc.want, b.Bytes())
			shared, err := tc.col.appendRowBinary(nil, 0)
			require.NoError(t, err)
			assert.Equal(t, tc.want, shared)
		}
		row := tc.col.RowAny(0)
		_, err := tc.col.(ZeroCopyColumn).ReadFromBytes(1, tc.want)
		require.NoError(t, err)
		assert.Equal(t, row, tc.col.RowAny(0))
	}
}

// A column of more than one chunk is written whole, and stays as it was.
func TestBaseWriteLong(t *testing.T) {
	col := New[uint32]()
	var want []byte
	for i := range uint32(20_000) {
		col.Append(i)
		want = binary.LittleEndian.AppendUint32(want, i)
	}
	var b bytes.Buffer
	n, err := col.WriteTo(&b)
	require.NoError(t, err)
	assert.Equal(t, int64(len(want)), n)
	assert.True(t, bytes.Equal(want, b.Bytes()))
	assert.Equal(t, uint32(19_999), col.Row(19_999))
}
