package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTuple5AppendAny(t *testing.T) {
	type row struct {
		Col1 int8
		Col2 int16
		Col3 int32
		Col4 int64
		Col5 uint64
	}
	c := NewTupleOf[row](New[int8](), New[int16](), New[int32](), New[int64](), New[uint64]())
	require.NoError(t, c.AppendAny([]any{int8(1), int16(2), int32(3), int64(4), uint64(5)}))
	assert.Equal(t, []row{{1, 2, 3, 4, 5}}, c.Data())
	require.ErrorContains(t, c.AppendAny([]any{int8(1), int16(2), int32(3), int64(4), "x"}), "4th item")
	assert.Equal(t, 1, c.NumRow())
	require.NoError(t, c.ValidateInsert())
}
