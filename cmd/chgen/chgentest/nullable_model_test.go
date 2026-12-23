package chgentest

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNullableModel_WriteRead(t *testing.T) {
	t.Parallel()
	row := NullableModel{
		List:  []*int32{nil, new(int32(1))},
		List2: [][]*string{{new("a"), nil}, {new("b")}},
		List3: [][][]*int32{{{nil}, {new(int32(2)), nil}}, {{new(int32(3))}}},
	}
	cols := NewNullableModelColumns()
	cols.Write(&row)
	cols.Write(&NullableModel{})
	cols.Write(&row)
	assert.Equal(t, row, cols.Read(0))
	assert.Equal(t, NullableModel{}, cols.Read(1))
	assert.Equal(t, row, cols.Read(2))
}
