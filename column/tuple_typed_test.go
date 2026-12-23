package column

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type (
	typedTuple2 = types.Tuple2[int64, string]
	typedTuple3 = types.Tuple3[int64, string, int8]
	typedTuple4 = types.Tuple4[int64, string, int8, float64]
	typedTuple5 = types.Tuple5[int64, string, int8, float64, int16]
)

func newTypedTuple2() *Tuple2[typedTuple2, int64, string] {
	return NewTuple2[typedTuple2](New[int64](), NewString())
}

func newTypedTuple3() *Tuple3[typedTuple3, int64, string, int8] {
	return NewTuple3[typedTuple3](New[int64](), NewString(), New[int8]())
}

func newTypedTuple4() *Tuple4[typedTuple4, int64, string, int8, float64] {
	return NewTuple4[typedTuple4](New[int64](), NewString(), New[int8](), New[float64]())
}

func newTypedTuple5() *Tuple5[typedTuple5, int64, string, int8, float64, int16] {
	return NewTuple5[typedTuple5](New[int64](), NewString(), New[int8](), New[float64](), New[int16]())
}

var typedRow = []any{int64(1), "a", int8(2), 1.5, int16(3)}

// A Variant takes a list for a typed tuple only with a value for each element.
func TestTypedTupleListInVariant(t *testing.T) {
	for n, newTuple := range map[int]func() ColumnCore{
		2: func() ColumnCore { return newTypedTuple2() },
		3: func() ColumnCore { return newTypedTuple3() },
		4: func() ColumnCore { return newTypedTuple4() },
		5: func() ColumnCore { return newTypedTuple5() },
	} {
		for size := range 7 {
			t.Run(fmt.Sprintf("Tuple%d/%d", n, size), func(t *testing.T) {
				list := append(append([]any{}, typedRow...), int64(4))[:size]
				col := newTuple()
				c := NewVariant(New[int64](), col)
				err := c.AppendAny(list)
				if size != n {
					require.Error(t, err)
					require.Zero(t, c.NumRow())
					require.Zero(t, col.NumRow())
					return
				}
				require.NoError(t, err)
				require.Equal(t, 1, col.NumRow())
				require.NoError(t, c.ValidateInsert())
				for i, v := range list {
					require.Equal(t, v, col.(interface{ Columns() []ColumnCore }).Columns()[i].RowAny(0))
				}
			})
		}
	}
}

// testTypedTuple checks that the struct of a typed tuple goes to the tuple and
// not to a JSON next to it, and that Scan gives it back.
func testTypedTuple[T any](t *testing.T, newColumn func() Column[T], v T) {
	t.Helper()
	t.Run(fmt.Sprintf("%T", v), func(t *testing.T) {
		col := newColumn()
		c := NewVariant(NewJSON(), col)
		require.NoError(t, c.AppendAny(v))
		require.Equal(t, 1, col.NumRow())
		require.Equal(t, v, col.Row(0))

		list := newColumn()
		c = NewVariant(NewJSON().Array(), NewArray(list))
		require.NoError(t, c.AppendAny([]T{v, v}))
		require.Equal(t, 2, list.NumRow())

		var got T
		require.NoError(t, col.Scan(0, &got))
		assert.Equal(t, v, got)
		require.Error(t, col.Scan(0, (*T)(nil)))
		require.Error(t, col.Scan(0, v))
	})
}

func TestTypedTupleStruct(t *testing.T) {
	testTypedTuple(t, func() Column[typedTuple2] { return newTypedTuple2() }, typedTuple2{Col1: 1, Col2: "a"})
	testTypedTuple(t, func() Column[typedTuple3] { return newTypedTuple3() }, typedTuple3{Col1: 1, Col2: "a", Col3: 2})
	testTypedTuple(t, func() Column[typedTuple4] { return newTypedTuple4() }, typedTuple4{Col1: 1, Col2: "a", Col3: 2, Col4: 1.5})
	testTypedTuple(t, func() Column[typedTuple5] { return newTypedTuple5() },
		typedTuple5{Col1: 1, Col2: "a", Col3: 2, Col4: 1.5, Col5: 3})
}
