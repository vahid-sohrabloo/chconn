package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/types"
)

// A list looks for its decimals once, but its header can come later and can change.
func TestArrayDecimalHeaderChanges(t *testing.T) {
	t.Parallel()
	one := func(scale int) types.Decimal { return types.NewDecimal(types.Decimal64(125), scale) }
	header := func(col ColumnCore, chType string) {
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	}

	items := New[types.Decimal64]()
	list := items.Array()
	lists := list.Array()
	deep := lists.Array()
	deep.Append([][][]types.Decimal64{{{125}}})
	require.Equal(t, [][][]types.Decimal64{{{125}}}, deep.RowAny(0))
	for scale, chType := range map[int]string{1: "Decimal(18, 1)", 2: "Decimal(18, 2)"} {
		header(deep, "Array(Array(Array("+chType+")))")
		require.Equal(t, [][][]types.Decimal{{{one(scale)}}}, deep.RowAny(0))
		require.Equal(t, [][]types.Decimal{{one(scale)}}, lists.RowAny(0))
		require.Equal(t, []types.Decimal{one(scale)}, list.RowAny(0))
		require.Equal(t, one(scale), items.RowAny(0))
	}

	// also when the items have their header before there is a list
	small := New[types.Decimal32]().Nullable()
	header(small, "Nullable(Decimal(9, 2))")
	smalls := small.Array()
	value := types.Decimal32(125)
	smalls.AppendP([]*types.Decimal32{&value, nil})
	want := one(2)
	require.Equal(t, []*types.Decimal{&want, nil}, smalls.RowAny(0))

	// a longer Decimal has its own type
	wide := New[types.Decimal128]().Array()
	header(wide, "Array(Decimal(38, 2))")
	wide.Append([]types.Decimal128{{}})
	require.Equal(t, []types.Decimal128{{}}, wide.RowAny(0))
}

// A list of no column can be created, as before it looked for decimals.
func TestArrayOfNilColumn(t *testing.T) {
	t.Parallel()
	require.NotPanics(t, func() {
		NewArray[types.Decimal64]((*Base[types.Decimal64])(nil))
		NewArrayBase((*Base[int64])(nil))
		NewArrayBase(NewArrayBase(nil))
		NewArray2[types.Decimal64](nil)
		NewArrayNullable[types.Decimal64]((*BaseNullable[types.Decimal64])(nil))
		NewBaseNullable[types.Decimal64](nil).Array()
	})
}
