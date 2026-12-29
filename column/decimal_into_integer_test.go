package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func integerColumn[T BaseType](t *testing.T, chType string) *Base[T] {
	t.Helper()
	col := New[T]()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	return col
}

// An integer column would store 1.23 as 123.
func TestDecimalIntoInteger(t *testing.T) {
	for _, col := range []ColumnCore{
		integerColumn[int64](t, "Int64"), integerColumn[int32](t, "Int32"),
		integerColumn[types.Int128](t, "Int128"), integerColumn[types.Int256](t, "Int256"),
		NewVariant(New[int64](), New[int32](), New[types.Int128](), New[types.Int256]()),
		NewDynamic(New[int64](), New[int32](), New[types.Int128](), New[types.Int256]()),
	} {
		for _, v := range []any{types.Decimal32(1), types.Decimal64(1), types.Decimal128{Lo: 1}, types.Decimal256{}} {
			require.False(t, col.canAppend(v), "%s %T", col.FullType(), v)
			require.Error(t, col.AppendAny(v), "%s %T", col.FullType(), v)
			require.Zero(t, col.NumRow())
		}
	}
	for chType, value := range map[string]any{
		"JSON(a Int64)": types.Decimal64(1), "JSON(a Nullable(Int64))": types.Decimal64(1), "JSON(a Array(Int64))": []types.Decimal64{1},
	} {
		json := typedJSON(t, chType)
		require.ErrorContains(t, json.AppendAny(map[string]any{"a": value}), "has no scale", chType)
		require.Zero(t, json.NumRow())
	}
}

func TestDecimalIntoVariantOfLists(t *testing.T) {
	ints, decimals := New[int64]().Array(), New[types.Decimal64]().Array()
	maps := NewMap(NewString(), New[int64]())
	list, one := []types.Decimal64{123}, types.Decimal64(1)
	for _, col := range []ColumnCore{NewVariant(ints, maps), NewDynamic(New[int64]().Array(), NewMap(NewString(), New[int64]()))} {
		for _, v := range []any{list, []*types.Decimal64{&one}, map[string]types.Decimal64{"a": 1}} {
			require.False(t, col.canAppend(v), "%T", v)
			require.Error(t, col.AppendAny(v), "%T", v)
		}
		require.Zero(t, col.NumRow())
		require.NoError(t, col.AppendAny([]int64{1}))
	}
	both := NewVariant(New[int64]().Array(), decimals)
	require.NoError(t, both.AppendAny(list))
	require.Equal(t, 1, decimals.NumRow())
}

// The integers of a Decimal column are its digits, and the type of a column that has
// none yet can be a Decimal.
func TestDecimalIntoIntegerOfDecimal(t *testing.T) {
	d := types.Decimal64(123)
	type named int64
	for _, col := range []*Base[int64]{integerColumn[int64](t, "Decimal(18, 2)"), New[int64]()} {
		require.NoError(t, col.AppendAny(d))
		require.Equal(t, int64(123), col.Row(0))
	}
	require.NoError(t, integerColumn[int64](t, "Int64").AppendAny(named(5)))
	json := typedJSON(t, "JSON(a Decimal(18, 2), n Nullable(Decimal(18, 2)))")
	require.NoError(t, json.AppendAny(map[string]any{"a": d, "n": d}))
	require.JSONEq(t, `{"a":"1.23","n":"1.23"}`, string(json.ToJSON(0, false, nil)))
	variant := NewVariant(New[types.Decimal64](), New[int64]())
	require.NoError(t, variant.AppendAny(d))
	require.Equal(t, d, variant.Row(0))
}
