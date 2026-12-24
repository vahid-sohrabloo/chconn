package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A Decimal128 or Decimal256 is a value at a typed path, not an object.
func TestJSONWideDecimalInStruct(t *testing.T) {
	type nested struct {
		C types.Decimal256 `json:"c"`
	}
	type value struct {
		A types.Decimal128 `json:"a"`
		B types.Decimal256 `json:"b"`
		N nested           `json:"n"`
	}
	type pointer struct {
		A *types.Decimal128 `json:"a"`
		B *types.Decimal256 `json:"b"`
		N nested            `json:"n"`
	}
	want := value{
		A: types.Decimal128{Lo: 7, Hi: -1},
		B: types.Decimal256{Lo: types.Uint128{Lo: 8, Hi: 1}, Hi: types.Int128{Lo: 9}},
		N: nested{types.Decimal256{Lo: types.Uint128{Lo: 10}}},
	}
	for _, chType := range []string{
		"JSON(a Decimal(38, 2), b Decimal(76, 3), n.c Decimal(76, 0))",
		"JSON(a Nullable(Decimal(38, 2)), b Nullable(Decimal(76, 3)), n.c Nullable(Decimal(76, 0)))",
		"JSON(a Variant(Decimal(38, 2), String), b Variant(Decimal(76, 3), String), n.c Variant(Decimal(76, 0), String))",
	} {
		t.Run(chType, func(t *testing.T) {
			src, dst := typedJSON(t, chType), typedJSON(t, chType)
			require.NoError(t, src.AppendAny(want))
			require.NoError(t, src.AppendAny(pointer{&want.A, &want.B, want.N}))
			require.NoError(t, src.AppendAny(&want)) // its fields have an address
			roundTripDynamicJSON(t, src, dst)
			for row := range 3 {
				var got value
				require.NoError(t, dst.Scan(row, &got))
				require.Equal(t, want, got)
				var p pointer
				require.NoError(t, dst.Scan(row, &p))
				require.Equal(t, pointer{&want.A, &want.B, want.N}, p)
			}
		})
	}
}

func TestJSONWideDecimalInTypedMap(t *testing.T) {
	want := types.Decimal256{Lo: types.Uint128{Lo: 7}, Hi: types.Int128{Hi: -1}}
	type entries struct {
		A types.Decimal256  `json:"a"`
		B *types.Decimal256 `json:"b"`
	}
	for _, chType := range []string{
		"JSON(j Map(String, Decimal(76, 2)))",
		"JSON(j Map(String, Nullable(Decimal(76, 2))))",
	} {
		col := typedJSON(t, chType)
		require.NoError(t, col.AppendAny(map[string]any{"j": map[string]types.Decimal256{"a": want, "b": want}}), chType)
		var got struct {
			J entries `json:"j"`
		}
		require.NoError(t, col.Scan(0, &got), chType)
		require.Equal(t, entries{want, &want}, got.J, chType)
	}
}

// A NULL and a path without a value are zero, or nil in a pointer.
func TestJSONWideDecimalNull(t *testing.T) {
	col := typedJSON(t, "JSON(a Nullable(Decimal(38, 2)), b Nullable(Decimal(38, 2)))")
	type row struct {
		A types.Decimal128  `json:"a"`
		B *types.Decimal128 `json:"b"`
	}
	require.NoError(t, col.AppendAny(map[string]any{}))
	got := row{types.Decimal128{Lo: 7}, &types.Decimal128{Lo: 8}}
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, row{}, got)
}
