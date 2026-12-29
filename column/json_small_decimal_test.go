package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// Without its scale, 1.23 would be stored as 123.
func TestJSONSmallDecimalWithoutType(t *testing.T) {
	type d32 struct {
		D types.Decimal32 `json:"d"`
	}
	type d64 struct {
		D types.Decimal64 `json:"d"`
	}
	type D64 d64
	one := types.Decimal64(123)
	rows := []any{
		d32{123}, d32{}, d64{one}, struct{ P *types.Decimal64 }{&one}, struct{ In d64 }{d64{one}},
		map[string]any{"d": types.Decimal32(123)}, map[string]any{"d": &one}, map[string]any{"d": []types.Decimal64{one}},
		map[string]any{"d": [][]*types.Decimal32{{nil}}}, map[string]any{"d": []d64{{one}}},
		map[string]any{"d": map[string]types.Decimal64{"x": one}},
		struct{ D any }{one}, struct{ D64 }{D64{one}},
	}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(x Int64)"} {
		src, col := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"x": int64(1), "d": int64(5)}))
		roundTripDynamicJSON(t, src, col)
		for _, c := range []*JSON{src, col} { // appended and read
			for _, row := range rows {
				require.ErrorContains(t, c.AppendAny(row), "has no scale", "%s %T", chType, row)
				require.Equal(t, 1, c.NumRow())
			}
			require.NoError(t, c.AppendAny(map[string]any{"x": int64(2), "d": int64(6)}))
			require.JSONEq(t, `{"x":"2","d":"6"}`, string(c.ToJSON(1, false, nil)))
		}
	}
}

func TestJSONSmallDecimalWithType(t *testing.T) {
	type row struct {
		A types.Decimal32   `json:"a"`
		B *types.Decimal64  `json:"b"`
		L []types.Decimal64 `json:"l"`
	}
	b := types.Decimal64(-12345)
	want := row{A: 123, B: &b, L: []types.Decimal64{1, 2}}
	const chType = "JSON(a Decimal(9, 2), b Nullable(Decimal(18, 3)), l Array(Decimal(18, 1)))"
	src, dst := typedJSON(t, chType), typedJSON(t, chType)
	require.NoError(t, src.AppendAny(want))
	require.NoError(t, src.AppendAny(row{}))
	roundTripDynamicJSON(t, src, dst)
	var got row
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, want, got)
}
