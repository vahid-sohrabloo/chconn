package column

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/types"
)

// A row of a Decimal as an any has its scale, and the column takes it back.
func TestDecimalRowAny(t *testing.T) {
	d := func(value types.Decimal64) types.Decimal { return types.NewDecimal(value, 2) }
	p := func(value types.Decimal64) *types.Decimal { v := d(value); return &v }
	for _, decimal := range []string{"Decimal(9, 2)", "Decimal(18, 2)"} {
		for _, tt := range []struct {
			chType string
			row    any
		}{
			{"%", d(-123)},
			{"Nullable(%)", p(123)},
			{"Nullable(%)", (*types.Decimal)(nil)},
			{"Array(%)", []types.Decimal{d(1), d(-250)}},
			{"Array(%)", []types.Decimal(nil)},
			{"Array(Nullable(%))", []*types.Decimal{p(1), nil}},
			{"Array(Array(%))", [][]types.Decimal{{d(1)}, nil, {d(2), d(3)}}},
			{"Array(Array(Nullable(%)))", [][]*types.Decimal{{p(1), nil}, nil}},
			{"Array(Array(Array(%)))", [][][]types.Decimal{{{d(1)}, nil}, nil, {{d(2), d(3)}}}},
			{"Array(Array(Array(Nullable(%))))", [][][]*types.Decimal{{{p(1), nil}}, nil}},
			{"Tuple(%, String)", []any{d(1), "a"}},
			{"Map(%, %)", map[any]any{d(1): d(2)}},
			{"Variant(%, String)", d(123)},
			{"Variant(Array(%), String)", []types.Decimal{d(1)}},
			{"JSON(a %)", map[string]any{"a": d(5)}},
		} {
			chType := strings.ReplaceAll(tt.chType, "%", decimal)
			t.Run(chType, func(t *testing.T) {
				col, err := ColumnByType([]byte(chType), 0, false, false, "")
				require.NoError(t, err)
				withType(t, col, chType, tt.row, tt.row)
				require.True(t, col.canAppend(tt.row))
				for row := range 2 {
					require.Equal(t, tt.row, col.RowAny(row))
				}
				var got any
				require.NoError(t, col.Scan(1, &got))
				if p, ok := tt.row.(*types.Decimal); ok {
					if p == nil {
						require.Nil(t, got)
						return
					}
					require.Equal(t, *p, got)
					return
				}
				require.Equal(t, tt.row, got)
			})
		}
	}
}

// A column has a decimal exactly or refuses it.
func TestDecimalOfAnotherScale(t *testing.T) {
	for _, tt := range []struct {
		chType string
		value  types.Decimal
		want   types.Decimal64
		ok     bool
	}{
		{"Decimal(9, 2)", types.NewDecimal(15, 1), 150, true},
		{"Decimal(9, 2)", types.NewDecimal(-1500, 3), -150, true},
		{"Decimal(9, 2)", types.NewDecimal(1501, 3), 0, false},
		{"Decimal(5, 2)", types.NewDecimal(99999, 2), 99999, true},
		{"Decimal(5, 2)", types.NewDecimal(-100000, 2), 0, false},
		{"Decimal(18, 18)", types.NewDecimal(9, 1), 900000000000000000, true},
		{"Decimal(18, 18)", types.NewDecimal(10, 0), 0, false},
		{"Decimal(18, 18)", types.NewDecimal(1e17, 0), 0, false},
		{"Decimal(18, 0)", types.NewDecimal(-1<<63, 0), 0, false},
		{"Decimal(18, 0)", types.NewDecimal(1, 19), 0, false},
		{"Decimal(18, 0)", types.NewDecimal(1, -1), 0, false},
		{"Decimal(38, 0)", types.NewDecimal(1, 0), 0, false},
		{"Int64", types.NewDecimal(1, 0), 0, false},
	} {
		col, err := ColumnByType([]byte(tt.chType), 0, false, false, "")
		require.NoError(t, err)
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(tt.chType)}))
		require.Equal(t, tt.ok, col.canAppend(tt.value), "%s %v", tt.chType, tt.value)
		if !tt.ok {
			require.Error(t, col.AppendAny(tt.value))
			require.Zero(t, col.NumRow())
			continue
		}
		require.NoError(t, col.AppendAny(tt.value))
		require.Equal(t, tt.want, col.RowAny(0).(types.Decimal).Value)
	}
	require.ErrorContains(t, New[types.Decimal64]().AppendAny(types.NewDecimal(1, 0)), "no type yet")
}

// Of two decimals, a Variant takes the one with the same scale.
func TestVariantDecimalScale(t *testing.T) {
	const chType = "Variant(Decimal(18, 4), Decimal(18, 2))"
	col, err := ColumnByType([]byte(chType), 0, false, false, "")
	require.NoError(t, err)
	withType(t, col, chType, types.NewDecimal(123, 2), types.NewDecimal(123, 4), types.NewDecimal(15, 1))
	require.Equal(t, types.NewDecimal(123, 2), col.RowAny(0))
	require.Equal(t, types.NewDecimal(123, 4), col.RowAny(1))
	require.Error(t, col.AppendAny(types.NewDecimal(1, 5)))
}

// A sql.Scanner gets the text, as the digits alone are another number.
func TestDecimalScanner(t *testing.T) {
	for _, chType := range []string{"Decimal(9, 2)", "Nullable(Decimal(18, 2))"} {
		col, err := ColumnByType([]byte(chType), 0, false, false, "")
		require.NoError(t, err)
		withType(t, col, chType, types.NewDecimal(-5, 2))
		var f sql.NullFloat64
		var s sql.NullString
		require.NoError(t, col.Scan(0, &f))
		require.NoError(t, col.Scan(0, &s))
		require.Equal(t, sql.NullFloat64{Float64: -0.05, Valid: true}, f)
		require.Equal(t, sql.NullString{String: "-0.05", Valid: true}, s)
	}
}
