package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/types"
)

func TestDynamicDecimal(t *testing.T) {
	src, dst := NewDynamic(), NewDynamic()
	a, b, c := types.NewDecimal(123, 2), types.NewDecimal(-1235, 3), types.NewDecimal(5, 0)
	for _, v := range []any{a, b, int64(123), &a, c, (*types.Decimal)(nil)} {
		require.True(t, src.canAppend(v))
		require.NoError(t, src.AppendAny(v))
	}
	require.NoError(t, src.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	roundTripDynamicJSON(t, src, dst)
	require.NoError(t, dst.AppendAny(b)) // to a column that was read, with a type it has and one it has not
	require.NoError(t, dst.AppendAny(types.NewDecimal(19, 1)))
	for _, col := range []*Dynamic{src, dst} {
		for row, want := range map[int]types.Decimal{0: a, 1: b, 3: a, 4: c} {
			var got types.Decimal
			var p *types.Decimal
			var f float64
			require.NoError(t, col.Scan(row, &got))
			require.NoError(t, col.Scan(row, &p))
			require.NoError(t, col.Scan(row, &f))
			require.Equal(t, want, got)
			require.Equal(t, &want, p)
			require.InDelta(t, want.Value.Float64(want.Scale), f, 0)
		}
		require.Equal(t, int64(123), col.Row(2))
		got, p := a, &a
		require.NoError(t, col.Scan(5, &got)) // NULL
		require.NoError(t, col.Scan(5, &p))
		require.Zero(t, got)
		require.Nil(t, p)
		require.Error(t, col.Scan(2, &got)) // an integer
	}
	require.Equal(t, `-1.235`, string(dst.ToJSON(6, true, nil)))
	require.Equal(t, `1.9`, string(dst.ToJSON(7, true, nil)))
}

func TestDynamicDecimalRefused(t *testing.T) {
	src, read := NewDynamic(), NewDynamic()
	require.NoError(t, src.AppendAny(int64(1)))
	require.NoError(t, src.AppendAny(int32(1)))
	require.NoError(t, src.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	roundTripDynamicJSON(t, src, read)
	small := types.Decimal64(123)
	for _, col := range []*Dynamic{src, read} {
		for _, v := range []any{
			types.Decimal32(1), small, &small, []types.Decimal64{1}, types.Decimal128{Lo: 1},
			types.NewDecimal(1, -1), types.NewDecimal(1, 19), types.NewDecimal(1e18, 2), types.NewDecimal(-1e18, 2),
			[]types.Decimal{{}}, [2]types.Decimal{},
		} {
			require.False(t, col.canAppend(v), "%T %v", v, v)
			require.Error(t, col.AppendAny(v), "%T %v", v, v)
			require.Equal(t, 2, col.NumRow())
		}
		require.NoError(t, col.AppendAny(types.NewDecimal(1e18-1, 18)))
		require.False(t, col.canAppend(small))
		require.Error(t, col.AppendAny(small)) // not with a Decimal member either
		require.Equal(t, 3, col.NumRow())
	}
}

func TestJSONDecimal(t *testing.T) {
	type row struct {
		A  types.Decimal  `json:"a"`
		B  *types.Decimal `json:"b"`
		In struct {
			C types.Decimal `json:"c"`
		} `json:"in"`
	}
	b := types.NewDecimal(-1235, 3)
	want := row{A: types.NewDecimal(123, 2), B: &b}
	want.In.C = types.NewDecimal(15, 1)
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_types=1)", "JSON(a Dynamic)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(want))
		require.NoError(t, src.AppendAny(map[string]any{"a": b, "b": &b, "in": map[string]any{"c": b}}))
		require.NoError(t, src.AppendAny(row{}))
		require.NoError(t, src.AppendAny(map[string]any{"l": []row{want}}))
		roundTripDynamicJSON(t, src, dst)
		require.JSONEq(t, `{"a":"1.23","b":"-1.235","in":{"c":"1.5"}}`, string(dst.ToJSON(0, false, nil)), chType)
		same := row{A: b, B: &b}
		same.In.C = b
		for _, col := range []*JSON{src, dst} {
			for i, want := range []row{want, same, {}} {
				got := row{A: b, B: &b}
				require.NoError(t, col.Scan(i, &got), chType)
				require.Equal(t, want, got, chType)
			}
			var list struct {
				L []row `json:"l"`
			}
			require.NoError(t, col.Scan(3, &list), chType)
			require.Equal(t, []row{want}, list.L, chType)
		}
		require.ErrorContains(t, dst.AppendAny(b), "not an object")
		require.Error(t, dst.AppendAny(row{A: types.NewDecimal(1, 19)}))
		require.Equal(t, 4, dst.NumRow())
	}
	col := typedJSON(t, "JSON(a Decimal(18, 2))") // it takes a types.Decimal64 too
	require.NoError(t, col.AppendAny(map[string]any{"a": types.Decimal64(123)}))
	var got row
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, want.A, got.A)
}

func TestDynamicDecimalNamedPointer(t *testing.T) {
	type price *types.Decimal
	col := NewDynamic()
	d := types.NewDecimal(123, 2)
	require.NoError(t, col.AppendAny(price(&d)))
	require.NoError(t, col.AppendAny(price(nil)))
	var got types.Decimal
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, d, got)
	require.True(t, col.RowIsNil(1))
}

func TestJSONDecimalField(t *testing.T) {
	type embedded struct {
		types.Decimal `json:"p"`
	}
	want := embedded{types.NewDecimal(123, 2)}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(want))
		roundTripDynamicJSON(t, src, dst)
		require.JSONEq(t, `{"p":"1.23"}`, string(dst.ToJSON(0, false, nil)))
		var got embedded
		require.NoError(t, dst.Scan(0, &got))
		require.Equal(t, want, got)
		var f struct {
			P *float64 `json:"p"`
		}
		require.NoError(t, dst.Scan(0, &f), chType)
		require.InDelta(t, 1.23, *f.P, 0)
	}
	col := typedJSON(t, "JSON(p Nullable(Decimal(18, 1)))")
	require.Error(t, col.AppendAny(want)) // 1.23 has another digit
	require.Zero(t, col.NumRow())
	require.NoError(t, col.AppendAny(embedded{types.NewDecimal(120, 2)}))
	require.NoError(t, col.AppendAny(embedded{}))
	var got embedded
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, types.NewDecimal(12, 1), got.Decimal)
	require.False(t, isNullAt(col.typedColumns[0], 1)) // not NULL for a zero
}

func TestJSONDecimalMap(t *testing.T) {
	type row struct {
		M map[string]types.Decimal `json:"m"`
	}
	want := row{map[string]types.Decimal{"a": types.NewDecimal(123, 2)}}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=1)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(row{map[string]types.Decimal{"a": want.M["a"]}}))
		require.NoError(t, src.AppendAny(row{map[string]types.Decimal{"a": types.NewDecimal(7, 1)}}))
		roundTripDynamicJSON(t, src, dst)
		for i, d := range []types.Decimal{want.M["a"], types.NewDecimal(7, 1)} {
			var got row
			require.NoError(t, dst.Scan(i, &got), chType)
			require.Equal(t, map[string]types.Decimal{"a": d}, got.M, chType)
			var pointers struct {
				M map[string]*types.Decimal `json:"m"`
			}
			require.NoError(t, dst.Scan(i, &pointers), chType)
			require.Equal(t, map[string]*types.Decimal{"a": &d}, pointers.M, chType)
		}
	}
	col := typedJSON(t, "JSON")
	require.NoError(t, col.AppendAny(map[string]any{"m": map[string]any{"a": int64(1)}}))
	require.NoError(t, col.AppendAny(map[string]any{"m": map[string]any{"a": map[string]any{"b": want.M["a"]}}}))
	require.Error(t, col.Scan(0, new(row))) // not a decimal
	require.Error(t, col.Scan(1, new(row))) // an object
}

func TestNullableDecimalScan(t *testing.T) {
	want := types.NewDecimal(123, 2)
	col := New[types.Decimal64]().Nullable()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("Nullable(Decimal(18, 2))")}))
	col.Append(123)
	col.AppendNil()
	got, p := types.Decimal{}, (*types.Decimal)(nil)
	require.NoError(t, col.Scan(0, &got))
	require.NoError(t, col.Scan(0, &p))
	require.Equal(t, want, got)
	require.Equal(t, &want, p)
	var v any
	require.NoError(t, col.Scan(0, &v))
	require.Equal(t, want, v)
	require.NoError(t, col.Scan(1, &got))
	require.NoError(t, col.Scan(1, &p))
	require.Zero(t, got)
	require.Nil(t, p)
}

// A Decimal of another size is refused, and the column does not read its values as one.
func TestDecimalRefusedHeader(t *testing.T) {
	t.Parallel()
	col := New[types.Decimal32]()
	col.Append(-125)
	col.Append(7)
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("Decimal(9, 2)")}))
	require.Error(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("Decimal(18, 3)")}))

	var d types.Decimal
	require.Error(t, col.Scan(0, &d))
	var v any
	require.NoError(t, col.Scan(0, &v))
	require.Equal(t, types.Decimal32(-125), v)
	require.Equal(t, "-125", string(col.ToJSON(0, false, nil)))
}
