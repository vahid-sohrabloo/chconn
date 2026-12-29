package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type wideNumbers struct {
	A types.Int128  `json:"a"`
	B types.Uint128 `json:"b"`
	C types.Int256  `json:"c"`
	N struct {
		D types.Uint256 `json:"d"`
	} `json:"n"`
	P *types.Int128 `json:"p"`
}

func newWideNumbers() (v wideNumbers) {
	v.A = types.Int128From64(-5)
	v.B = types.Uint128{Lo: 1, Hi: 2}
	v.C = types.Int256From64(-7)
	v.N.D = types.Uint256{Lo: types.Uint128{Lo: 3}, Hi: types.Uint128{Hi: 4}}
	v.P = &v.A
	return v
}

func wideNumbersPaths(v *wideNumbers) map[string]any {
	return map[string]any{"a": v.A, "b": v.B, "c": v.C, "n": map[string]any{"d": v.N.D}, "p": *v.P}
}

// A number of 128 or 256 bits is one value at a path without a type, not an object of its parts.
func TestJSONWideNumber(t *testing.T) {
	v := newWideNumbers()
	paths := wideNumbersPaths(&v)
	withPointers := map[string]any{"a": &v.A, "b": &v.B, "c": &v.C, "n": &v.N, "p": &v.P}
	for name, row := range map[string]any{"struct": v, "pointer": &v, "map": paths, "map of pointers": withPointers} {
		t.Run(name, func(t *testing.T) {
			src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
			require.NoError(t, src.AppendAny(row))
			roundTripDynamicJSON(t, src, dst)
			require.ElementsMatch(t, []string{"a", "b", "c", "n.d", "p"}, dst.dynamicPaths)
			require.Equal(t, paths, dst.Row(0))
			var got wideNumbers
			require.NoError(t, dst.Scan(0, &got))
			require.Equal(t, v, got)
		})
	}
}

func TestJSONWideNumberLists(t *testing.T) {
	type item struct {
		N types.Uint256 `json:"n"`
	}
	type lists struct {
		L [][]types.Int128         `json:"l"`
		P []*types.Int128          `json:"p"`
		O []item                   `json:"o"`
		M map[string]types.Uint128 `json:"m"`
		I *item                    `json:"i"`
	}
	n := types.Int128From64(-1)
	want := lists{
		L: [][]types.Int128{{n}, {n, n}}, P: []*types.Int128{&n, nil}, O: []item{{types.Uint256From64(6)}},
		M: map[string]types.Uint128{"x": types.Uint128From64(7)}, I: &item{types.Uint256From64(8)},
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	require.NoError(t, src.AppendAny(want))
	roundTripDynamicJSON(t, src, dst)
	var got lists
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, want, got)
}

// A zero is a value, as that of another number is.
func TestJSONWideNumberZero(t *testing.T) {
	type value struct {
		A types.Int128  `json:"a"`
		O types.Uint256 `json:"o,omitzero"`
	}
	col := typedJSON(t, "JSON")
	require.NoError(t, col.AppendAny(value{}))
	require.Equal(t, map[string]any{"a": types.Int128{}}, col.Row(0))
}

// Until v3.7 a struct stored the parts of a wide number as paths.
func TestJSONWideNumberOfOldRow(t *testing.T) {
	want := newWideNumbers()
	parts := func(lo, hi any) map[string]any { return map[string]any{"Lo": lo, "Hi": hi} }
	a := parts(want.A.Lo, want.A.Hi)
	old := map[string]any{
		"a": a, "b": parts(want.B.Lo, want.B.Hi),
		"c": parts(parts(want.C.Lo.Lo, want.C.Lo.Hi), parts(want.C.Hi.Lo, want.C.Hi.Hi)),
		"n": map[string]any{"d": parts(parts(want.N.D.Lo.Lo, want.N.D.Lo.Hi), parts(want.N.D.Hi.Lo, want.N.D.Hi.Hi))},
		"p": a,
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	require.NoError(t, src.AppendAny(old))
	require.NoError(t, src.AppendAny(want)) // both in one block
	require.NoError(t, src.AppendAny(map[string]any{}))
	roundTripDynamicJSON(t, src, dst)
	var got wideNumbers
	for row := range 2 {
		require.NoError(t, dst.Scan(row, &got))
		require.Equal(t, want, got, "row %d", row)
	}
	require.NoError(t, dst.Scan(2, &got))
	require.Equal(t, wideNumbers{}, got)
}

// A Decimal does not know its scale, so without a type of its path its value is not known.
func TestJSONWideDecimalWithoutType(t *testing.T) {
	type d128 struct {
		D types.Decimal128 `json:"d"`
	}
	type d256 struct {
		D types.Decimal256 `json:"d"`
	}
	one := types.Decimal128{Lo: 1}
	for _, row := range []any{
		d128{one}, d128{}, d256{types.Decimal256{Lo: types.Uint128{Lo: 1}}}, map[string]any{"d": one},
		map[string]any{"d": &one}, map[string]any{"d": []types.Decimal128{one}},
	} {
		col := typedJSON(t, "JSON")
		require.NoError(t, col.AppendAny(map[string]any{"x": int64(1)}))
		require.ErrorContains(t, col.AppendAny(row), "has no scale", "%T", row)
		require.Equal(t, 1, col.NumRow())
	}
}

func TestDynamicWideNumber(t *testing.T) {
	want := []any{types.Int128From64(-1), types.Uint128From64(2), types.Int256From64(-3), types.Uint256From64(4), int64(5), nil}
	src, dst := NewDynamic(), NewDynamic()
	for _, v := range want {
		require.NoError(t, src.AppendAny(v))
	}
	require.NoError(t, src.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	roundTripDynamicJSON(t, src, dst)
	require.Equal(t, want, dst.Data())
	require.NoError(t, dst.AppendAny(want[0])) // to a column that was read
	require.Equal(t, want[0], dst.Row(len(want)))
}

// The row itself is an object.
func TestJSONWideNumberIsNoObject(t *testing.T) {
	n := types.Int128From64(1)
	col := typedJSON(t, "JSON")
	require.ErrorContains(t, col.AppendAny(n), "not an object")
	require.ErrorContains(t, col.AppendAny(&n), "not an object")
	require.Zero(t, col.NumRow())
	variant := NewVariant(NewJSON(), New[types.Int128]())
	require.NoError(t, variant.AppendAny(n))
	require.Equal(t, n, variant.Row(0))
}

// The server gives a typed path for a part, from when a struct stored the parts, its zero
// next to a number. That is not a part of the number.
func TestJSONWideNumberWithTypedPart(t *testing.T) {
	type value struct {
		A types.Uint128  `json:"a"`
		B *types.Uint256 `json:"b"`
	}
	want := value{types.Uint128{Lo: 5, Hi: 9}, &types.Uint256{Hi: types.Uint128{Lo: 7}}}
	for _, chType := range []string{
		"JSON(a.Lo UInt64, b.Hi.Lo UInt64)", "JSON(a Nullable(UInt128), a.Lo UInt64, b.Hi.Lo UInt64)",
		"JSON(max_dynamic_paths=0, a.Lo UInt64, b.Hi.Lo UInt64)",
	} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(map[string]any{"a": want.A, "a.Lo": uint64(0), "b": want.B, "b.Hi.Lo": uint64(0)}))
		roundTripDynamicJSON(t, src, dst)
		var got value
		require.NoError(t, dst.Scan(0, &got))
		require.Equal(t, want, got, chType)

		src, dst = typedJSON(t, chType), typedJSON(t, chType) // the number is there, and 0
		zero := map[string]any{"a": types.Uint128{}, "a.Lo": uint64(7), "b": types.Uint256{}, "b.Hi.Lo": uint64(7)}
		require.NoError(t, src.AppendAny(zero))
		roundTripDynamicJSON(t, src, dst)
		require.NoError(t, dst.Scan(0, &got))
		require.Equal(t, value{B: &types.Uint256{}}, got, chType)
	}
	col := typedJSON(t, "JSON(a Map(String, UInt64), a.Lo UInt64)") // both have parts
	require.NoError(t, col.AppendAny(map[string]any{"a": map[string]uint64{"Hi": 9}, "a.Lo": uint64(5)}))
	var got value
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, value{A: want.A}, got)
}

// The parts could be in a Map at a typed path too.
func TestJSONWideNumberOfOldMap(t *testing.T) {
	type numbers struct {
		A types.Uint128 `json:"a"`
		B types.Uint256 `json:"b"`
		C types.Uint128 `json:"c"`
	}
	type value struct {
		J numbers        `json:"j"`
		N types.Uint128  `json:"n"`
		P *types.Uint128 `json:"p"`
	}
	want := value{
		J: numbers{A: types.Uint128{Lo: 5, Hi: 9}, B: types.Uint256{Hi: types.Uint128{Lo: 7}}},
		N: types.Uint128{Lo: 1, Hi: 2}, P: &types.Uint128{Lo: 3},
	}
	col := typedJSON(t, "JSON(j Map(String, UInt64), n Map(String, UInt64), p Map(String, UInt64))")
	type parts = map[string]uint64
	require.NoError(t, col.AppendAny(map[string]any{
		"j": parts{"a.Lo": 5, "a.Hi": 9, "b.Hi.Lo": 7, "b.Lo.x": 1, "x.Lo": 1}, "n": parts{"Lo": 1, "Hi": 2}, "p": parts{"Lo": 3},
	}))
	one := types.Uint128{Lo: 1, Hi: 1}
	got := value{J: numbers{A: one, B: types.Uint256{Lo: one, Hi: one}, C: one}, N: one, P: &one}
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, want, got)
}
