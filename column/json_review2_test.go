package column

import (
	"database/sql/driver"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

type objectAB struct {
	A *int64 `json:"a"`
	B *int64 `json:"b"`
}

// A value that cannot be decoded is an error, and not a NULL.
func TestJSONScanBadSharedValue(t *testing.T) {
	for _, tc := range []struct{ chType, path string }{
		{"JSON(j Dynamic(max_types=0), j.a Int64)", "j"},
		{"JSON(j.a Int64, j.b Dynamic(max_types=0))", "j.b"},
		{"JSON(j.b Dynamic(max_types=0))", "j.b"},
	} {
		src, dst := typedJSON(t, tc.chType), typedJSON(t, tc.chType)
		row := map[string]any{}
		if _, ok := src.typedPathIndex["j.a"]; ok {
			row["j.a"] = int64(7)
		}
		shared := NewSharedVariant()
		i := src.typedPathIndex[tc.path]
		src.typedColumns[i] = NewDynamic(shared)
		require.NoError(t, src.AppendAny(row), tc.chType)
		src.typedColumns[i].Remove(0)
		require.NoError(t, shared.AppendAny(string([]byte{byte(helper.BinaryTypeIndexUInt16), 5})), tc.chType)
		roundTripDynamicJSON(t, src, dst)
		var p struct {
			J *objectAB `json:"j"`
		}
		require.ErrorContains(t, dst.Scan(0, &p), "unexpected EOF", tc.chType)
		var m struct {
			J map[string]any `json:"j"`
		}
		require.ErrorContains(t, dst.Scan(0, &m), "unexpected EOF", tc.chType)
	}
}

// The map that Scan makes has no NULLs, wherever they are.
func TestJSONScanMapWithoutNulls(t *testing.T) {
	type object = map[string]any
	type row struct {
		J object    `json:"j"`
		K *objectAB `json:"k"`
	}
	src := typedJSON(t, "JSON(j.a Int64, j.b Nullable(Int64), j.k.c Nullable(Int64), j.k.d Int64, j.l.e Nullable(Int64))")
	want := row{J: object{"a": int64(7), "k": object{"d": int64(8)}}}
	require.NoError(t, src.AppendAny(want))
	var got row
	require.NoError(t, src.Scan(0, &got))
	require.Equal(t, want, got)

	const chType = "JSON(j.a Nullable(Int64), k.a Nullable(Int64))"
	src, dst := typedJSON(t, chType), typedJSON(t, chType)
	require.NoError(t, src.AppendAny(row{}))
	shared := NewMap(NewString(), NewString())
	null := string([]byte{byte(helper.BinaryTypeIndexNothing)})
	shared.Append(map[string]string{"j.b": null, "k.b": null})
	src.sharedData = shared
	roundTripDynamicJSON(t, src, dst)
	got = row{}
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, row{}, got)
}

type longZero struct{}

func (longZero) Value() (driver.Value, error) { return "xyz", nil }
func (*longZero) Scan(any) error              { return nil }

// A zero field with a value that is too long is no value where there can be a NULL.
func TestJSONZeroFieldTooLong(t *testing.T) {
	for chType, null := range map[string]bool{
		"Nullable(FixedString(2))": true, "LowCardinality(Nullable(FixedString(2)))": true, "Variant(FixedString(2), Int64)": true,
		"Nullable(FixedString(3))": false, "Nullable(String)": false,
	} {
		col := typedJSON(t, "JSON(A "+chType+")")
		require.NoError(t, col.AppendAny(struct{ A longZero }{}), chType)
		require.NoError(t, col.ValidateInsert(), chType)
		require.Equal(t, null, isNilPointer(col.typedColumns[0].RowAny(0)), chType)
	}
}

func TestJSONEnumZeroWhitespace(t *testing.T) {
	type status int8
	col := typedJSON(t, "JSON(A Enum8('one' = 1,\n\t'zero'\t=\t0\n))")
	require.NoError(t, col.AppendAny(map[string]any{"A": status(0)}))
	require.NoError(t, col.AppendAny(struct{ A status }{}))
}

// Text goes to the JSON again only when no object row was there.
func TestVariantTextAfterRemovedJSON(t *testing.T) {
	object, text := []any{map[string]any{"A": int64(1)}}, []any{`{"A":2}`}
	refused := []any{map[string]any{"A": int64(1)}, map[string]any{"A": "bad"}}
	for name, tc := range map[string]struct {
		change func(v *Variant)
		json   bool
	}{
		"refused": {func(v *Variant) { require.Error(t, v.AppendAny(refused)) }, true},
		"deleted": {func(v *Variant) { require.NoError(t, v.AppendAny(object)); v.Delete(0, 1) }, false},
		"removed": {func(v *Variant) { require.NoError(t, v.AppendAny(object)); v.Remove(0) }, false},
		"deleted by func": {func(v *Variant) {
			require.NoError(t, v.AppendAny(object))
			v.DeleteFunc(func(int) bool { return true })
		}, false},
		"removed, refused": {func(v *Variant) {
			require.NoError(t, v.AppendAny(object))
			v.Remove(0)
			require.Error(t, v.AppendAny(refused))
		}, false},
		"refused, then a row": {func(v *Variant) {
			require.Error(t, v.AppendAny(refused))
			require.NoError(t, v.AppendAny(object))
			v.Remove(0)
		}, false},
		"a row, then refused": {func(v *Variant) {
			require.NoError(t, v.AppendAny(object))
			require.Error(t, v.AppendAny(refused))
			v.Remove(0)
		}, false},
		"refused around it":  {func(v *Variant) { require.Error(t, NewArrayBase(v).AppendAny([]any{object, func() {}})) }, true},
		"refused in a tuple": {func(v *Variant) { require.Error(t, NewTuple(v, New[int64]()).AppendAny([]any{object, "bad"})) }, true},
		"refused in a map": {func(v *Variant) {
			require.Error(t, NewMapBase(v, New[int64]()).AppendAny(map[*[]any]any{&object: "bad"}))
		}, true},
		"refused, two objects": {func(v *Variant) { require.Error(t, NewArrayBase(v).AppendAny([]any{object, object, func() {}})) }, true},
	} {
		list, strs := typedJSON(t, "JSON(A Int64)").Array(), NewString().Array()
		v := NewVariant(list, strs)
		tc.change(v)
		require.Zero(t, v.NumRow(), name)
		require.NoError(t, v.AppendAny(text), name)
		require.Equal(t, tc.json, list.NumRow() == 1, name)
		require.Equal(t, tc.json, strs.NumRow() == 0, name)
	}
}

func TestJSONTextScanNil(t *testing.T) {
	col := typedJSON(t, "JSON")
	require.NoError(t, col.AppendAny("{}"))
	for _, dest := range []any{(*string)(nil), (*[]byte)(nil), (*any)(nil), nil} {
		require.Error(t, col.Scan(0, dest), "%T", dest)
	}
}

// An object at a typed path is whole: a dotted path next to it is not in it, for a
// struct as for a pointer. A typed path below takes its key out of the object.
func TestJSONScanWholeObjectAndDottedPath(t *testing.T) {
	type object = map[string]any
	type inner struct {
		A int64 `json:"a"`
		K struct {
			C int64 `json:"c"`
		} `json:"k"`
	}
	row := object{"j": object{"a": int64(7), "k": object{"c": int64(1)}}, "j.a": int64(8), "j.k.c": int64(2)}
	for _, tc := range []struct {
		chType string
		row    object
		a, c   int64
	}{
		{"JSON(j JSON)", row, 7, 1},
		{"JSON(j JSON, max_dynamic_paths=0)", row, 7, 1},
		{"JSON(j JSON, j.a Int64)", object{"j": object{"a": int64(7), "k": object{"c": int64(1)}}}, 7, 1},
		{"JSON(j JSON, j.k JSON, max_dynamic_paths=0)", object{"j": object{"a": int64(7), "k": object{"c": int64(1)}}, "j.k.c": int64(2)}, 7, 1},
	} {
		src, dst := typedJSON(t, tc.chType), typedJSON(t, tc.chType)
		require.NoError(t, src.AppendAny(tc.row), tc.chType)
		roundTripDynamicJSON(t, src, dst)
		var value struct {
			J inner `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &value), tc.chType)
		var pointer struct {
			J *inner `json:"j"`
		}
		require.NoError(t, dst.Scan(0, &pointer), tc.chType)
		require.Equal(t, value.J, *pointer.J, tc.chType)
		require.Equal(t, []int64{tc.a, tc.c}, []int64{value.J.A, value.J.K.C}, tc.chType)
	}
}

// A pointer in a struct value gets the paths below it, as in a struct pointer.
func TestJSONScanPointerInSplitObject(t *testing.T) {
	type inner struct {
		A int64     `json:"a"`
		K *objectAB `json:"k"`
	}
	one, two := int64(1), int64(2)
	want := inner{7, &objectAB{&one, &two}}
	col := typedJSON(t, "JSON(j JSON, j.k.a Int64)")
	require.NoError(t, col.AppendAny(struct {
		J inner `json:"j"`
	}{want}))
	var value struct {
		J inner `json:"j"`
	}
	require.NoError(t, col.Scan(0, &value))
	require.Equal(t, want, value.J)
	var pointer struct {
		J *inner `json:"j"`
	}
	require.NoError(t, col.Scan(0, &pointer))
	require.Equal(t, want, *pointer.J)
}

// A NULL of any type is no value below a path.
func TestJSONScanNullBelowTypes(t *testing.T) {
	for _, chType := range []string{
		"Nullable(Int64)", "Nullable(String)", "Nullable(FixedString(2))", "Nullable(Date)", "Nullable(DateTime64(3))", "Nullable(Bool)",
		"Nullable(UUID)", "Nullable(IPv4)", "Nullable(Decimal(9, 2))", "Nullable(Enum8('a' = 1))", "Nullable(UInt256)",
		"LowCardinality(Nullable(String))", "Variant(Int64, String)", "Dynamic", "Dynamic(max_types=0)",
	} {
		col := typedJSON(t, "JSON(j.a "+chType+")")
		require.NoError(t, col.AppendAny(map[string]any{}), chType)
		var got struct {
			J map[string]any `json:"j"`
		}
		require.NoError(t, col.Scan(0, &got), chType)
		require.Nil(t, got.J, chType)
	}
}

// A key that holds a list as an array is a list again, also when the values of the
// Map can be refused.
func TestMapListKeyWithRefusableValue(t *testing.T) {
	type pair struct {
		Col1 any
		Col2 int64
	}
	key := NewTuple2[pair, any, int64](NewDynamic(New[int64](), NewString().Array()), New[int64]())
	col := NewMap[pair, any](key, NewDynamic())
	want := map[pair]any{{Col1: [1]string{"a"}, Col2: 1}: int64(5)}
	require.NoError(t, col.AppendAny(want))
	require.Equal(t, want, col.Row(0))
	require.Equal(t, []any{[]string{"a"}}, key.Columns()[0].(*Dynamic).Data())
}

// The times in a shared object are in the zone of the server, for a struct too.
func TestSharedObjectStructZone(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	at := time.Unix(1_700_000_000, 0).In(loc)
	col := NewSharedVariant()
	// JSON with no typed paths, and one path p of type DateTime
	require.NoError(t, col.AppendAny("\x30\x00\x80\x08\x20\x00\x00\x00\x01\x01p\x11\x00\xf1\x53\x65"))
	col.zone.set("America/New_York")
	require.Equal(t, map[string]any{"p": at}, col.RowAny(0))
	var got struct {
		P time.Time `json:"p"`
	}
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, at, got.P)
}
