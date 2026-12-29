package column

import (
	sqldriver "database/sql/driver"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type appendNested struct {
	A int64                    `json:"a"`
	S string                   `json:"s"`
	P *appendNested            `json:"p"`
	L []appendNested           `json:"l,omitempty"`
	M map[string]any           `json:"m"`
	N map[string]*appendNested `json:"n"`
}

// Whatever holds an object in a plain JSON, its paths get their values, and rows
// appended as a struct and as a map are the same.
func TestJSONNestedAppend(t *testing.T) {
	type object = map[string]any
	inner := appendNested{A: 2, S: "s"}
	want := `{"a":"1","s":"t","m":{"k":"5","o":{"a":"2","s":"s"},"q":{"a":"2","s":"s"}},"n":{"x":{"a":"2","s":"s"}},"p":{"a":"2","s":"s"}}`
	src := typedJSON(t, "JSON")
	for _, value := range []any{
		appendNested{
			A: 1, S: "t", P: &inner, M: object{"k": int64(5), "o": inner, "q": &inner, "none": (*appendNested)(nil)},
			N: map[string]*appendNested{"x": &inner, "nil": nil},
		},
		object{
			"a": int64(1), "s": "t", "p": &inner, "m": map[string]any{"k": int64(5), "o": inner, "q": object{"a": int64(2), "s": "s"}},
			"n": map[string]appendNested{"x": inner},
		},
	} {
		require.NoError(t, src.AppendAny(value))
		require.NoError(t, src.AppendAny(object{"z": value}))
	}
	dst := typedJSON(t, "JSON")
	roundTripDynamicJSON(t, src, dst)
	for i := range 4 {
		expected := want
		if i%2 == 1 {
			expected = `{"z":` + want + `}`
		}
		require.JSONEq(t, expected, string(dst.ToJSON(i, false, nil)), i)
	}
	var got struct {
		A int64          `json:"a"`
		P *appendNested  `json:"p"`
		M map[string]any `json:"m"`
	}
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, int64(1), got.A)
	require.Equal(t, &inner, got.P)
	nested := object{"a": int64(2), "s": "s"}
	require.Equal(t, object{"k": int64(5), "o": nested, "q": nested}, got.M)

	loop := &appendNested{}
	loop.P = loop
	require.ErrorContains(t, src.AppendAny(loop), "nested more than")
	require.Equal(t, 4, src.NumRow())
}

func TestJSONNestedAppendLists(t *testing.T) {
	type object = map[string]any
	type row struct {
		L []appendNested   `json:"l"`
		P []*appendNested  `json:"p"`
		M []map[string]any `json:"m"`
		D [][]appendNested `json:"d"`
	}
	list := []appendNested{{A: 1}, {A: 2, S: "s", L: []appendNested{{A: 3}}}}
	const objects = `[{"a":"1","s":""},{"a":"2","s":"s","l":[{"a":"3","s":""}]}]`
	value := row{L: list, P: []*appendNested{&list[0], &list[1]}, M: []map[string]any{{"a": int64(1)}, {}}, D: [][]appendNested{list, {}}}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(value), chType)
		require.NoError(t, src.AppendAny(object{"l": value.L, "p": value.L, "m": value.M, "d": value.D}), chType)
		roundTripDynamicJSON(t, src, dst)
		for i := range 2 {
			require.JSONEq(t, `{"l":`+objects+`,"p":`+objects+`,"m":[{"a":"1"},{}],"d":[`+objects+`,[]]}`,
				string(dst.ToJSON(i, false, nil)), chType)
		}
		var got row
		require.NoError(t, dst.Scan(0, &got), chType)
		require.Equal(t, value, got, chType)

		require.Error(t, src.AppendAny(row{P: []*appendNested{&list[0], nil}}), chType)
		require.NoError(t, src.AppendAny(row{L: list[:1]}), chType)
		require.Equal(t, 3, src.NumRow(), chType)
		require.JSONEq(t, `{"l":[{"a":"1","s":""}]}`, string(src.ToJSON(2, false, nil)), chType)
	}
}

// A struct that is a number or a tuple is not split into its fields.
func TestJSONNestedAppendNoObject(t *testing.T) {
	type object = map[string]any
	c := typedJSON(t, "JSON")
	for _, v := range []any{types.Decimal128{Lo: 5}, *big.NewInt(5), big.NewInt(5), types.Tuple2[int64, string]{Col1: 5}} {
		require.Error(t, c.AppendAny(object{"x": v}), "%T", v)
		require.Error(t, c.AppendAny(object{"x": object{"y": v}}), "%T", v)
	}
	require.Error(t, c.AppendAny(object{"x": []types.Decimal128{{Lo: 5}}}))
	require.Error(t, c.AppendAny(object{"x": []*big.Int{big.NewInt(5)}}))
	require.Error(t, c.AppendAny(object{"x": [][][][]appendNested{{{{{A: 1}}}}}})) // such a type cannot be read
	require.Zero(t, c.NumRow())
	require.NoError(t, c.AppendAny(object{"x": struct{}{}, "y": int64(1)}))
	require.JSONEq(t, `{"y":"1"}`, string(c.ToJSON(0, false, nil)))
}

type appendLoop struct {
	Children []*appendLoop `json:"children"`
}

type (
	ownJSON   struct{ N int64 }
	ownValue  struct{ N int64 }
	ownHidden struct{ X int64 }
	ownInner  struct{ ownHidden }
	ownEmpty  struct{}
	ownMap    map[string]int64
	ownList   []struct{ N int64 }
)

func (ownJSON) MarshalJSON() ([]byte, error)      { return []byte(`"seven"`), nil }
func (ownEmpty) MarshalText() ([]byte, error)     { return []byte("token"), nil }
func (ownMap) MarshalJSON() ([]byte, error)       { return []byte(`"map"`), nil }
func (ownList) MarshalJSON() ([]byte, error)      { return []byte(`"list"`), nil }
func (*ownValue) Value() (sqldriver.Value, error) { return "seven", nil }

// A list can lead back to the struct that it is in.
func TestJSONNestedAppendListLoop(t *testing.T) {
	c := typedJSON(t, "JSON")
	loop := &appendLoop{}
	loop.Children = []*appendLoop{loop, loop}
	require.ErrorContains(t, c.AppendAny(loop), "nested more than")
	require.Zero(t, c.NumRow())
	require.NoError(t, c.AppendAny(&appendLoop{Children: []*appendLoop{{Children: []*appendLoop{{}}}}}))
	require.JSONEq(t, `{"children":[{"children":[{}]}]}`, string(c.ToJSON(0, false, nil)))
}

// A type that says itself what its value is, or that hides its fields, is not split.
func TestJSONNestedAppendOwnValue(t *testing.T) {
	c := typedJSON(t, "JSON")
	for _, v := range []any{
		ownJSON{7}, &ownJSON{7}, []ownJSON{{7}}, ownValue{7}, &ownValue{7}, []*ownValue{{7}}, []ownValue{{7}},
		ownEmpty{}, []ownEmpty{{}}, ownMap{"n": 7}, &ownMap{"n": 7}, ownList{{7}},
		struct{ V ownJSON }{ownJSON{7}}, []struct{ V struct{ W ownValue } }{{}}, struct{ N types.Decimal128 }{types.Decimal128{Lo: 7}},
		ownInner{ownHidden{7}}, []ownInner{{ownHidden{7}}},
	} {
		require.Error(t, c.AppendAny(map[string]any{"x": v}), "%T", v)
	}
	require.Zero(t, c.NumRow())
}

// A map that is the value of a typed path stays one, whatever is typed below it.
func TestJSONNestedAppendNamedMapAtTypedPath(t *testing.T) {
	type counts map[string]int64
	c := typedJSON(t, "JSON(m Map(String, Int64), `m.x` Nullable(String))")
	require.NoError(t, c.AppendAny(map[string]any{"m": counts{"x": 1007}}))
	require.Equal(t, map[any]any{"x": int64(1007)}, c.typedColumns[0].RowAny(0))
}

// Lists of objects are refused when they are too deep to be written.
func TestJSONNestedAppendListDepth(t *testing.T) {
	type object = map[string]any
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
		for _, wrap := range []func(object) any{
			func(o object) any { return []object{o} },
			func(o object) any { return [][][]object{{{o}}} },
		} {
			row, depth := object{"x": int64(1), "l": [][][]int64{{{1}}}}, 0
			src, dst := typedJSON(t, chType), typedJSON(t, chType)
			for ; depth < 100; depth++ {
				next := object{"x": wrap(row)}
				if src.AppendAny(next) != nil {
					break
				}
				row = next
			}
			require.Less(t, 5, depth)
			require.Less(t, depth, 100)
			require.Equal(t, depth, src.NumRow())
			roundTripDynamicJSON(t, src, dst)
			require.JSONEq(t, string(src.ToJSON(depth-1, false, nil)), string(dst.ToJSON(depth-1, false, nil)))
		}
	}
}

// The keys of a map can have a type named after string.
func TestJSONNestedAppendNamedKeys(t *testing.T) {
	type key string
	type row struct {
		M map[key]string `json:"m"`
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	require.NoError(t, src.AppendAny(row{M: map[key]string{"a": "b"}}))
	roundTripDynamicJSON(t, src, dst)
	var got row
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, map[key]string{"a": "b"}, got.M)
}
