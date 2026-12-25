package column

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// An object of a map does not clear the field that a longer key of the map has set.
func TestJSONScanMapKeyBelowObject(t *testing.T) {
	type dest struct {
		J struct {
			K struct {
				A int64 `json:"a"`
				B int64 `json:"b"`
			} `json:"k"`
		} `json:"j"`
	}
	for _, dottedFirst := range []bool{true, false} {
		object := NewMap[string, int64](NewString(), New[int64]())
		keys, values := NewString(), NewVariant(New[int64](), object)
		m := NewMapBase(keys, values)
		m.AppendLen(2)
		add := func(dotted bool) {
			if dotted {
				keys.Append("k.a")
				require.NoError(t, values.AppendAny(int64(1007)))
				return
			}
			keys.Append("k")
			require.NoError(t, values.AppendAny(map[string]int64{"b": 1002}))
		}
		add(dottedFirst)
		add(!dottedFirst)
		var d dest
		require.NoError(t, scanObject(m, 0, reflect.ValueOf(&d.J).Elem()))
		require.Equal(t, int64(1007), d.J.K.A, "dotted first: %v", dottedFirst)
		require.Equal(t, int64(1002), d.J.K.B, "dotted first: %v", dottedFirst)
	}
}

// The paths below an object are added to the objects in it.
func TestJSONScanMergesNestedObjects(t *testing.T) {
	c := NewJSON()
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("JSON(j JSON, `j.k.x` Int64)")}))
	value := &JSONValue{valuesByPath: map[string]any{
		"j": map[string]any{"k": map[string]any{"y": int64(1001)}}, "j.k.x": int64(1002),
	}}
	require.NoError(t, c.AppendAny(value))
	want := map[string]any{"k": map[string]any{"x": int64(1002), "y": int64(1001)}}
	var a struct {
		J any `json:"j"`
	}
	require.NoError(t, c.Scan(0, &a))
	require.Equal(t, want, a.J)
	var m struct {
		J map[string]any `json:"j"`
	}
	require.NoError(t, c.Scan(0, &m))
	require.Equal(t, want, m.J)
	type object map[string]any
	var n struct {
		J object `json:"j"`
	}
	require.NoError(t, c.Scan(0, &n))
	require.Equal(t, object(want), n.J)
}

// A map that cannot have the keys of the paths is an error, and does not stay empty.
func TestJSONScanMapOfOtherKeys(t *testing.T) {
	c := NewJSON()
	require.NoError(t, c.AppendAny(map[string]any{"m": map[string]any{"a": int64(1)}}))
	require.NoError(t, c.AppendAny(map[string]any{"x": int64(1)}))
	var d struct {
		M map[int]any `json:"m"`
	}
	require.Error(t, c.Scan(0, &d))
	require.NoError(t, c.Scan(1, &d))
	require.Nil(t, d.M)
}
