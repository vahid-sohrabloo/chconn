package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type EmbeddedDeep struct {
	X int64 `json:"x"`
	Y int64 `json:"y"`
}

type EmbeddedMid struct {
	EmbeddedDeep
	Y  int64             `json:"y"`
	In struct{ B int64 } `json:"in"`
	O  struct{ C int64 } `json:"o"`
}

// Of fields with one name, that of the outer struct counts, as in encoding/json.
func TestJSONEmbeddedFieldName(t *testing.T) {
	type first struct {
		X  int64             `json:"x"`
		In struct{ A int64 } `json:"in"`
		O  int64             `json:"o"`
		EmbeddedMid
	}
	type last struct {
		EmbeddedMid
		X  int64             `json:"x"`
		In struct{ A int64 } `json:"in"`
		O  int64             `json:"o"`
	}
	mid := EmbeddedMid{EmbeddedDeep: EmbeddedDeep{X: 1001, Y: 1002}, Y: 1003}
	mid.In.B, mid.O.C = 1004, 1005
	f, l := first{X: 2001, O: 2003, EmbeddedMid: mid}, last{X: 2001, O: 2003, EmbeddedMid: mid}
	f.In.A, l.In.A = 2002, 2002
	const want = `{"x":"2001","y":"1003","in":{"A":"2002"},"o":"2003"}`
	c := typedJSON(t, "JSON")
	require.NoError(t, c.AppendAny(f))
	require.NoError(t, c.AppendAny(l))
	require.JSONEq(t, want, string(c.ToJSON(0, false, nil)))
	require.JSONEq(t, want, string(c.ToJSON(1, false, nil)))
	var got last
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, int64(2001), got.X)
	require.Equal(t, int64(1003), got.Y)
	require.Zero(t, got.EmbeddedDeep)
}

// A dotted name next to an object of its first part is a path of its own.
func TestJSONDottedNameNextToObject(t *testing.T) {
	c := typedJSON(t, "JSON")
	require.NoError(t, c.AppendAny(struct {
		B int64             `json:"a.b"`
		A struct{ C int64 } `json:"a"`
	}{1001, struct{ C int64 }{1002}}))
	require.JSONEq(t, `{"a":{"b":"1001","C":"1002"}}`, string(c.ToJSON(0, false, nil)))
}

type EmbeddedObject struct {
	A struct{ X int64 } `json:"a"`
}

type EmbeddedOther struct {
	A struct{ Y int64 } `json:"a"`
}

// Only the fields of the struct that does not count are left out.
func TestJSONEmbeddedObjectNextToOthers(t *testing.T) {
	c := typedJSON(t, "JSON")
	dotted := struct {
		B int64 `json:"a.b"`
		EmbeddedObject
		A struct{ Y int64 } `json:"a"`
	}{B: 1001}
	dotted.EmbeddedObject.A.X, dotted.A.Y = 1002, 1003
	require.NoError(t, c.AppendAny(dotted))
	require.JSONEq(t, `{"a":{"b":"1001","Y":"1003"}}`, string(c.ToJSON(0, false, nil)))
	covered := struct {
		EmbeddedObject
		EmbeddedOther                   //nolint:govet // the same name as in EmbeddedObject is the case
		A             struct{ Z int64 } `json:"a"`
	}{}
	covered.EmbeddedObject.A.X, covered.EmbeddedOther.A.Y, covered.A.Z = 1001, 1002, 1003
	require.NoError(t, c.AppendAny(covered))
	require.JSONEq(t, `{"a":{"Z":"1003"}}`, string(c.ToJSON(1, false, nil)))
	same := struct {
		EmbeddedObject
		EmbeddedOther //nolint:govet // the same name as in EmbeddedObject is the case
	}{}
	same.EmbeddedObject.A.X, same.EmbeddedOther.A.Y = 1001, 1002
	require.NoError(t, c.AppendAny(same))
	require.JSONEq(t, `{"a":{"X":"1001","Y":"1002"}}`, string(c.ToJSON(2, false, nil)))
}

type embeddedLow struct {
	X  int64             `json:"x"`
	In struct{ B int64 } `json:"in"`
	no int64
}

// The exported fields of an embedded struct count when its type is not exported too, as
// in encoding/json.
func TestJSONEmbeddedUnexported(t *testing.T) {
	type low struct {
		embeddedLow
		Z *int64 `json:"z"`
	}
	type row struct {
		low
		Y int64 `json:"y"`
	}
	z := int64(4)
	want := row{Y: 1, low: low{Z: &z, embeddedLow: embeddedLow{X: 2}}}
	want.In.B = 3
	for _, chType := range []string{"JSON", "JSON(x Int64, in.B Int64)", "JSON(max_dynamic_paths=0)"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(want))
		require.NoError(t, src.AppendAny(map[string]any{"l": []row{want}, "x": int64(0), "in.B": int64(0)}))
		roundTripDynamicJSON(t, src, dst)
		require.JSONEq(t, `{"x":"2","y":"1","z":"4","in":{"B":"3"}}`, string(dst.ToJSON(0, false, nil)), chType)
		got := row{low: low{embeddedLow: embeddedLow{no: 9}}}
		require.NoError(t, dst.Scan(0, &got))
		require.EqualValues(t, 9, got.no) // left alone
		got.no = 0
		require.Equal(t, want, got, chType)
		var list struct {
			L []row `json:"l"`
		}
		require.NoError(t, dst.Scan(1, &list))
		require.Equal(t, []row{want}, list.L, chType)
	}
}

// It is one below a path and in a list too.
func TestJSONEmbeddedUnexportedInMap(t *testing.T) {
	type visible struct{ X int64 }
	type outer struct{ visible }
	c := typedJSON(t, "JSON")
	require.NoError(t, c.AppendAny(map[string]any{"o": outer{visible{7}}, "l": []outer{{visible{8}}}}))
	require.JSONEq(t, `{"o":{"X":"7"},"l":[{"X":"8"}]}`, string(c.ToJSON(0, false, nil)))
}

// Of two embedded structs with a field of one name, the exported one has it, as when the
// fields of the other were left out.
func TestJSONEmbeddedUnexportedSameName(t *testing.T) {
	type Public struct {
		X  int64
		In struct{ A int64 }
	}
	type hidden struct {
		X, Y int64
		In   struct{ A, B int64 }
	}
	type first struct {
		hidden
		Public
	}
	type last struct {
		Public
		hidden
	}
	p, h := Public{X: 1}, hidden{X: 2, Y: 3}
	p.In.A, h.In.A, h.In.B = 4, 5, 6
	c := typedJSON(t, "JSON")
	require.NoError(t, c.AppendAny(first{h, p}))
	require.NoError(t, c.AppendAny(last{p, h}))
	for i := range 2 {
		require.JSONEq(t, `{"X":"1","Y":"3","In":{"A":"4"}}`, string(c.ToJSON(i, false, nil)))
		var got last
		require.NoError(t, c.Scan(i, &got))
		require.Equal(t, last{p, hidden{Y: 3}}, got)
	}
}
