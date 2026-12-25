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
