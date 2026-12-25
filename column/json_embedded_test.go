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
