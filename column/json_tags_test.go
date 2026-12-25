package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A tag of options only, such as json:",omitempty", leaves the field its Go name.
func TestJSONTagWithoutName(t *testing.T) {
	type row struct {
		Count int64  `json:",omitempty"`
		Name  string `db:",x"`
		Both  string `json:"b" db:",x"`
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	value := row{Count: 300, Name: "n", Both: "v"}
	require.NoError(t, src.AppendAny(value))
	require.NoError(t, src.AppendAny(value))
	roundTripDynamicJSON(t, src, dst)
	require.JSONEq(t, `{"Count":"300","Name":"n","b":"v"}`, string(dst.ToJSON(0, false, nil)))
	var got row
	require.NoError(t, dst.Scan(1, &got))
	require.Equal(t, value, got)
}

// A field with json:"-" or db:"-" is neither written nor read.
func TestJSONTagSkipsField(t *testing.T) {
	type Embedded struct{ E string }
	type inner struct {
		Hidden string `json:"-"`
		Shown  string
	}
	type row struct {
		Embedded `json:"-"`
		Secret   string   `json:"-"`
		Hash     string   `json:"-" db:"hash"`
		Token    string   `json:"token" db:"-"`
		Object   Embedded `db:"-"`
		Pointer  *int64   `db:"-"`
		Inner    inner
		Dash     string `json:"-,"` //nolint:staticcheck // the name is "-", as in encoding/json
	}
	value := row{Embedded{"e"}, "s", "h", "t", Embedded{"o"}, new(int64), inner{"i", "shown"}, "d"}
	object := map[string]any{
		"E": "x", "Secret": "x", "hash": "x", "token": "x", "Object": map[string]any{"E": "x"}, "Pointer": int64(1),
		"Inner": map[string]any{"Hidden": "x", "Shown": "shown"}, "-": "d",
	}
	for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)", "JSON(Secret Nullable(String))"} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(value), chType)
		require.NoError(t, src.AppendAny(object), chType)
		roundTripDynamicJSON(t, src, dst)
		want := `{"Inner":{"Shown":"shown"},"-":"d"}`
		if chType == "JSON(Secret Nullable(String))" {
			want = `{"Secret":null,"Inner":{"Shown":"shown"},"-":"d"}`
		}
		require.JSONEq(t, want, string(dst.ToJSON(0, false, nil)), chType)
		for i := range 2 { // also not from a row that has these paths
			var got row
			require.NoError(t, dst.Scan(i, &got), chType)
			require.Equal(t, row{Inner: inner{Shown: "shown"}, Dash: "d"}, got, chType)
		}
	}
}
