package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A named string, int or uint is stored by its kind, and read back.
func TestJSONNamedTypes(t *testing.T) {
	type name string
	type count int
	type size uint
	type row struct {
		N name            `json:"n"`
		C count           `json:"c"`
		S size            `json:"s"`
		P *name           `json:"p"`
		M map[string]name `json:"m"`
	}
	p := name("y")
	want := row{N: "x", C: -1001, S: 1002, P: &p}
	for _, chType := range []string{
		"JSON", "JSON(max_dynamic_paths=0)", "JSON(n String, c Int64, s Nullable(UInt64), p Nullable(String))",
		"JSON(n Dynamic, c Variant(Int64, String), p Variant(Int64, String))",
	} {
		t.Run(chType, func(t *testing.T) {
			src, dst := typedJSON(t, chType), typedJSON(t, chType)
			require.NoError(t, src.AppendAny(want))
			require.NoError(t, src.AppendAny(map[string]any{"n": name("x"), "c": count(-1001), "s": size(1002), "p": want.P}))
			roundTripDynamicJSON(t, src, dst)
			for i := range 2 {
				require.JSONEq(t, `{"n":"x","c":"-1001","s":"1002","p":"y"}`, string(dst.ToJSON(i, false, nil)))
				var got row
				require.NoError(t, dst.Scan(i, &got))
				require.Equal(t, want, got)
			}
		})
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	in := row{M: map[string]name{"a": "b"}}
	require.NoError(t, src.AppendAny(in))
	roundTripDynamicJSON(t, src, dst)
	require.JSONEq(t, `{"m":{"a":"b"}}`, string(dst.ToJSON(0, false, nil)))
	var got row
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, in, got)
}

type ownStatus int

func (ownStatus) MarshalText() ([]byte, error) { return []byte("active"), nil }

// A named type that says itself what its value is, is not stored as its kind.
func TestJSONNamedTypeWithOwnValue(t *testing.T) {
	for _, chType := range []string{"JSON", "JSON(x Int64)", "JSON(x Dynamic)"} {
		c := typedJSON(t, chType)
		require.Error(t, c.AppendAny(map[string]any{"x": ownStatus(1)}), chType)
		require.Error(t, c.AppendAny(struct {
			X ownStatus `json:"x"`
		}{1}), chType)
		require.Zero(t, c.NumRow())
	}
}
