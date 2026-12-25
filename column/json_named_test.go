package column

import (
	"errors"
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
	require.JSONEq(t, `{"n":"","c":"0","s":"0","m":{"a":"b"}}`, string(dst.ToJSON(0, false, nil)))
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

type (
	checkedCode string
	checkedInt  int64
	ownLabel    string
)

func (*checkedCode) Scan(any) error           { return errors.New("bad code") }
func (*checkedInt) Scan(any) error            { return errors.New("bad number") }
func (ownLabel) MarshalText() ([]byte, error) { return []byte("label"), nil }

// Scan does not go around the Scan method of a named type.
func TestJSONNamedTypeWithScan(t *testing.T) {
	for _, chType := range []string{"JSON", "JSON(x String)"} {
		c := typedJSON(t, chType)
		require.NoError(t, c.AppendAny(map[string]any{"x": "bad"}))
		var p struct {
			X *checkedCode `json:"x"`
		}
		require.Error(t, c.Scan(0, &p), chType)
		var v struct {
			X checkedCode `json:"x"`
		}
		require.Error(t, c.Scan(0, &v), chType)
		var m map[string]checkedCode
		require.Error(t, c.Scan(0, &m), chType)
	}
	c := typedJSON(t, "JSON")
	require.NoError(t, c.AppendAny(map[string]any{"x": int64(1)}))
	var m map[string]checkedInt
	require.Error(t, c.Scan(0, &m))
}

// The zero of a type that is not stored is no value, and the row is taken.
func TestJSONNamedZeroWithOwnValue(t *testing.T) {
	c := typedJSON(t, "JSON(x Dynamic)")
	require.NoError(t, c.AppendAny(struct {
		X ownLabel `json:"x"`
	}{}))
	require.JSONEq(t, `{"x":null}`, string(c.ToJSON(0, false, nil)))
}

// A zero of a named type is stored at a Nullable path, as that of a plain type is.
func TestJSONNamedZeroAtNullablePath(t *testing.T) {
	type name string
	type count int
	type size uint
	type row struct {
		N name  `json:"n"`
		C count `json:"c"`
		S size  `json:"s"`
	}
	const chType = "JSON(n Nullable(String), c Nullable(Int64), s Nullable(UInt64))"
	src, dst := typedJSON(t, chType), typedJSON(t, chType)
	require.NoError(t, src.AppendAny(row{}))
	roundTripDynamicJSON(t, src, dst)
	require.JSONEq(t, `{"n":"","c":"0","s":"0"}`, string(dst.ToJSON(0, false, nil)))
	got := row{"x", 1, 1}
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, row{}, got)
}
