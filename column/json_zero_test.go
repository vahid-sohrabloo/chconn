package column

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A field at a typed path is a value also when it is 0, false or empty. Only a
// nil pointer or interface is none, which is NULL, or refused.
func TestJSONZeroFieldAtTypedPath(t *testing.T) {
	type object = map[string]any
	type nested struct {
		I int            `json:"i"`
		B bool           `json:"b"`
		S string         `json:"s"`
		L []int64        `json:"l"`
		N sql.NullString `json:"n"`
		P *int64         `json:"p"`
		U struct {
			V uint8 `json:"v"`
		} `json:"u"`
	}
	type row struct {
		I int                `json:"i"`
		F float64            `json:"f"`
		M map[string]int64   `json:"m"`
		D []int64            `json:"d"`
		J nested             `json:"j"`
		Q *nested            `json:"q"`
		R []struct{ A int8 } `json:"r"`
	}
	const chType = "JSON(i Int64, f Float64, m Map(String, Int64), d Dynamic, j.i Int64, j.b Bool, j.s String, j.l Array(Int64), " +
		"j.n Nullable(String), j.p Nullable(Int64), j.u.v UInt8, r Array(JSON(A Int8)))"
	src, dst := typedJSON(t, chType), typedJSON(t, chType)
	value := row{R: []struct{ A int8 }{{0}, {1}}}
	require.NoError(t, src.AppendAny(value))
	require.NoError(t, src.AppendAny(&value))
	require.NoError(t, src.AppendAny(object{
		"i": 0, "f": 0.0, "m": map[string]int64{}, "r": []object{{"A": int8(0)}, {"A": int8(1)}},
		"j": object{"i": 0, "b": false, "s": "", "l": []int64{}, "u": object{"v": uint8(0)}},
	}))
	roundTripDynamicJSON(t, src, dst)
	const want = `{"d":null,"f":0,"i":"0","j":{"b":false,"i":"0","l":[],"n":null,"p":null,"s":"","u":{"v":0}},"m":{},"r":[{"A":0},{"A":1}]}`
	for i := range 3 {
		require.JSONEq(t, want, string(dst.ToJSON(i, false, nil)))
	}

	type inner struct {
		I int `json:"i"`
	}
	col := typedJSON(t, "JSON(q.i Int64)")
	require.NoError(t, col.AppendAny(struct {
		Q *inner `json:"q"`
	}{&inner{}}))
	require.JSONEq(t, `{"q":{"i":"0"}}`, string(col.ToJSON(0, false, nil)))
	require.ErrorContains(t, col.AppendAny(row{}), `append nil to typed path "q.i"`)

	col = typedJSON(t, "JSON(p Int64)")
	require.ErrorContains(t, col.AppendAny(nested{}), `append nil to typed path "p"`)
	require.Zero(t, col.NumRow())

	col = typedJSON(t, "JSON(j JSON(i Int64))")
	require.NoError(t, col.AppendAny(struct {
		J struct {
			I int `json:"i"`
		} `json:"j"`
	}{}))
	require.JSONEq(t, `{"j":{"i":"0"}}`, string(col.ToJSON(0, false, nil)))
}

// A zero value that the column of its path does not have is a NULL, as before,
// or refused.
func TestJSONZeroFieldNotInColumn(t *testing.T) {
	type status int
	for _, tc := range []struct {
		chType string
		value  any
	}{
		{"DateTime", struct{ A time.Time }{}},
		{"DateTime64(3)", struct{ A time.Time }{}},
		{"Enum8('a' = 1, 'b' = 10)", struct{ A int8 }{}},
		{"Enum16('a' = 1)", struct{ A int16 }{}},
		{"Int64", struct{ A string }{}},
		{"UInt8", struct{ A bool }{}},
		{"UInt8", struct{ A status }{}},
	} {
		col := typedJSON(t, "JSON(A Nullable("+tc.chType+"))")
		require.NoError(t, col.AppendAny(tc.value), tc.chType)
		require.JSONEq(t, `{"A":null}`, string(col.ToJSON(0, false, nil)), tc.chType)
	}
	for _, chType := range []string{"Dynamic", "Variant(Int64, String)"} {
		for _, value := range []any{struct{ A time.Time }{}, struct{ A types.UUID }{}} {
			col := typedJSON(t, "JSON(A "+chType+")")
			require.NoError(t, col.AppendAny(value), chType)
			require.JSONEq(t, `{"A":null}`, string(col.ToJSON(0, false, nil)), chType)
		}
		col := typedJSON(t, "JSON(A "+chType+")")
		require.NoError(t, col.AppendAny(struct{ A int }{}), chType)
		require.NoError(t, col.AppendAny(struct{ A status }{}), chType)
		require.JSONEq(t, `{"A":"0"}`, string(col.ToJSON(0, false, nil)), chType)
		require.JSONEq(t, `{"A":"0"}`, string(col.ToJSON(1, false, nil)), chType)
	}

	col := typedJSON(t, "JSON(A Variant(FixedString(1), Int64))")
	require.NoError(t, col.AppendAny(struct{ A string }{}))
	require.JSONEq(t, `{"A":"\u0000"}`, string(col.ToJSON(0, false, nil)))
	col = typedJSON(t, "JSON(A Enum8('a' = 1))")
	require.Error(t, col.AppendAny(struct{ A int8 }{}))
	require.Zero(t, col.NumRow())
	col = typedJSON(t, "JSON(A Nullable(Enum8('a' = 0)))")
	require.NoError(t, col.AppendAny(struct{ A int8 }{}))
	require.JSONEq(t, `{"A":"a"}`, string(col.ToJSON(0, false, nil)))
}
