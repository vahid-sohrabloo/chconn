package column

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type omitOdd int64 // is zero when odd

func (o omitOdd) IsZero() bool { return o%2 != 0 }

type omitSeven int

func (o omitSeven) IsZero() bool { return o == 7 }

type omitPointer struct{ N int64 }

func (o *omitPointer) IsZero() bool { return o.N == 5 }

type omitNested struct {
	A int64 `json:"a"`
	B int64 `json:"b,omitempty"`
}

type omitRow struct {
	Int     int64       `json:"int,omitempty"`
	Bool    bool        `json:"bool,omitempty"`
	Str     string      `json:"str,omitempty"`
	List    []int64     `json:"list,omitempty"`
	Pointer *int64      `json:"pointer,omitempty"`
	Any     any         `json:"any,omitempty"`
	Struct  omitNested  `json:"struct,omitempty"` //nolint:modernize // has no effect
	ZInt    int64       `json:"zint,omitzero"`
	ZList   []int64     `json:"zlist,omitzero"`
	ZStruct omitNested  `json:"zstruct,omitzero"`
	ZOdd    omitOdd     `json:"zodd,omitzero"`
	ZPtr    omitPointer `json:"zptr,omitzero"`
	ZTime   time.Time   `json:"ztime,omitzero"`
	Both    string      `json:"both,omitempty,omitzero"`
	Kept    int64       `json:"kept"`
}

// A field that is 0, false or empty has a path, unless encoding/json leaves it out.
func TestJSONOmitOptions(t *testing.T) {
	nested := omitNested{A: 0, B: 1}
	for name, value := range map[string]omitRow{
		"zero":  {},
		"empty": {List: []int64{}, ZList: []int64{}, Pointer: new(int64), Any: "", ZOdd: 3, ZPtr: omitPointer{5}},
		"set": {Int: 1, Bool: true, Str: "s", List: []int64{1}, Any: "x", Struct: nested, ZInt: 1, ZList: []int64{1},
			ZStruct: nested, ZOdd: 2, ZPtr: omitPointer{1}, Both: "b", Kept: 1},
	} {
		text, err := json.Marshal(&value)
		require.NoError(t, err)
		var want map[string]any
		require.NoError(t, json.Unmarshal(text, &want))
		for _, chType := range []string{"JSON", "JSON(max_dynamic_paths=0)"} {
			src, dst := typedJSON(t, chType), typedJSON(t, chType)
			require.NoError(t, src.AppendAny(&value), name)
			roundTripDynamicJSON(t, src, dst)
			var got map[string]any
			require.NoError(t, json.Unmarshal(dst.ToJSON(0, false, nil), &got))
			require.Equal(t, jsonKeysOf(want), jsonKeysOf(got), "%s %s", name, chType)
			var back omitRow
			require.NoError(t, dst.Scan(0, &back), name)
			require.Equal(t, value.ZStruct, back.ZStruct, name)
			require.Equal(t, value.Int, back.Int, name)
		}
	}
}

// jsonKeysOf returns the names in an object, with those of the objects in it.
func jsonKeysOf(object map[string]any) map[string]any {
	keys := make(map[string]any, len(object))
	for k, v := range object {
		keys[k] = nil
		if v, ok := v.(map[string]any); ok {
			keys[k] = jsonKeysOf(v)
		}
	}
	return keys
}

// The zeros of plain and named types are stored without a type at their path.
func TestJSONZeroFieldAtUntypedPath(t *testing.T) {
	type status string
	type row struct {
		I int      `json:"i"`
		U uint8    `json:"u"`
		F float64  `json:"f"`
		B bool     `json:"b"`
		S string   `json:"s"`
		N status   `json:"n"`
		P *int     `json:"p"`
		L []string `json:"l"`
		J struct {
			V int32 `json:"v"`
		} `json:"j"`
	}
	src, dst := typedJSON(t, "JSON"), typedJSON(t, "JSON")
	require.NoError(t, src.AppendAny(row{}))
	require.NoError(t, src.AppendAny(map[string]any{"in": []row{{}}}))
	roundTripDynamicJSON(t, src, dst)
	const want = `{"i":"0","u":0,"f":0,"b":false,"s":"","n":"","j":{"v":0}}`
	require.JSONEq(t, want, string(dst.ToJSON(0, false, nil)))
	require.JSONEq(t, `{"in":[`+want+`]}`, string(dst.ToJSON(1, false, nil)))
	var got row
	require.NoError(t, dst.Scan(0, &got))
	require.Equal(t, row{}, got)
}

// A field that is not set never makes the row fail.
func TestJSONZeroFieldOfOtherTypes(t *testing.T) {
	col := typedJSON(t, "JSON")
	for _, value := range []any{
		struct{ A time.Time }{}, struct{ A time.Duration }{}, struct{ A types.Date }{}, struct{ A types.Date32 }{},
		struct{ A types.DateTime }{}, struct{ A types.DateTime64 }{}, struct{ A types.Decimal32 }{}, struct{ A types.Decimal64 }{},
		struct{ A types.BFloat16 }{}, struct{ A types.ChTime }{}, struct{ A types.ChTime64 }{}, struct{ A types.IPv4 }{},
		struct{ A types.UUID }{}, struct{ A ownStatus }{}, struct{ A ownLabel }{}, struct{ A [2]byte }{}, struct{ A JSONValue }{},
		struct{ A complex128 }{}, struct{ A uintptr }{},
	} {
		require.NoError(t, col.AppendAny(value), "%T", value)
		t.Logf("%T %s", value, col.ToJSON(col.NumRow()-1, false, nil))
	}
}

// A field left out is NULL at a typed path, or its zero when there is no NULL.
func TestJSONOmitTypedPath(t *testing.T) {
	type row struct {
		A int64      `json:"a,omitempty"`
		N int64      `json:"n,omitempty"`
		O omitNested `json:"o,omitzero"`
		D omitOdd    `json:"d,omitzero"`
	}
	col := typedJSON(t, "JSON(a Int64, n Nullable(Int64), o.a Int64, o.b Nullable(Int64), d Int64)")
	require.NoError(t, col.AppendAny(row{D: 3}))
	require.JSONEq(t, `{"a":"0","n":null,"o":{"a":"0","b":null},"d":"0"}`, string(col.ToJSON(0, false, nil)))
}

type (
	omitNever  int64 // has a method that a nil pointer cannot call
	omitAlways struct {
		P *int64 `json:"p"`
		N int64  `json:"n"`
	}
)

// omitParent is always left out, with a struct whose IsZero cannot be called.
type omitParent struct {
	K omitAlways `json:"k"`
	P omitPanic  `json:"p,omitzero"`
}

// omitFails has no value for the database.
type omitFails string

func (omitFails) Value() (driver.Value, error) { return nil, errors.New("no value") }

type omitPanic struct{ P *int64 }

func (o omitPanic) IsZero() bool { return *o.P == 0 }
func (omitParent) IsZero() bool  { return true }

func (omitNever) IsZero() bool  { return false }
func (omitAlways) IsZero() bool { return true }

func TestJSONOmitZeroMethods(t *testing.T) {
	seven := int64(7)
	always, odd := omitAlways{P: &seven, N: 7}, omitOdd(3)
	for _, tc := range []struct {
		chType string
		value  any
		want   string
	}{
		{"JSON", struct {
			X interface{ IsZero() bool } `json:"x,omitzero"`
			Y any                        `json:"y,omitzero"` // is not nil, whatever is in it
		}{(*omitNever)(nil), omitSeven(7)}, `{"y":"7"}`},
		{"JSON", struct {
			O omitAlways `json:"o,omitzero"`
		}{always}, `{}`},
		{"JSON(o.p Int64, o.n Int64)", struct {
			O omitAlways `json:"o,omitzero"`
		}{always}, `{"o":{"p":"0","n":"0"}}`},
		{"JSON(o Variant(Int64, JSON))", struct {
			O omitAlways `json:"o,omitzero"`
		}{always}, `{"o":null}`},
		{"JSON", struct {
			A map[string]any `json:"a"`
			B int64          `json:"a.b"` // a zero does not take a path that has a value
		}{A: map[string]any{"b": int64(7)}}, `{"a":{"b":"7"}}`},
		{"JSON", struct {
			A map[string]any `json:"a"`
			B int64          `json:"a.b"`
		}{A: map[string]any{"b": nil}}, `{}`},
		{"JSON(o.k Variant(Int64, JSON))", struct {
			O omitParent `json:"o,omitzero"`
		}{omitParent{K: always}}, `{"o":{"k":null}}`},
		{"JSON(o.k JSON)", struct {
			O omitParent `json:"o,omitzero"`
		}{omitParent{K: always}}, `{"o":{"k":{"n":"0"}}}`},
		{"JSON(o JSON)", struct {
			O omitAlways `json:"o,omitzero"`
		}{always}, `{"o":{"n":"0"}}`},
		{"JSON(o.n Int64)", struct {
			O *omitAlways `json:"o,omitzero"`
		}{&always}, `{"o":{"n":"0"}}`},
		{"JSON(d Int64)", struct {
			D interface{ IsZero() bool } `json:"d,omitzero"`
		}{omitOdd(3)}, `{"d":"0"}`},
		{"JSON(d Int64)", struct {
			D interface{ IsZero() bool } `json:"d,omitzero"`
		}{&odd}, `{"d":"0"}`},
		{"JSON(o.k.n Int64)", struct {
			O *omitParent `json:"o,omitzero"`
		}{&omitParent{K: always}}, `{"o":{"k":{"n":"0"}}}`},
		{"JSON(p Int64, l Array(Int64), m Map(String, Int64))", struct {
			P *int64           `json:"p,omitempty"`
			L []int64          `json:"l,omitempty"`
			M map[string]int64 `json:"m,omitempty"`
			S omitFails        `json:"s,omitzero"`
		}{}, `{"p":"0","l":[],"m":{}}`},
	} {
		col := typedJSON(t, tc.chType)
		require.NoError(t, col.AppendAny(tc.value), tc.chType)
		require.JSONEq(t, tc.want, string(col.ToJSON(0, false, nil)), tc.chType)
	}
}

// Only what a tag leaves out is a zero: another path without a value is still an error.
func TestJSONOmitOtherPath(t *testing.T) {
	type inner struct {
		N int64 `json:"n"`
	}
	for chType, row := range map[string]any{
		"JSON(p Int64)": struct {
			A int64  `json:"a,omitempty"`
			P *int64 `json:"p"`
		}{},
		"JSON(o.n Int64)": struct {
			A int64  `json:"a,omitempty"`
			O *inner `json:"o"`
		}{},
	} {
		col := typedJSON(t, chType)
		require.ErrorContains(t, col.AppendAny(row), "append nil to typed path", chType)
		require.Zero(t, col.NumRow())
	}
	col := typedJSON(t, "JSON(o.n Int64)")
	require.NoError(t, col.AppendAny(struct {
		O *inner `json:"o,omitempty"`
	}{}))
	require.JSONEq(t, `{"o":{"n":"0"}}`, string(col.ToJSON(0, false, nil)))
}
