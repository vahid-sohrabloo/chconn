package column

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireJSON(t *testing.T, want string, col ColumnCore, row int) {
	t.Helper()
	got := col.ToJSON(row, false, nil)
	assert.Equal(t, want, string(got))
	assert.True(t, json.Valid(got), "%s", got)
}

// namedColumn returns a column that has the names in chType.
func namedColumn(t *testing.T, chType string) ColumnCore {
	t.Helper()
	col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	return col
}

func TestTupleToJSONEscapesNames(t *testing.T) {
	col := namedColumn(t, "Tuple(`a\"b` String, `c\\\\d` UInt8, é UInt8)")
	require.NoError(t, col.AppendAny([]any{"x", uint8(1), uint8(2)}))
	requireJSON(t, `{"a\"b":"x","c\\d":1,"é":2}`, col, 0)
	assert.Equal(t, `{a\"b:x,c\\d:1,é:2}`, string(col.ToJSON(0, true, nil)))
}

// The names in JSON are those of the last header.
func TestTupleToJSONNamesOfLastHeader(t *testing.T) {
	col := NewTuple(NewString())
	require.NoError(t, col.AppendAny([]any{"v"}))
	for _, tc := range [][2]string{
		{"Tuple(a String)", `{"a":"v"}`}, {"Tuple(String)", `["v"]`}, {"Tuple(`b\"` String)", `{"b\"":"v"}`},
	} {
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(tc[0])}))
		requireJSON(t, tc[1], col, 0)
	}
}

func TestMapToJSONKeys(t *testing.T) {
	type tuple struct {
		Col1 string
		Col2 int64
	}
	unnamed := NewMap(NewTuple2[tuple](NewString(), New[int64]()), NewString())
	unnamed.Append(map[tuple]string{{`a"b\`, 1}: "v"})
	requireJSON(t, `{"[a\"b\\,1]":"v"}`, unnamed, 0)

	named := namedColumn(t, "Map(Tuple(`a\"b` String), String)")
	base := named.(interface{ base() *MapBase }).base()
	require.NoError(t, base.keyColumn.AppendAny([]any{"x"}))
	require.NoError(t, base.valueColumn.AppendAny("v"))
	base.AppendLen(1)
	requireJSON(t, `{"{a\"b:x}":"v"}`, named, 0)

	inner := NewMap(NewString(), NewString())
	inner.Append(map[string]string{`in"ner`: `x\`})
	inner.Append(nil)
	values := New[uint8]()
	values.AppendMulti(1, 2)
	outer := NewMapBase(inner, values)
	outer.AppendLen(2)
	requireJSON(t, `{"{\"in\\\"ner\":\"x\\\\\"}":1,"{}":2}`, outer, 0)

	inner = NewMap(NewString(), NewString())
	inner.Append(map[string]string{"a": "b"})
	names := NewString()
	names.Append("n")
	values = New[uint8]()
	values.Append(1)
	outer = NewMapBase(NewTuple(inner, names), values)
	outer.AppendLen(1)
	requireJSON(t, `{"[{\"a\":\"b\"},\"n\"]":1}`, outer, 0)
}

func TestAppendedDynamicReads(t *testing.T) {
	d := NewDynamic()
	for _, v := range []any{"x", nil, int32(3), "y"} {
		require.NoError(t, d.AppendAny(v))
	}
	for row, want := range []string{`"x"`, `null`, `3`, `"y"`} {
		requireJSON(t, want, d, row)
	}
	assert.Equal(t, []any{"x", nil, int32(3), "y"}, []any{d.RowAny(0), d.RowAny(1), d.RowAny(2), d.RowAny(3)})
	var s string
	require.NoError(t, d.Scan(3, &s))
	assert.Equal(t, "y", s)
	require.NoError(t, d.Scan(1, &s))
	assert.Equal(t, "y", s, "a NULL leaves the value, as in a Variant")
	var a any
	require.NoError(t, d.Scan(2, &a))
	assert.Equal(t, int32(3), a)

	j := NewJSON()
	require.NoError(t, j.AppendAny(map[string]any{}))
	require.NoError(t, j.AppendAny(map[string]any{"a": "x", "o": map[string]any{"t": []string{"q"}}}))
	requireJSON(t, `{}`, j, 0)
	assert.JSONEq(t, `{"a":"x","o":{"t":["q"]}}`, string(j.ToJSON(1, false, nil)))
}
