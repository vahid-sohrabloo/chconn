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
