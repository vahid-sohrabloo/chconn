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
