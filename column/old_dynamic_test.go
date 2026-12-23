package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// A server such as 24.8 knows only the first version of Dynamic and JSON,
// whatever the version of the block that was read. A file has the second one of
// a Dynamic.
func TestDynamicAndJSONVersionForServer(t *testing.T) {
	first := func(server *shared.ServerInfo, col ColumnCore) []byte {
		w := readerwriter.NewWriter()
		w.Server = server
		col.HeaderWriter(w)
		return w.Output().Bytes()[:10]
	}
	old := &shared.ServerInfo{Revision: helper.DbmsMinRevisionWithV2DynamicAndJSONSerialization - 1}
	current := &shared.ServerInfo{Revision: helper.DbmsMinRevisionWithV2DynamicAndJSONSerialization}

	d := NewDynamic()
	d.AppendMulti("x", int64(1))
	assert.Equal(t, []byte{1, 0, 0, 0, 0, 0, 0, 0, 2, 2}, first(old, d), "max_types, types")
	assert.Equal(t, []byte{2, 0, 0, 0, 0, 0, 0, 0, 2, 5}, first(current, d))
	assert.Equal(t, []byte{2, 0, 0, 0, 0, 0, 0, 0, 2, 5}, first(nil, d))

	j := NewJSON()
	require.NoError(t, j.AppendAny(map[string]any{"a": int64(1), "b": "x"}))
	assert.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 2}, first(nil, j))
	for _, version := range []uint64{jsonObjectV1SerializationVersion, jsonObjectV2SerializationVersion, jsonObjectV3SerializationVersion} {
		j.serializationVersion = version
		assert.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 0, 2, 2}, first(old, j), "max_dynamic_paths, paths")
		assert.Equal(t, byte(version), first(current, j)[0])
	}
}
