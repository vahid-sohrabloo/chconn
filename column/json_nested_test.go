package column

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// The server writes version 4 only into the parts of a MergeTree table. Its
// shared data is not a plain Map there.
func TestJSONPartVersionRefused(t *testing.T) {
	header := binary.LittleEndian.AppendUint64(nil, 4)
	header = append(header, 0, 1, 1, 0) // no paths, shared data of version 1 in one bucket, no statistics
	col := NewJSON()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("JSON")}))
	err := col.ReadHeader(readerwriter.NewReader(bytes.NewReader(append(header, make([]byte, 16)...))), &shared.ServerInfo{})
	require.EqualError(t, err, "json: unsupported serialization version 4")
}
