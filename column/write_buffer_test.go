package column

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

func TestSetWriteBufferSizeKeepsRows(t *testing.T) {
	for _, test := range []struct {
		chType string
		value  any
	}{
		{"Int64", int64(300)},
		{"Nullable(Int64)", int64(300)},
		{"String", "a longer text"},
		{"Nullable(String)", "a longer text"},
		{"FixedString(3)", "abc"},
		{"Nullable(FixedString(3))", "abc"},
		{"LowCardinality(String)", "a longer text"},
		{"LowCardinality(Nullable(String))", "a longer text"},
		{"Array(Int64)", []int64{300, 400}},
		{"Map(String, Int64)", map[string]int64{"a": 300}},
		{"Tuple(Int64, String)", []any{int64(300), "abc"}},
		{"Variant(Int64, String)", int64(300)},
		{"Dynamic", int64(300)},
		{"JSON", map[string]any{"a": int64(300)}},
	} {
		t.Run(test.chType, func(t *testing.T) {
			written := func(size bool) []byte {
				col, err := ColumnByType([]byte(test.chType), 0, false, false, "")
				require.NoError(t, err)
				if size {
					col.SetWriteBufferSize(1) // of no rows
				}
				require.NoError(t, col.AppendAny(test.value))
				if size {
					col.SetWriteBufferSize(1000)
				}
				require.NoError(t, col.AppendAny(test.value))
				var buf bytes.Buffer
				w := readerwriter.NewWriter()
				col.HeaderWriter(w)
				_, err = col.WriteTo(&buf)
				require.NoError(t, err)
				require.Equal(t, 2, col.NumRow())
				return append(w.Output().Bytes(), buf.Bytes()...)
			}
			require.Equal(t, written(false), written(true))
		})
	}
}
