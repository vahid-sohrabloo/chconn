package column

import (
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each row has bytes of its own, of the right length.
func TestScanBytesReused(t *testing.T) {
	for _, chType := range []string{
		"String", "Nullable(String)", "LowCardinality(String)", "LowCardinality(Nullable(String))",
		"FixedString(3)", "Nullable(FixedString(3))", "LowCardinality(FixedString(3))", "LowCardinality(Nullable(FixedString(3)))",
		"Variant(String, UInt64)", "Dynamic",
	} {
		t.Run(chType, func(t *testing.T) {
			values := []any{"a longer value", "ab", "", "xyz"}
			if strings.Contains(chType, "Fixed") {
				values = []any{"abc", "def", "ghi", "xyz"}
			}
			prefix, data := columnData(t, kindsColumn(t, kindsCase{chType: chType}, values))
			col, err := readKindsColumn(chType, ColumnHeader{}, len(values), append(prefix, data...))
			require.NoError(t, err)

			var b []byte
			var p *[]byte
			var kept, keptP [][]byte
			for row := range values {
				require.NoError(t, col.Scan(row, &b))
				require.NoError(t, col.Scan(row, &p))
				require.NotNil(t, b)
				kept, keptP = append(kept, b), append(keptP, *p)
			}
			for row, want := range values {
				assert.Equal(t, want, string(kept[row]))
				assert.Equal(t, want, string(keptP[row]))
				clear(kept[row]) // the column must not see this
				require.NoError(t, col.Scan(row, &b))
				assert.Equal(t, want, string(b))
			}
			if sv, ok := col.(interface {
				ScanValue(row int, value reflect.Value) error
			}); ok {
				require.NoError(t, sv.ScanValue(0, reflect.ValueOf(&b)))
				clear(b)
				require.NoError(t, col.Scan(0, &b))
				assert.Equal(t, values[0], string(b))
			}
		})
	}
}

func TestScanJSONBytesReused(t *testing.T) {
	col := sharedJSONRow(t, "JSON", map[string]any{"a": "x"}, nil)
	var b []byte
	require.NoError(t, col.Scan(0, &b))
	kept := b
	clear(b)
	require.NoError(t, col.Scan(0, &b))
	assert.JSONEq(t, `{"a":"x"}`, string(b))
	assert.Equal(t, make([]byte, len(kept)), kept)
}

func TestScanValueEmptyBytes(t *testing.T) {
	col := NewString()
	col.Append("")
	b := []byte("old")
	require.NoError(t, col.ScanValue(0, reflect.ValueOf(&b)))
	require.NotNil(t, b)
	require.Empty(t, b)
}
