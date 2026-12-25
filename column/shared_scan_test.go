package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A value that a Dynamic has in its shared data scans into the Go type that a
// column of its type scans into.
func TestSharedVariantScanTypes(t *testing.T) {
	shared := NewSharedVariant()
	d := NewDynamic(shared)
	for _, data := range []string{"\x0a\x07\x00\x00\x00\x00\x00\x00\x00", "\x15\x01x", "\x1e\x15\x02\x01a\x01b"} {
		require.NoError(t, shared.AppendAny(data))
	}
	var n int64
	require.NoError(t, d.Scan(0, &n))
	require.Equal(t, int64(7), n)
	var p *int
	require.NoError(t, d.Scan(0, &p))
	require.Equal(t, 7, *p)
	var s string
	require.NoError(t, d.Scan(1, &s))
	require.Equal(t, "x", s)
	require.Error(t, d.Scan(1, &n))
	var list []string
	require.NoError(t, d.Scan(2, &list))
	require.Equal(t, []string{"a", "b"}, list)
}
