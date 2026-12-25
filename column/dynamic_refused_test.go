package column

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// A list that is refused after the header was written changes nothing, whatever
// types its first items have. Other changes of the rows are still an error.
func TestDynamicRefusedListAfterHeader(t *testing.T) {
	for _, change := range []struct {
		name string
		do   func(d *Dynamic, list *ArrayBase) error // the error of the append
		ok   bool
	}{
		{"known type", func(_ *Dynamic, l *ArrayBase) error { return l.AppendAny([]any{int64(9), func() {}}) }, true},
		{"new type", func(_ *Dynamic, l *ArrayBase) error { return l.AppendAny([]any{"new", int64(9), func() {}}) }, true},
		{"null", func(_ *Dynamic, l *ArrayBase) error { return l.AppendAny([]any{nil, func() {}}) }, true},
		{"twice", func(_ *Dynamic, l *ArrayBase) error {
			_ = l.AppendAny([]any{2.5, int64(9), func() {}})
			return l.AppendAny([]any{int64(9), int64(9), func() {}})
		}, true},
		{"buffer", func(d *Dynamic, l *ArrayBase) error {
			d.SetWriteBufferSize(16) // drops the rows of the header
			_ = l.AppendAny([]any{int64(9), int64(9), func() {}})
			return nil
		}, false},
		{"appended", func(d *Dynamic, _ *ArrayBase) error { return d.AppendAny("new") }, false},
		{"removed", func(d *Dynamic, _ *ArrayBase) error { d.Remove(1); return nil }, false},
		{"replaced", func(d *Dynamic, _ *ArrayBase) error { d.Remove(1); return d.AppendAny(int64(1)) }, false},
	} {
		d := NewDynamic()
		require.NoError(t, d.AppendAny(int64(11)))
		require.NoError(t, d.AppendAny(1.5))
		list := NewArrayBase(d)
		header := readerwriter.NewWriter()
		d.HeaderWriter(header)
		var want bytes.Buffer
		_, err := d.WriteTo(&want)
		require.NoError(t, err, change.name)

		require.Equal(t, change.ok, change.do(d, list) != nil, change.name)
		var got bytes.Buffer
		_, err = d.WriteTo(&got)
		if !change.ok {
			require.ErrorContains(t, err, "after the header was written", change.name)
			continue
		}
		require.NoError(t, err, change.name)
		require.Equal(t, want.Bytes(), got.Bytes(), change.name)
		again := readerwriter.NewWriter()
		d.HeaderWriter(again)
		require.Equal(t, header.Output(), again.Output(), change.name)
	}
}
