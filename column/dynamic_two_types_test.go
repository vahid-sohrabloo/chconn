package column

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// Two Go types of one column type share a column, and the header lists it once.
func TestDynamicWritesTwoGoTypesOfOneColumn(t *testing.T) {
	type named int64
	d := NewDynamic()
	require.NoError(t, d.AppendAny(int64(1)))
	require.NoError(t, d.AppendAny(named(2)))
	require.NoError(t, d.AppendAny("a"))

	d.HeaderWriter(readerwriter.NewWriter())
	_, err := d.WriteTo(&bytes.Buffer{})
	require.NoError(t, err)

	d.Delete(0, 1)
	require.Equal(t, 2, d.NumRow())
	for _, col := range d.appendMembers() {
		assert.Equal(t, 1, col.NumRow())
	}
}
