package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A DateTime64 of 1970-01-01 was read as the zero time.Time, which was written
// back as 1900-01-01.
func TestDateTime64Epoch(t *testing.T) {
	epoch := time.Unix(0, 0).UTC()
	col := NewDate[types.DateTime64]().SetPrecision(3).SetLocation(time.UTC)
	col.Append(epoch)
	col.Append(col.Row(0))
	require.Equal(t, []time.Time{epoch, epoch}, col.Data())
	require.Equal(t, `"1970-01-01 00:00:00.000000000"`, string(col.ToJSON(1, false, nil)))
	var got time.Time
	require.NoError(t, col.Scan(1, &got))
	require.Equal(t, epoch, got)

	v := NewVariant(NewDate[types.DateTime](), NewDate[types.DateTime64]().SetPrecision(3))
	require.NoError(t, v.AppendAny(epoch))
	require.NoError(t, v.Scan(0, &got))
	require.True(t, epoch.Equal(got))
}
