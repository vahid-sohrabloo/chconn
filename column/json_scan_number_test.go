package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A field of type int or uint, or of a named number type, is read back from the
// column that AppendAny made for it.
func TestJSONScanNumberTypes(t *testing.T) {
	type flag bool
	type row struct {
		I int
		U uint
		D time.Duration
		F flag
		T types.DateTime
		P *int
		Q *time.Duration
		N *int
	}
	want := row{I: -1, U: 2, D: time.Second, F: true, T: 5, P: new(int), Q: new(time.Duration)}
	*want.P = 7
	for _, chType := range []string{
		"JSON", "JSON(max_dynamic_paths=0)", "JSON(I Int64, U Nullable(UInt64), P Nullable(Int64), N Nullable(Int64))",
	} {
		src, dst := typedJSON(t, chType), typedJSON(t, chType)
		require.NoError(t, src.AppendAny(want), chType)
		roundTripDynamicJSON(t, src, dst)
		var got row
		require.NoError(t, dst.Scan(0, &got), chType)
		require.Equal(t, want, got, chType)

		var other struct{ I string }
		require.ErrorContains(t, dst.Scan(0, &other), "cannot scan type '*int64' into dest type '*string'", chType)
		var small struct{ I int8 }
		require.Error(t, dst.Scan(0, &small), chType)
	}
}
