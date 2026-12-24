package helper

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// The names of a wide tuple are changed once each, and not for every pair.
func TestCheckTupleNamesWide(t *testing.T) {
	const n = 100
	elements, fields := make([]string, n), make([]string, n)
	for i := range n {
		elements[i], fields[i] = fmt.Sprintf("user_id_%d", i), fmt.Sprintf("UserID%d", i)
	}
	require.NoError(t, CheckTupleNames(elements, fields, "row"))
	require.Less(t, testing.AllocsPerRun(1, func() { _ = CheckTupleNames(elements, fields, "row") }), float64(10*n))
	elements[n-1] = "user_id_0"
	require.ErrorContains(t, CheckTupleNames(elements, fields, "row"), "can both be field 1")
}
