package column

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// A shared object can have the path of a field as a key of its own, next to an
// object or a value at the start of the path.
func TestAssignSharedObjectDottedKey(t *testing.T) {
	type object = map[string]any
	type row struct {
		X int64 `json:"a.b.c"`
	}
	for _, tc := range []struct {
		obj  object
		want int64
	}{
		{object{"a": object{"b": object{"c": int64(3)}}}, 3},
		{object{"a": object{"b": object{"c": int64(3)}}, "a.b.c": int64(9)}, 9},
		{object{"a": int64(3), "a.b.c": int64(9)}, 9},
		{object{"a": object{"b": int64(3)}, "a.b": object{"c": int64(9)}}, 9},
		{object{"a": object{"b": object{"c": int64(3)}}, "a.b": object{"d": int64(9)}}, 3},
		{object{"a": object{"b.c": int64(5)}}, 5},
		{object{"a": object{"b": int64(3)}}, 0},
	} {
		got := row{1}
		require.NoError(t, assignShared(reflect.ValueOf(&got).Elem(), tc.obj))
		require.Equal(t, row{tc.want}, got, "%v", tc.obj)
	}
}
