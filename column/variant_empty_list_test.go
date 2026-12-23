package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A Variant takes an empty list of pointers where it takes one with values, and
// refuses it where it refuses that.
func TestVariantEmptyPointerList(t *testing.T) {
	type named *string
	s, i := "a", int64(1)
	for _, tc := range []struct {
		name    string
		members func() []ColumnCore // the first is that of the list
		full    any
		empty   []any
		refused bool
	}{
		{"FixedString", func() []ColumnCore {
			return []ColumnCore{NewFixedString(2).Array(), New[int64]().Array()}
		}, []*string{&s}, []any{[]*string{}, []*string(nil)}, false},
		{"FixedString of a named pointer", func() []ColumnCore {
			return []ColumnCore{NewFixedString(2).Array(), New[int64]().Array()}
		}, []named{&s}, []any{[]named{}}, true},
		{"levels of FixedString", func() []ColumnCore {
			return []ColumnCore{NewFixedString(2).Array().Array(), New[int64]().Array()}
		}, [][]*string{{&s}}, []any{[][]*string{}, [][]*string{{}}, [][]*string{nil}}, false},
		{"String", func() []ColumnCore {
			return []ColumnCore{NewString().Array(), NewFixedString(2).Array()}
		}, []*string{&s}, []any{[]*string{}}, false},
		{"Nullable", func() []ColumnCore {
			return []ColumnCore{New[int64]().Nullable().Array(), NewFixedString(2).Array()}
		}, []*int64{&i}, []any{[]*int64{}, []*int64(nil)}, false},
		{"Int64", func() []ColumnCore {
			return []ColumnCore{New[int64]().Array(), NewFixedString(2).Array()}
		}, []*int64{&i}, []any{[]*int64{}, []*int64(nil)}, true},
	} {
		for _, value := range append(tc.empty, tc.full) {
			members := tc.members()
			want := members[0] // NewVariant sorts them
			err := NewVariant(members...).AppendAny(value)
			if tc.refused {
				require.Error(t, err, "%s %#v", tc.name, value)
				continue
			}
			require.NoError(t, err, "%s %#v", tc.name, value)
			require.Equal(t, 1, want.NumRow(), "%s %#v", tc.name, value)
		}
	}
}
