package column

import (
	"testing"
	"time"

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

// The canAppend of a column does not know a named pointer type, so an empty list or
// map of one is refused like one with values. A LowCardinality takes both.
func TestVariantEmptyNamedPointerList(t *testing.T) {
	type (
		str *string
		num *int64
		tim *time.Time
	)
	s, i, now := "ab", int64(1), time.Unix(5, 0)
	for _, tc := range []struct {
		chType      string
		empty, full any
		taken       bool
	}{
		{"Variant(Array(String), Array(FixedString(2)))", []str{}, []str{&s}, false},
		{"Variant(Array(Nullable(String)), Array(Nullable(Int64)))", []str{}, []str{&s}, false},
		{"Variant(Array(Nullable(String)), Array(Nullable(Int64)))", []num{}, []num{&i}, false},
		{"Variant(Array(Nullable(DateTime)), Int64)", []tim{}, []tim{&now}, false},
		{"Variant(Array(Array(Nullable(Int64))), Int64)", [][]num{}, [][]num{{&i}}, false},
		{"Variant(Array(Array(Nullable(Int64))), Int64)", [][]num{{}}, [][]num{{&i}}, false},
		{"Variant(Map(String, Nullable(Int64)), Int64)", map[string]num{}, map[string]num{"a": &i}, false},
		{"Variant(Array(LowCardinality(Nullable(String))), Int64)", []str{}, []str{&s}, true},
		{"Variant(Array(Nullable(Int64)), Int64)", []*int64{}, []*int64{&i}, true},
		{"Variant(Map(String, Nullable(Int64)), Int64)", map[string]*int64{}, map[string]*int64{"a": &i}, true},
	} {
		for _, value := range []any{tc.empty, tc.full} {
			col, err := ColumnByType([]byte(tc.chType), 0, false, false, "UTC")
			require.NoError(t, err)
			if err := col.AppendAny(value); tc.taken {
				require.NoError(t, err, "%s %T", tc.chType, value)
				require.Equal(t, 1, col.NumRow())
			} else {
				require.Error(t, err, "%s %T", tc.chType, value)
				require.Zero(t, col.NumRow())
			}
		}
	}
}
