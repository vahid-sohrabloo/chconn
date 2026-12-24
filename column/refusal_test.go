package column_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// swapped is a column that the user can change for another one.
type swapped struct{ column.Column[any] }

// nothingRefused is a column of any that takes every value.
type nothingRefused struct{ *column.String }

func (c nothingRefused) Append(v any) { c.String.Append(v.(string)) }
func (c nothingRefused) AppendMulti(v ...any) {
	for _, v := range v {
		c.Append(v)
	}
}
func (c nothingRefused) Data() []any     { return c.Read(nil) }
func (c nothingRefused) Row(row int) any { return c.String.Row(row) }
func (c nothingRefused) Read(v []any) []any {
	for i := range c.NumRow() {
		v = append(v, c.Row(i))
	}
	return v
}

// checkRefused appends good, then bad, which leaves nothing in the column.
func checkRefused[T any](t *testing.T, c column.Column[T], good, bad T) {
	t.Helper()
	rows := c.NumRow()
	c.Append(good)
	require.NoError(t, c.ValidateInsert())
	c.AppendMulti(good, bad)
	require.Error(t, c.ValidateInsert())
	require.Equal(t, rows+2, c.NumRow())
	assert.Equal(t, c.Row(rows), c.Row(rows+1))
	require.Error(t, c.AppendAny(bad))
	require.Equal(t, rows+2, c.NumRow())
}

// A column in a list or map can start to refuse values after the first rows.
func TestRefusalStartsLater(t *testing.T) {
	type row struct {
		ID   string
		List []any
	}
	type pair struct {
		Col1 string
		Col2 []any
	}
	for name, tc := range map[string]func(t *testing.T, inner *swapped) func(){
		"array": func(t *testing.T, inner *swapped) func() {
			c := column.NewArray[any](inner)
			c.Append([]any{"a"})
			return func() { c.Reset(); checkRefused(t, c, []any{"b"}, []any{"b", 1.5}) }
		},
		"array2": func(t *testing.T, inner *swapped) func() {
			c := column.NewArray[any](inner).Array()
			c.Append([][]any{{"a"}})
			return func() { c.Reset(); checkRefused(t, c, [][]any{{"b"}}, [][]any{{"b"}, {"b", 1.5}}) }
		},
		"array3": func(t *testing.T, inner *swapped) func() {
			c := column.NewArray[any](inner).Array().Array()
			c.Append([][][]any{{{"a"}}})
			return func() { c.Reset(); checkRefused(t, c, [][][]any{{{"b"}}}, [][][]any{{{"b"}, {1.5}}}) }
		},
		"map": func(t *testing.T, inner *swapped) func() {
			c := column.NewMap[string, any](column.NewString(), inner)
			c.Append(map[string]any{"k": "a"})
			return func() {
				c.Reset()
				checkRefused(t, c, map[string]any{"k": "b"}, map[string]any{"k": "b", "l": 1.5})
			}
		},
		"list of tuples": func(t *testing.T, inner *swapped) func() {
			c := column.NewArray[pair](column.NewTuple2[pair](column.NewString(), column.NewArray[any](inner)))
			c.Append([]pair{{"a", []any{"a"}}})
			return func() {
				c.Reset()
				checkRefused(t, c, []pair{{"b", []any{"b"}}}, []pair{{"b", []any{"b"}}, {"c", []any{"b", 1.5}}})
			}
		},
		"tuple of": func(t *testing.T, inner *swapped) func() {
			c := column.NewTupleOf[row](column.NewString(), column.NewArray[any](inner))
			c.Append(row{"a", []any{"a"}})
			return func() { c.Reset(); checkRefused(t, c, row{"b", []any{"b"}}, row{"b", []any{"b", 1.5}}) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			inner := &swapped{nothingRefused{column.NewString()}}
			check := tc(t, inner)
			inner.Column = column.NewVariant(column.NewString())
			check()
		})
	}
}

// A Dynamic gets members while rows are added, and a Variant refuses from the start.
func TestRefusalOfMembers(t *testing.T) {
	bad := struct{ F func() }{}
	dynamic := column.NewDynamic()
	c := column.NewArray[any](dynamic)
	c.Append([]any{int64(1)})
	checkRefused(t, c, []any{"a", 1.5}, []any{"a", bad})
	m := column.NewMap[string, []any](column.NewString(), column.NewArray[any](column.NewDynamic()))
	m.Append(map[string][]any{"k": {int64(1)}})
	checkRefused(t, m, map[string][]any{"k": {"a", 1.5}}, map[string][]any{"k": {"a", bad}})
	v := column.NewArray[any](column.NewVariant(column.NewString())).Array()
	v.Append(nil)
	checkRefused(t, v, [][]any{{"a"}}, [][]any{{"a"}, {1.5}})
}
