package column_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// anyCountries has its own Append for the type of the column it embeds, and
// dynamicCountries has values of another type.
type anyCountries struct{ *column.Dynamic }

func (c *anyCountries) Append(v any) { c.Dynamic.Append(v.(country).code) }

func (c *anyCountries) AppendMulti(v ...any) {
	for _, v := range v {
		c.Append(v)
	}
}

type dynamicCountries struct{ *column.Dynamic }

func (c *dynamicCountries) Append(v country) { c.Dynamic.Append(v.code) }

func (c *dynamicCountries) AppendMulti(v ...country) {
	for _, v := range v {
		c.Append(v)
	}
}

func (c *dynamicCountries) Row(row int) country { return country{c.Dynamic.Row(row).(string)} }

func (c *dynamicCountries) Data() []country { return c.Read(nil) }

func (c *dynamicCountries) Read(value []country) []country {
	for i := range c.NumRow() {
		value = append(value, c.Row(i))
	}
	return value
}

// AppendAny of a list, map or tuple goes by the Append of a column of the user, also
// when the column that it embeds can refuse a value.
func TestAppendAnyCustomRefusingColumn(t *testing.T) {
	nl := country{"NL"}
	anys := func() (*anyCountries, *column.Dynamic) {
		d := column.NewDynamic()
		return &anyCountries{d}, d
	}
	countries := func() (*dynamicCountries, *column.Dynamic) {
		d := column.NewDynamic()
		return &dynamicCountries{d}, d
	}
	check := func(name string, d *column.Dynamic, col column.ColumnCore, value any) {
		t.Helper()
		require.NotPanics(t, func() { require.NoError(t, col.AppendAny(value), name) }, name)
		require.Equal(t, 1, col.NumRow(), name)
		require.Equal(t, []any{"NL"}, d.Data(), name)
	}

	c, d := countries()
	check("Array", d, column.NewArray[country](c), []country{nl})
	c, d = countries()
	check("Array2", d, column.NewArray[country](c).Array(), [][]country{{nl}})
	c, d = countries()
	check("Array3", d, column.NewArray[country](c).Array().Array(), [][][]country{{{nl}}})
	c, d = countries()
	check("Map", d, column.NewMap[int64, country](column.New[int64](), c), map[int64]country{1: nl})
	c, d = countries()
	check("Map key", d, column.NewMap[country, int64](c, column.New[int64]()), map[country]int64{nl: 1})
	c, d = countries()
	check("Tuple2", d, column.NewTuple2[types.Tuple2[country, int64]](c, column.New[int64]()), types.Tuple2[country, int64]{Col1: nl})

	a, d := anys()
	check("Array of any", d, column.NewArray[any](a), []any{nl})
	a, d = anys()
	check("Map of any", d, column.NewMap[int64, any](column.New[int64](), a), map[int64]any{1: nl})
	a, d = anys()
	check("Tuple2 of any", d, column.NewTuple2[types.Tuple2[any, int64]](a, column.New[int64]()), types.Tuple2[any, int64]{Col1: nl})
}
