package column_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type country struct{ code string }

// countryColumn has values of another type than the column it embeds.
type countryColumn struct{ column.String }

func (c *countryColumn) Append(v country) { c.String.Append(v.code) }

func (c *countryColumn) AppendMulti(v ...country) {
	for _, v := range v {
		c.Append(v)
	}
}

func (c *countryColumn) Row(row int) country { return country{c.String.Row(row)} }

func (c *countryColumn) Data() []country { return c.Read(nil) }

func (c *countryColumn) Read(value []country) []country {
	for i := range c.NumRow() {
		value = append(value, c.Row(i))
	}
	return value
}

// A typed tuple does not ask the column that a column of the user embeds.
func TestTypedTupleCustomColumn(t *testing.T) {
	type pair = types.Tuple2[country, int64]
	col := column.NewTuple2[pair](&countryColumn{}, column.New[int64]())
	c := column.NewVariant(column.NewString(), col)
	want := pair{Col1: country{"NL"}, Col2: 1}
	require.NoError(t, c.AppendAny(want))
	require.Equal(t, 1, col.NumRow())
	var got pair
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, want, got)
}

func TestTypedTupleCustomColumnInside(t *testing.T) {
	type pair = types.Tuple2[[]country, map[string]country]
	col := column.NewTuple2[pair](
		column.NewArray[country](&countryColumn{}),
		column.NewMap[string, country](column.NewString(), &countryColumn{}),
	)
	c := column.NewVariant(column.NewString(), col)
	want := pair{Col1: []country{{"NL"}, {"DE"}}, Col2: map[string]country{"a": {"FR"}}}
	require.NoError(t, c.AppendAny(want))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, want, c.Row(0))
	var got pair
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, want, got)
}

func TestTypedTupleCustomColumnInTuple1(t *testing.T) {
	type pair = types.Tuple2[country, []country]
	col := column.NewTuple2[pair](
		column.NewTuple1[country](&countryColumn{}),
		column.NewArray[country](column.NewTuple1[country](&countryColumn{})),
	)
	c := column.NewVariant(column.NewString(), col)
	want := pair{Col1: country{"NL"}, Col2: []country{{"DE"}}}
	require.NoError(t, c.AppendAny(want))
	require.Equal(t, want, c.Row(0))
	var got pair
	require.NoError(t, col.Scan(0, &got))
	require.Equal(t, want, got)
}
