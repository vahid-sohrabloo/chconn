package format

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// A column is written as another type only when its data is laid out as that type.
func TestWriteBlockLayout(t *testing.T) {
	number := func() column.ColumnCore { return column.New[uint32]() }
	text := func() column.ColumnCore { return column.NewString() }
	fixed := func() column.ColumnCore { return column.NewFixedString(2) }
	for _, tc := range []struct {
		col    column.ColumnCore
		chType string
		ok     bool
	}{
		{number(), "UInt32", true},
		{number(), "DateTime", true},
		{number(), "DateTime('UTC')", true},
		{number(), "IPv4", true},
		{number(), "Decimal(9, 2)", true},
		{number(), "Decimal32(2)", true},
		{number(), "Decimal64(2)", false},
		{number(), "FixedString(4)", true},
		{number(), "SimpleAggregateFunction(max,DateTime)", true},
		{number(), "SimpleAggregateFunction(max,UInt64)", false},
		{number(), "SimpleAggregateFunction(max, DateTime)", true},
		{column.New[int64](), "IntervalSecond", true},
		{column.New[uint8](), "Enum8('a' = 1)", true},
		{column.New[uint64](), "Enum8('a' = 1)", false},
		{number(), "UInt64", false},
		{number(), "Decimal(18, 2)", false},
		{number(), "DateTime64(3)", false},
		{number(), "FixedString(5)", false},
		{number(), "String", false},
		{number(), "Nullable(UInt32)", false},
		{number(), "Array(UInt32)", false},
		{fixed(), "FixedString(2)", true},
		{fixed(), "FixedString(3)", false},
		{fixed(), "String", false},
		{fixed(), "UInt16", true},
		{fixed(), "UInt32", false},
		{text(), "String", true},
		{text(), "FixedString(2)", false},
		{text(), "UInt8", false},
		{text(), "Array(String)", false},
		{column.NewTuple(number()), "Tuple(DateTime)", true},
		{column.NewTuple(number()), "Tuple(d DateTime)", true},
		{column.NewTuple(number(), text()), "Tuple(Date, String)", false},
		{column.NewTuple(number(), number()), "Tuple(DateTime, UInt8)", false},
		{column.NewTuple(text()), "Tuple(Date)", false},
		{column.NewArray[uint32](column.New[uint32]()), "Array(DateTime)", true},
		{column.NewArray[uint32](column.New[uint32]()), "Array(Date)", false},
		{column.NewMap[string, uint32](column.NewString(), column.New[uint32]()), "Map(String, DateTime)", true},
		{column.NewMap[string, uint32](column.NewString(), column.New[uint32]()), "Map(String, Date)", false},
		{column.NewMap[uint32, uint32](column.New[uint32](), column.New[uint32]()), "Map(Date, DateTime)", false},
		{column.New[uint32]().Nullable(), "Nullable(DateTime)", true},
		{column.New[uint32]().Nullable(), "Nullable(Date)", false},
		{column.New[uint8]().Nullable(), "Nullable(Nothing)", true},
		{column.New[uint32]().Nullable(), "DateTime", false},
		{column.New[uint32]().LowCardinality(), "LowCardinality(DateTime)", true},
		{column.New[uint32]().LowCardinality(), "LowCardinality(Date)", false},
		{column.New[uint32]().LowCardinality(), "DateTime", false},
		{column.New[uint32]().LowCardinality(), "LowCardinality(Nullable(DateTime))", false},
		{column.NewLC(column.New[uint32]().Nullable()), "LowCardinality(Nullable(DateTime))", false},
		{column.NewFixedString(2).Nullable(), "Nullable(FixedString(3))", false},
	} {
		tc.col.SetName([]byte("c"))
		tc.col.SetType([]byte(tc.chType))
		var buf bytes.Buffer
		err := NewNativeWriter(&buf).WriteBlock(tc.col)
		if tc.ok {
			require.NoError(t, err, "%s for %T", tc.chType, tc.col)
			continue
		}
		require.Error(t, err, "%s for %T", tc.chType, tc.col)
		require.Zero(t, buf.Len())
		require.Error(t, NewFileWriter(&buf, WithLZ4()).WriteBlock(tc.col))
		require.Zero(t, buf.Len())
	}
}
