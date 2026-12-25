package format

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// A Variant whose columns are not in the order of its types is refused: the values
// would be written as another type of the Variant.
func TestNativeWriteVariantOfOtherTypes(t *testing.T) {
	newVariant := func(chType string, columns ...column.ColumnCore) *column.Variant {
		v := column.NewVariant(columns...)
		v.SetName([]byte("v"))
		v.SetType([]byte(chType))
		return v
	}
	numbers := func(chType string) *column.Variant {
		v := newVariant(chType, column.New[uint32](), column.New[int32]())
		require.NoError(t, v.AppendAny(uint32(111)))
		require.NoError(t, v.AppendAny(int32(-5)))
		return v
	}
	var buf bytes.Buffer
	for _, chType := range []string{"Variant(DateTime, Int32)", "Variant(DateTime, Decimal(9, 2))", "Variant(Date, Int32)", "String"} {
		require.Error(t, NewNativeWriter(&buf).WriteBlock(numbers(chType)), chType)
		require.Zero(t, buf.Len(), chType)
	}

	// The string would be written as the Date.
	text := newVariant("Variant(Date, String)", column.New[uint16](), column.NewString())
	require.NoError(t, text.AppendAny("a"))
	require.Error(t, NewNativeWriter(&buf).WriteBlock(text))
	require.Zero(t, buf.Len())

	list := newVariant("Variant(DateTime, Int32)", column.New[uint32](), column.New[int32]()).Array()
	list.SetName([]byte("v"))
	list.SetType([]byte("Array(Variant(DateTime, Int32))"))
	list.Append([]any{uint32(111), int32(-5)})
	require.Error(t, NewNativeWriter(&buf).WriteBlock(list))
	require.Zero(t, buf.Len())

	// The type can be corrected, and the rows are still there.
	v := numbers("Variant(DateTime, Int32)")
	require.Error(t, NewNativeWriter(&buf).WriteBlock(v))
	v.SetType([]byte("Variant(Int32, UInt32)"))
	require.NoError(t, NewNativeWriter(&buf).WriteBlock(v))
	got, err := NewNativeReader().ReadBlock(&buf, nil)
	require.NoError(t, err)
	require.Equal(t, uint32(111), got[0].RowAny(0))
	require.Equal(t, int32(-5), got[0].RowAny(1))

	// Raw values are written as they are when only one order fits.
	for _, tc := range []struct {
		chType  string
		columns []column.ColumnCore
		values  []any
		want    string // the first row
	}{
		{"Variant(Date32, DateTime)", []column.ColumnCore{column.New[int32](), column.New[uint32]()}, []any{int32(-5)}, `"1969-12-27"`},
		{"Variant(DateTime, UInt64)", []column.ColumnCore{column.New[uint32](), column.New[uint64]()}, []any{uint64(5), uint32(111)}, `"5"`},
		{"Variant(IPv4, UInt32)", []column.ColumnCore{column.New[uint32](), column.New[uint32]()}, []any{uint32(111)}, `"0.0.0.111"`},
	} {
		v := newVariant(tc.chType, tc.columns...)
		for _, value := range tc.values {
			require.NoError(t, v.AppendAny(value))
		}
		buf.Reset()
		require.NoError(t, NewNativeWriter(&buf).WriteBlock(v), tc.chType)
		got, err := NewNativeReader().ReadBlock(&buf, nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, string(got[0].ToJSON(0, false, nil)), tc.chType)
	}

	v = newVariant("Variant(DateTime, Int32)", column.NewDate[types.DateTime](), column.New[int32]())
	require.NoError(t, v.AppendAny(int32(-5)))
	require.NoError(t, NewNativeWriter(&buf).WriteBlock(v))
}
