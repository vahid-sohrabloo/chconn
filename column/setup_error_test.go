package column

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// A column that was made wrong does not panic: all its uses return the error.
func TestSetupError(t *testing.T) {
	const (
		sizeErr    = "column.NewFixedString: the size must be at least 1, not "
		tupleErr   = "column.NewTuple: a tuple must have at least one column"
		variantErr = "column.NewVariant: a Variant must have at least one column"
		dynamicErr = "column.NewDynamic: two columns have the type Int64"
	)
	twoInts := func() *Dynamic { return NewDynamic(New[int64](), NewString(), New[int64]()) }
	for name, tt := range map[string]struct {
		col          ColumnCore
		chType, want string
		add          any
	}{
		"FixedString":          {NewFixedString(0), "FixedString(1)", sizeErr + "0", "a"},
		"FixedString negative": {NewFixedString(-3), "FixedString(1)", sizeErr + "-3", ""},
		"FixedString Nullable": {NewFixedString(0).Nullable(), "Nullable(FixedString(1))", sizeErr + "0", "a"},
		"FixedString LC":       {NewFixedString(0).LC(), "LowCardinality(FixedString(1))", sizeErr + "0", "a"},
		"FixedString LC null":  {NewFixedString(0).LC().Nullable(), "LowCardinality(Nullable(FixedString(1)))", sizeErr + "0", "a"},
		"FixedString Array":    {NewFixedString(0).Array(), "Array(FixedString(1))", sizeErr + "0", []string{"a"}},
		"FixedString Map": {
			NewMap(NewFixedString(0), NewString()), "Map(FixedString(1), String)", sizeErr + "0", map[string]string{"a": "b"},
		},
		"FixedString TupleOf": {NewTupleOf[struct{ A string }](NewFixedString(0)), "Tuple(FixedString(1))", sizeErr + "0", []any{"a"}},
		"FixedString Variant": {NewVariant(NewFixedString(0)), "Variant(FixedString(1))", sizeErr + "0", [0]byte{}},
		"Tuple":               {NewTuple(), "Tuple(UInt8)", tupleErr, []any{uint8(1)}},
		"Tuple empty":         {NewTuple(), "Tuple()", tupleErr, []any{}},
		"Nested":              {NewNested(), "Nested(a UInt8)", tupleErr, []any{[]any{uint8(1)}}},
		"Tuple in Tuple":      {NewTuple(NewTuple()), "Tuple(Tuple(UInt8))", tupleErr, []any{[]any{uint8(1)}}},
		"Tuple in Variant":    {NewVariant(NewTuple()), "Variant(Tuple(UInt8))", tupleErr, []any{uint8(1)}},
		"Variant":             {NewVariant(), "Variant(UInt8)", variantErr, uint8(1)},
		"Variant nil":         {NewVariant(), "Variant(UInt8)", variantErr, nil},
		"Variant Array":       {NewVariant().Array(), "Array(Variant(UInt8))", variantErr, []any{uint8(1)}},
		"Dynamic":             {twoInts(), "Dynamic", dynamicErr, int64(1)},
		"Dynamic Array":       {twoInts().Array(), "Array(Dynamic)", dynamicErr, []any{int64(1)}},
	} {
		t.Run(name, func(t *testing.T) {
			check := func() {
				t.Helper()
				require.ErrorContains(t, tt.col.ValidateInsert(), tt.want)
				require.ErrorContains(t, tt.col.SetColumnHeader(ColumnHeader{ChType: []byte(tt.chType)}), tt.want)
			}
			check()
			tt.col.SetWriteBufferSize(4)
			if err := tt.col.AppendAny(tt.add); err != nil && name != "FixedString Variant" && name != "Tuple in Variant" {
				require.ErrorContains(t, err, tt.want)
			}
			if name == "FixedString Variant" || name == "Tuple in Variant" {
				tt.col.Reset() // no member takes the value, which is another error
			}
			check()
			for row := range tt.col.NumRow() {
				tt.col.RowAny(row)
				tt.col.ToJSON(row, false, nil)
			}
			require.NotEmpty(t, tt.col.FullType())
			require.NotEmpty(t, tt.col.structType())
			require.NotEmpty(t, tt.col.chconnType())
			tt.col.Remove(0)
			tt.col.Delete(0, 1)
			tt.col.DeleteFunc(func(int) bool { return true })
			tt.col.HeaderWriter(readerwriter.NewWriter())
			tt.col.Reset()
			require.Zero(t, tt.col.NumRow())
			check()
		})
	}

	// Of the columns themselves, all methods with an error have this one.
	for want, col := range map[string]ColumnCore{
		sizeErr + "0": NewFixedString(0), tupleErr: NewTuple(), variantErr: NewVariant(), dynamicErr: twoInts(),
	} {
		require.EqualError(t, col.ValidateInsert(), want)
		require.EqualError(t, col.AppendAny([]any{uint8(1)}), want)
	}
	require.EqualError(t, NewTuple().ScanValue(0, reflect.ValueOf(new(any))), tupleErr)
	require.Empty(t, NewTuple().Columns())
	require.Equal(t, "Tuple()", NewTuple().FullType())
	require.Equal(t, "Variant()", NewVariant().FullType())
	require.EqualError(t, NewFixedString(0).AppendErr(), sizeErr+"0")
	r := readerwriter.NewReader(&bytes.Buffer{})
	require.EqualError(t, NewTuple().ReadHeader(r, shared.EmptyServerInfo()), tupleErr)
	for want, col := range map[string]ColumnCore{sizeErr + "0": NewFixedString(0), tupleErr: NewTuple()} {
		require.EqualError(t, col.ReadRaw(1), want)
	}
	_, err := NewFixedString(0).ReadFromBytes(1, []byte("a"))
	require.EqualError(t, err, sizeErr+"0")
}

// Append has no error to return: the value is refused, and the insert fails.
func TestSetupErrorAppend(t *testing.T) {
	fixed := NewFixedString(-1)
	fixed.Append("abc")
	fixed.AppendMulti("", "a")
	require.Equal(t, 3, fixed.NumRow())
	require.Equal(t, []string{"", "", ""}, fixed.Data())
	require.ErrorContains(t, fixed.ValidateInsert(), "not -1")

	v := NewVariant()
	v.Append("a")
	v.AppendNil()
	require.ErrorContains(t, v.ValidateInsert(), "column.NewVariant")
}
