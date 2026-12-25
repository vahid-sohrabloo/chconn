package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// An insert refuses a number that the Enum does not have. The server stores it and
// then cannot read the row.
func TestInsertUnknownEnumNumber(t *testing.T) {
	type number int8
	good, bad := int8(1), int8(5)
	const enum = "Enum8('a' = 1, 'b, \\' = 5' = -2)"
	for _, tc := range []struct {
		chType    string
		good, bad any
	}{
		{enum, good, bad},
		{enum, int8(-2), int8(0)},
		{enum, number(1), number(5)},
		{"Enum16('a' = 1, 'b' = 300, 'c' = -300)", int16(300), int16(5)},
		{"Enum16('a' = 1, 'b' = 300, 'c' = -300)", int16(-300), int16(-1)},
		{"SimpleAggregateFunction(anyLast, " + enum + ")", good, bad},
		{"Nullable(" + enum + ")", nil, bad},
		{"Nullable(" + enum + ")", &good, &bad},
		{"Array(" + enum + ")", []int8{1, -2}, []int8{1, 5}},
		{"Array(Array(" + enum + "))", [][]int8{{1}, {}}, [][]int8{{1}, {1, 5}}},
		{"Array(Nullable(" + enum + "))", []*int8{&good, nil}, []*int8{&good, &bad}},
		{"Map(String, " + enum + ")", map[string]int8{"x": 1}, map[string]int8{"x": 5}},
		{"Map(" + enum + ", String)", map[int8]string{1: "x"}, map[int8]string{5: "x"}},
		{"Tuple(" + enum + ", String)", []any{good, "x"}, []any{bad, "x"}},
		{"JSON(a " + enum + ")", map[string]any{"a": good}, map[string]any{"a": bad}},
		{"Variant(" + enum + ", String)", good, bad},
	} {
		col, err := ColumnByType([]byte(tc.chType), 0, false, false, "UTC")
		require.NoError(t, err, tc.chType)
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(tc.chType)}), tc.chType)
		require.NoError(t, col.AppendAny(tc.good), tc.chType)
		require.NoError(t, col.ValidateInsert(), tc.chType)
		if err := col.AppendAny(tc.bad); err == nil {
			require.ErrorContains(t, col.ValidateInsert(), "which is not in ", tc.chType)
		}
		col.Reset()
		require.NoError(t, col.AppendAny(tc.good), tc.chType)
		require.NoError(t, col.ValidateInsert(), tc.chType)
	}
}

// Append is checked too, by the type that the column has when it is inserted.
func TestAppendUnknownEnumNumber(t *testing.T) {
	col := New[int8]()
	col.AppendMulti(1, 9)
	require.NoError(t, col.ValidateInsert())
	for chType, want := range map[string]string{
		"Enum8('a' = 1, 'b' = 9)": "", "Enum8('a' = 1)": "value 1 is the number 9", "Enum8('b' = 9)": "value 0 is the number 1", "Int8": "",
	} {
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
		if want == "" {
			require.NoError(t, col.ValidateInsert(), chType)
			continue
		}
		require.ErrorContains(t, col.ValidateInsert(), want, chType)
	}
}

// SetType can give the column of an Enum another type, for a block to write.
func TestEnumNumberAfterSetType(t *testing.T) {
	col := New[int8]()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("Enum8('a' = 1)")}))
	col.AppendMulti(1, 2)
	require.Error(t, col.ValidateInsert())
	for _, chType := range []string{"Int8", "Enum8('a' = 1, 'b' = 2)"} {
		col.SetType([]byte(chType))
		require.NoError(t, col.ValidateInsert(), chType)
	}
}

// A row that is NULL can have any number below it.
func TestEnumNumberBelowNull(t *testing.T) {
	col := New[int8]().Nullable()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte("Nullable(Enum8('a' = 1))")}))
	col.Append(1)
	col.AppendNil()
	col.dataColumn.values[1] = 7
	require.NoError(t, col.ValidateInsert())
	col.values[1] = 0
	require.Error(t, col.ValidateInsert())
}

func TestNotStrictEnumNumber(t *testing.T) {
	small := New[uint8]()
	small.SetStrict(false)
	small.Append(255)
	require.NoError(t, small.SetColumnHeader(ColumnHeader{ChType: []byte("Enum8('a' = 1)")}))
	require.ErrorContains(t, small.ValidateInsert(), "the number -1,")

	date := NewDate[types.Date]()
	date.SetStrict(false)
	nullable := date.Nullable()
	nullable.AppendNil()
	require.NoError(t, nullable.SetColumnHeader(ColumnHeader{ChType: []byte("Nullable(Enum16('a' = 1))")}))
	require.NoError(t, nullable.ValidateInsert())
	date.values[0], nullable.values[0] = 5, 0
	require.ErrorContains(t, nullable.ValidateInsert(), "the number 5,")
	require.ErrorContains(t, date.ValidateInsert(), "the number 5,")
}
