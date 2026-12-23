package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A Dynamic takes an empty list where it takes one of the same Go type with
// values, and refuses it where it refuses that.
func TestDynamicEmptyList(t *testing.T) {
	type (
		str    string
		strPtr *string
		num    int64
		numPtr *int64
		list   []string
	)
	s, n, i, m, b := "ab", str("ab"), int64(1), num(1), []byte("ab")
	ps, pi := &s, &i
	for _, tc := range []struct {
		full  any
		empty []any
		taken bool
	}{
		{[]str{n}, []any{[]str{}, []str(nil)}, false},
		{[]*str{&n}, []any{[]*str{}}, false},
		{[]strPtr{&s}, []any{[]strPtr{}}, false},
		{[]**string{&ps}, []any{[]**string{}}, false},
		{[]**int64{&pi}, []any{[]**int64{}}, false},
		{[]*[]byte{&b}, []any{[]*[]byte{}}, false},
		{[][]str{{n}}, []any{[][]str{}, [][]str{{}}, [][]str{nil}}, false},
		{map[string]str{"a": n}, []any{map[string]str{}}, false},
		{[]string{s}, []any{[]string{}, []string(nil)}, true},
		{[]*string{&s}, []any{[]*string{}}, true},
		{[][]string{{s}}, []any{[][]string{}, [][]string{{}}}, true},
		{list{s}, []any{list{}}, true},
		{[]num{m}, []any{[]num{}}, true},
		{[]*num{&m}, []any{[]*num{}}, true},
		{[]numPtr{&i}, []any{[]numPtr{}}, true},
	} {
		for _, value := range append(tc.empty, tc.full) {
			for name, col := range map[string]*Dynamic{"appended": emptyDynamic(t), "read": readDynamicColumn(t)} {
				rows, members := col.NumRow(), dynamicMembers(col)
				err := col.AppendAny(value)
				if tc.taken {
					require.NoError(t, err, "%s %T", name, value)
					require.Equal(t, rows+1, col.NumRow())
					continue
				}
				require.Error(t, err, "%s %#v", name, value)
				require.Equal(t, rows, col.NumRow())
				require.Equal(t, members, dynamicMembers(col), "%s %T", name, value)
				require.NoError(t, col.AppendAny([]string{"x"}))
				require.Equal(t, []string{"x"}, col.RowAny(rows))
			}
		}
	}
}

func emptyDynamic(t *testing.T) *Dynamic {
	t.Helper()
	col, err := ColumnByType([]byte("Dynamic"), 0, false, false, "UTC")
	require.NoError(t, err)
	return col.(*Dynamic)
}

// readDynamicColumn is a Dynamic with one row, read from a block.
func readDynamicColumn(t *testing.T) *Dynamic {
	t.Helper()
	prefix, data := columnData(t, kindsColumn(t, kindsCase{chType: "Dynamic"}, []any{int64(5)}))
	col, err := readKindsColumn("Dynamic", ColumnHeader{}, 1, append(prefix, data...))
	require.NoError(t, err)
	return col.(*Dynamic)
}

func dynamicMembers(c *Dynamic) int {
	if c.variant == nil {
		return len(c.columnsAppend)
	}
	return len(c.variant.columns) + len(c.columnsAppend)
}
