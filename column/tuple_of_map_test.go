package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// testRowRefused checks that a refused row leaves the column as it was, by Append and
// by AppendAny, and that the next row is right.
func testRowRefused[T any](t *testing.T, name string, c Column[T], good, bad T) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		check := func(rows int) {
			t.Helper()
			require.Equal(t, rows, c.NumRow())
			for i := range rows {
				require.Equal(t, good, c.Row(i))
			}
		}
		c.Append(good)
		for range 10 { // the order of a Go map differs
			require.Error(t, c.AppendAny(bad))
			check(1)
			require.NoError(t, c.ValidateInsert())
		}
		require.NoError(t, c.AppendAny(good))
		c.AppendMulti(bad, good)
		check(3)
		require.Error(t, c.ValidateInsert())
		c.Append(bad)
		check(3)
		c.Reset()
		c.Append(good)
		check(1)
		require.NoError(t, c.ValidateInsert())
	})
}

func TestMapOfTupleOfRefused(t *testing.T) {
	type row struct {
		ID  int64
		Any any
	}
	newRow := func() *TupleOf[row] { return NewTupleOf[row](New[int64](), NewVariant(NewString())) }
	good, bad := row{1, "a"}, row{2, 1.5}
	goodValues := map[string]row{"a": good, "b": {}}
	badValues := map[string]row{"a": good, "b": bad, "c": good}
	goodKeys := map[row]string{good: "a", {}: "b"}
	badKeys := map[row]string{good: "a", bad: "b", {}: "c"}
	testRowRefused(t, "value", NewMap(NewString(), newRow()), goodValues, badValues)
	testRowRefused(t, "key", NewMap(newRow(), NewString()), goodKeys, badKeys)
	testRowRefused(t, "list of maps", NewMap(NewString(), newRow()).Array(),
		[]map[string]row{goodValues, goodValues}, []map[string]row{goodValues, badValues})
	testRowRefused(t, "map of lists", NewMap(NewString(), newRow().Array()),
		map[string][]row{"a": {good}, "b": {good, {}}}, map[string][]row{"a": {good}, "b": {good, bad}})

	for name, tt := range map[string]struct {
		c         *MapBase
		good, bad any
	}{
		"value": {NewMapBase(NewString(), newRow()), goodValues, badValues},
		"key":   {NewMapBase(newRow(), NewString()), goodKeys, badKeys},
	} {
		t.Run("MapBase "+name, func(t *testing.T) {
			require.NoError(t, tt.c.AppendAny(tt.good))
			want := tt.c.RowAny(0)
			for range 10 {
				require.Error(t, tt.c.AppendAny(tt.bad))
				require.Equal(t, 1, tt.c.NumRow())
				require.NoError(t, tt.c.ValidateInsert())
			}
			require.NoError(t, tt.c.AppendAny(tt.good))
			require.Equal(t, want, tt.c.RowAny(1))
		})
	}
}

func TestNested2Refused(t *testing.T) {
	type row struct {
		Col1 int64
		Col2 any
	}
	newList := func() *Array[row] { return NewNestedOf[row](New[int64](), NewVariant(NewString())) }
	good, bad := []row{{1, "a"}, {2, nil}}, []row{{3, "b"}, {4, 1.5}, {5, "c"}}
	testRowRefused(t, "Array", newList(), good, bad)
	testRowRefused(t, "Array2", newList().Array(), [][]row{good, nil}, [][]row{good, bad})
}

// The key of a list is the array of its values, as in Row and Data of a Map.
func TestMapNullableListKeys(t *testing.T) {
	c := NewMapNullable[any, string](NewVariant(New[int64](), New[int64]().Array()), NewString().Nullable())
	x := "x"
	rows := []map[any]*string{{[2]int64{1, 2}: &x, int64(3): nil}, {[1]int64{4}: nil}}
	for _, row := range rows {
		c.AppendP(row)
	}
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, rows, c.DataP())
	require.Equal(t, rows, c.ReadP(nil))
	for i, row := range rows {
		require.Equal(t, row, c.RowP(i))
	}
}
