package column

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// copyRows writes src and reads it into dst.
func copyRows(t *testing.T, src, dst ColumnCore, chType string) {
	t.Helper()
	header := ColumnHeader{ChType: []byte(chType)}
	require.NoError(t, src.SetColumnHeader(header))
	require.NoError(t, src.ValidateInsert())
	var buf bytes.Buffer
	w := readerwriter.NewWriter()
	src.HeaderWriter(w)
	_, err := w.WriteTo(&buf)
	require.NoError(t, err)
	_, err = src.WriteTo(&buf)
	require.NoError(t, err)
	require.NoError(t, dst.SetColumnHeader(header))
	require.NoError(t, dst.ReadHeader(readerwriter.NewReader(&buf), shared.EmptyServerInfo()))
	require.NoError(t, dst.ReadRaw(src.NumRow()))
}

// The values without pointers of an array of arrays of a nullable column: NULL
// is the zero value.
func TestArrayNullableLevels(t *testing.T) {
	new2 := func() *Array2Nullable[int8] { return New[int8]().Nullable().Array().Array() }
	rows2 := [][][]int8{{{1, 0}, nil}, nil, {{2}}}
	c2 := new2()
	c2.Append(rows2[0])
	c2.AppendMulti(rows2[1:]...)
	got2 := new2()
	copyRows(t, c2, got2, "Array(Array(Nullable(Int8)))")
	for _, c := range []*Array2Nullable[int8]{c2, got2} {
		require.Equal(t, rows2, c.Data())
		require.Equal(t, rows2, c.Read(nil))
		require.Equal(t, rows2[0], c.Row(0))
	}

	new3 := func() *Array3Nullable[int8] { return new2().Array() }
	rows3 := [][][][]int8{{{{1}, nil}, nil}, nil, {{{2, 3}}}}
	c3 := new3()
	c3.Append(rows3[0])
	c3.AppendMulti(rows3[1])
	require.NoError(t, c3.AppendAny(rows3[2]))
	c3.AppendP([][][]*int8{{{nil, new(int8(4))}}})
	rows3 = append(rows3, [][][]int8{{{0, 4}}})
	got3 := new3()
	copyRows(t, c3, got3, "Array(Array(Array(Nullable(Int8))))")
	for _, c := range []*Array3Nullable[int8]{c3, got3} {
		require.Equal(t, rows3, c.Data())
		require.Equal(t, rows3, c.Read(nil))
		require.Equal(t, rows3[0], c.Row(0))
		require.Equal(t, [][][]*int8{{{nil, new(int8(4))}}}, c.RowP(3))
	}
}

// RowP and DataP are the rows of now, also of a map that was just appended.
func TestMapNullableAppendedRows(t *testing.T) {
	newMap := func() *MapNullable[string, int8] { return NewMapNullable(NewString(), New[int8]().Nullable()) }
	c := newMap()
	rows := []map[string]*int8{{"a": new(int8(1)), "b": nil}, {}, {"c": new(int8(3))}}
	check := func(c *MapNullable[string, int8], want []map[string]*int8) {
		t.Helper()
		require.Equal(t, want, c.DataP())
		require.Equal(t, want, c.ReadP(nil))
		for i := range want {
			require.Equal(t, want[i], c.RowP(i))
		}
	}
	for i, r := range rows {
		c.AppendP(r)
		check(c, rows[:i+1])
	}
	got := newMap()
	copyRows(t, c, got, "Map(String, Nullable(Int8))")
	check(got, rows)

	// The rows that are left after a block was read.
	got.Delete(0, 1)
	check(got, rows[1:])
	require.JSONEq(t, `{"c":3}`, string(got.ToJSON(1, false, nil)))
	got.DeleteFunc(func(row int) bool { return row == 0 })
	check(got, rows[2:])
	copyRows(t, c, got, "Map(String, Nullable(Int8))")
	got.gather([]int{2, -1, 0})
	check(got, []map[string]*int8{rows[2], {}, rows[0]})
	got.Remove(1)
	check(got, rows[2:])
	got.Reset()
	require.Empty(t, got.DataP())
	got.AppendP(rows[2])
	check(got, rows[2:])
	c.Remove(1)
	c.AppendP(rows[2])
	check(c, []map[string]*int8{rows[0], rows[2]})
	c.Reset()
	require.Empty(t, c.DataP())
}
