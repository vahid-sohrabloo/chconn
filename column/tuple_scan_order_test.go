package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type orderPair = types.Tuple2[string, int64]

// withType returns col with the type chType and the values in it.
func withType[C ColumnCore](t *testing.T, col C, chType string, values ...any) C {
	t.Helper()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	for _, v := range values {
		require.NoError(t, col.AppendAny(v))
	}
	return col
}

func requireScan[T any](t *testing.T, col ColumnCore, want T) {
	t.Helper()
	var got T
	require.NoError(t, col.Scan(0, &got))
	assert.Equal(t, want, got)
}

// The struct of a typed tuple has no names of its own, so Scan is by order for names
// that are not those of its fields, as Row and Append are.
func TestTypedTupleScanByOrder(t *testing.T) {
	newPair := func() *Tuple2[orderPair, string, int64] { return NewTuple2[orderPair](NewString(), New[int64]()) }
	for _, chType := range []string{
		"Tuple(String, Int64)", "Tuple(name String, n Int64)", "Tuple(Col3 String, col1 Int64)", "Tuple(Col1 String, n Int64)",
		"Tuple(Col2 String, n Int64)",
	} {
		c := withType(t, newPair(), chType, orderPair{Col1: "a", Col2: 7})
		require.Equal(t, orderPair{Col1: "a", Col2: 7}, c.Row(0), chType)
		requireScan(t, c, c.Row(0))
	}
	type three = types.Tuple3[string, int64, int8]
	v3 := three{Col1: "a", Col2: 1, Col3: 2}
	requireScan(t, withType(t, NewTuple3[three](NewString(), New[int64](), New[int8]()),
		"Tuple(a String, b Int64, c Int8)", v3), v3)
	type four = types.Tuple4[string, int64, int8, int8]
	v4 := four{Col1: "a", Col2: 1, Col3: 2, Col4: 3}
	requireScan(t, withType(t, NewTuple4[four](NewString(), New[int64](), New[int8](), New[int8]()),
		"Tuple(a String, b Int64, c Int8, d Int8)", v4), v4)
	type five = types.Tuple5[string, int64, int8, int8, int8]
	v5 := five{Col1: "a", Col2: 1, Col3: 2, Col4: 3, Col5: 4}
	requireScan(t, withType(t, NewTuple5[five](NewString(), New[int64](), New[int8](), New[int8](), New[int8]()),
		"Tuple(a String, b Int64, c Int8, d Int8, e Int8)", v5), v5)
}

// A types.Tuple2 is by order for the other tuples too, wherever they are.
func TestTupleScanIntoTuple2(t *testing.T) {
	want := orderPair{Col1: "a", Col2: 7}
	row := []any{"a", int64(7)}
	for _, pair := range []string{"Tuple(String, Int64)", "Tuple(name String, n Int64)", "Tuple(Col2 String, n Int64)"} {
		byType := func(chType string, values ...any) ColumnCore {
			c, err := ColumnByType([]byte(chType), 0, false, false, "")
			require.NoError(t, err)
			return withType(t, c, chType, values...)
		}
		t.Run(pair, func(t *testing.T) {
			requireScan(t, byType(pair, row), want)
			requireScan(t, byType("Array("+pair+")", []any{row}), []orderPair{want})
			requireScan(t, byType("Array(Array("+pair+"))", []any{[]any{row}}), [][]orderPair{{want}})
			requireScan(t, byType("Map(String, "+pair+")", map[string]any{"k": row}), map[string]orderPair{"k": want})
			requireScan(t, byType("Variant("+pair+")", row), want)
			requireScan(t, byType("Tuple(p "+pair+", i Int8)", []any{row, int8(1)}),
				types.Tuple2[orderPair, int8]{Col1: want, Col2: 1})

			type inJSON struct {
				P orderPair `db:"p"`
			}
			requireScan(t, byType("JSON(p "+pair+")", map[string]any{"p": row}), inJSON{want})
			requireScan(t, byType("JSON(m Map(String, "+pair+"))", map[string]any{"m": map[string]any{"p": row}}),
				struct {
					M inJSON `db:"m"`
				}{inJSON{want}})

			of := NewTupleOf[struct {
				Name string
				N    int64
			}](NewString(), New[int64]())
			requireScan(t, withType(t, of, pair, row), want)

			one := NewTuple1(NewTuple2[orderPair](NewString(), New[int64]()))
			requireScan(t, withType(t, one, "Tuple("+pair+")", want), want)
			requireScan(t, withType(t, one.Array(), "Array(Tuple("+pair+"))", []orderPair{want}), []orderPair{want})
		})
	}

	// Names that are those of all fields go by name.
	requireScan(t, withType(t, NewTuple(New[int64](), NewString()), "Tuple(Col2 Int64, Col1 String)", []any{int64(7), "a"}), want)
	// An any that is NULL replaces the value before.
	c := withType(t, NewTuple(NewVariant(NewString()), New[int64]()), "Tuple(v Variant(String), n Int64)", []any{nil, int64(7)})
	got := types.Tuple2[any, int64]{Col1: "old"}
	require.NoError(t, c.Scan(0, &got))
	require.Equal(t, types.Tuple2[any, int64]{Col2: 7}, got)
}

func TestTupleScanIntoOtherSize(t *testing.T) {
	c := withType(t, NewTuple(NewString(), New[int64](), New[int8]()), "Tuple(a String, b Int64, c Int8)", []any{"a", int64(7), int8(1)})
	var pair orderPair
	require.EqualError(t, c.Scan(0, &pair), "tuple: scan: types.Tuple2[string,int64] has 2 fields for 3 elements")

	c = withType(t, NewTuple(NewString(), New[int64](), New[int8]()), "Tuple(Col1 String, Col2 Int64, Col3 Int8)",
		[]any{"a", int64(7), int8(1)})
	require.ErrorContains(t, c.Scan(0, &pair), "has 2 fields for 3 elements")

	// The struct of a user has no order: a name without a field is left out.
	var user struct{ X, Y, Z string }
	require.NoError(t, c.Scan(0, &user))
	require.Empty(t, user)
}
