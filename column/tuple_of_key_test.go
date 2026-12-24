package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// testTupleOfKey reads rows as the keys of a Map and checks that the keys of
// RowAny are found again in another read, and that AppendAny takes them back.
func testTupleOfKey[T any](t *testing.T, name, chType string, columns func() []ColumnCore, rows ...T) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		newMap := func() (*MapBase, *TupleOf[T]) {
			keys := NewTupleOf[T](columns()...)
			return NewMapBase(keys, New[int64]()), keys
		}
		src, srcKeys := newMap()
		src.AppendLen(len(rows))
		for i, r := range rows {
			srcKeys.Append(r)
			src.valueColumn.(*Base[int64]).Append(int64(i))
		}
		got, keys := newMap()
		readBack(t, src, got, "Map("+chType+", Int64)")
		first, second := got.RowAny(0).(map[any]any), got.RowAny(0).(map[any]any)
		require.Len(t, first, len(rows))
		for key, v := range first {
			w, ok := second[key]
			require.True(t, ok, "%#v is not in the second read", key)
			require.Equal(t, v, w)
		}

		again, againKeys := newMap()
		require.NoError(t, again.AppendAny(first))
		require.NoError(t, again.ValidateInsert())
		require.ElementsMatch(t, keys.Data(), againKeys.Data())
	})
}

func TestTupleOfMapKeys(t *testing.T) {
	type plain struct {
		A int64
		B string
	}
	testTupleOfKey(t, "plain", "Tuple(Int64, String)", func() []ColumnCore {
		return []ColumnCore{New[int64](), NewString()}
	}, plain{1, "a"}, plain{2, "b"})
	type list struct {
		A int64
		L []string
	}
	lc := func() []ColumnCore { return []ColumnCore{New[int64](), NewString().Array()} }
	testTupleOfKey(t, "list", "Tuple(Int64, Array(String))", lc, list{1, []string{"x", "y"}}, list{2, nil})
	type list2 struct {
		A int64
		L [][]int8
	}
	testTupleOfKey(t, "list2", "Tuple(Int64, Array(Array(Int8)))", func() []ColumnCore {
		return []ColumnCore{New[int64](), New[int8]().Array().Array()}
	}, list2{1, [][]int8{{1}, {}}}, list2{2, nil})
	type ptr struct {
		A int64
		P *string
	}
	pc := func() []ColumnCore { return []ColumnCore{New[int64](), NewString().Nullable()} }
	testTupleOfKey(t, "nullable pointer", "Tuple(Int64, Nullable(String))", pc, ptr{1, new("a")}, ptr{2, nil}, ptr{2, new("")})
	type plainNull struct {
		A int64
		P string
	}
	testTupleOfKey(t, "nullable plain", "Tuple(Int64, Nullable(String))", pc, plainNull{1, "a"})
	type both struct {
		P *string
		L []string
		Q []*int8
	}
	testTupleOfKey(t, "nullable and list", "Tuple(Nullable(String), Array(String), Array(Nullable(Int8)))", func() []ColumnCore {
		return []ColumnCore{NewString().Nullable(), NewString().Array(), New[int8]().Nullable().Array()}
	},
		both{new("a"), []string{"x"}, []*int8{nil, new(int8(1))}}, both{nil, []string{"x"}, nil})
	type fixed struct {
		S string
		B [2]byte
	}
	fc := func() []ColumnCore { return []ColumnCore{NewFixedString(3), New[[2]byte]()} }
	testTupleOfKey(t, "fixed", "Tuple(FixedString(3), FixedString(2))", fc, fixed{"abc", [2]byte{1, 2}}, fixed{"abd", [2]byte{1, 2}})
	type fixedList struct {
		S string
		B [2]byte
		L []string
		N *[2]byte
		M [][2]byte
	}
	const fixedListType = "Tuple(FixedString(3), FixedString(2), Array(FixedString(3)), Nullable(FixedString(2)), Array(FixedString(2)))"
	testTupleOfKey(t, "fixed and list", fixedListType, func() []ColumnCore {
		return append(fc(), NewFixedString(3).Array(), New[[2]byte]().Nullable(), New[[2]byte]().Array())
	},
		fixedList{"abc", [2]byte{1, 2}, []string{"abc"}, &[2]byte{3, 4}, [][2]byte{{5, 6}}}, fixedList{"abd", [2]byte{1, 2}, nil, nil, nil})
	type skipList struct {
		A    int64
		Skip string `db:"-"`
		L    []string
	}
	testTupleOfKey(t, "skipped field and list", "Tuple(Int64, Array(String))", lc, skipList{A: 1, L: []string{"x"}}, skipList{A: 2})
	type hidden struct {
		A      int64
		hidden int
		L      []string
	}
	_ = hidden{}.hidden
	testTupleOfKey(t, "unexported field and list", "Tuple(Int64, Array(String))", lc, hidden{A: 1, L: []string{"x"}}, hidden{A: 2})
	type hiddenPtr struct {
		A      int64
		hidden int
		P      *string
	}
	_ = hiddenPtr{}.hidden
	testTupleOfKey(t, "unexported field and nullable", "Tuple(Int64, Nullable(String))", pc, hiddenPtr{A: 1, P: new("a")})
	type nested struct {
		N plain
		L list
	}
	testTupleOfKey(t, "nested", "Tuple(Tuple(Int64, String), Tuple(Int64, Array(String)))", func() []ColumnCore {
		return []ColumnCore{NewTupleOf[plain](New[int64](), NewString()), NewTupleOf[list](lc()...)}
	}, nested{plain{1, "a"}, list{1, []string{"x"}}})
	type nestedPtr struct {
		N ptr
	}
	testTupleOfKey(t, "nested pointer", "Tuple(Tuple(Int64, Nullable(String)))", func() []ColumnCore {
		return []ColumnCore{NewTupleOf[ptr](pc()...)}
	}, nestedPtr{ptr{1, new("a")}})
	type listOf struct {
		L []plain
		M map[string]int8
	}
	testTupleOfKey(t, "list of tuple and map", "Tuple(Array(Tuple(Int64, String)), Map(String, Int8))", func() []ColumnCore {
		return []ColumnCore{NewTupleOf[plain](New[int64](), NewString()).Array(), NewMap(NewString(), New[int8]())}
	}, listOf{[]plain{{1, "a"}}, map[string]int8{"k": 1, "l": 2}})
	type anyT struct {
		V any
	}
	testTupleOfKey(t, "variant", "Tuple(Variant(Array(String), Int64))", func() []ColumnCore {
		return []ColumnCore{NewVariant(New[int64](), NewString().Array())}
	}, anyT{int64(1)}, anyT{[]string{"a"}})
	type one struct {
		L []string
	}
	testTupleOfKey(t, "one list", "Tuple(Array(String))", func() []ColumnCore {
		return []ColumnCore{NewString().Array()}
	}, one{[]string{"a", "b"}}, one{nil})
	type listOfPtr struct {
		L []ptr
	}
	testTupleOfKey(t, "list of tuple with nullable", "Tuple(Array(Tuple(Int64, Nullable(String))))", func() []ColumnCore {
		return []ColumnCore{NewTupleOf[ptr](pc()...).Array()}
	}, listOfPtr{[]ptr{{1, new("a")}, {2, nil}}}, listOfPtr{nil})
	type date struct {
		D types.Point
	}
	testTupleOfKey(t, "point", "Tuple(Point)", func() []ColumnCore {
		return []ColumnCore{NewPoint()}
	}, date{types.Point{Col1: 1, Col2: 2}})
}

// A struct that Go can hash, and that has no pointer, is the key itself.
func TestTupleOfMapKeyType(t *testing.T) {
	type plain struct {
		A int64
		B [2]byte
		V any
	}
	type pointer struct {
		N plain
		P *int8
	}
	for _, key := range []any{plain{A: 1}, plain{V: "a"}, [1]plain{{A: 1}}, types.Point{Col1: 1}, time.Unix(1, 0), [2]byte{1}} {
		require.Equal(t, key, mapKey(key))
	}
	p := int8(3)
	type pointerKey struct {
		Key typedKeyMark
		Of  *pointer
		V   [2]any
	}
	key := func(k pointerKey) any {
		return struct {
			Key typedKeyMark
			Of  *pointer
			V   [2]any
		}(k)
	}
	require.Equal(t, key(pointerKey{V: [2]any{plain{A: 1}, p}}), mapKey(pointer{plain{A: 1}, &p}))
	require.Equal(t, key(pointerKey{V: [2]any{plain{A: 1}, nil}}), mapKey(pointer{plain{A: 1}, nil}))
	require.Equal(t, struct {
		Key typedKeyMark
		Of  *plain
		V   [3]any
	}{V: [3]any{int64(1), [2]byte{}, p}}, mapKey(plain{A: 1, V: &p}))
	require.Equal(t, struct {
		Key typedKeyMark
		Of  *[1]pointer
		V   [1]any
	}{V: [1]any{key(pointerKey{V: [2]any{plain{A: 1}, p}})}}, mapKey([1]pointer{{plain{A: 1}, &p}}))
}

// Keys of two types, or that differ in any field, are two keys.
func TestMapKeyMergesNothing(t *testing.T) {
	type p struct{ P *int64 }
	type q struct{ Q *int64 }
	type lp struct{ L []int64 }
	type lq struct{ L []int64 }
	type skip struct {
		B  []byte
		ID int `db:"-"`
	}
	type hidden struct {
		P  *int64
		id int
	}
	type hiddenList struct {
		L  []int64
		id int
	}
	n := func() *int64 { return new(int64(10)) }
	l := []int64{1}
	values := []any{
		p{n()}, q{n()}, p{nil}, q{nil}, []any{int64(10)}, lp{l}, lq{l}, []any{l}, lp{[]int64{}}, lq{[]int64{}},
		skip{B: []byte{7}}, skip{[]byte{7}, 1}, skip{[]byte{7}, 2},
		hidden{P: n()}, hidden{n(), 1}, hidden{n(), 2}, hiddenList{L: l}, hiddenList{l, 1}, hiddenList{l, 2},
		[1]p{{n()}}, [1]q{{n()}}, [1]*int64{n()}, []p{{n()}}, []q{{n()}}, []p{}, []q{}, []lp{{l}}, []lq{{l}},
	}
	keys := map[any]any{}
	for _, v := range values {
		k := mapKey(v)
		require.NotContains(t, keys, k, "%#v", v)
		require.Equal(t, k, mapKey(k), "the key of a key")
		keys[k] = v
		require.Equal(t, v, fromMapKey(k))
	}
	require.Len(t, keys, len(values))
}

// Each member of a Variant has its own keys, and takes them back.
func TestTupleOfMapKeysInVariant(t *testing.T) {
	type p struct{ P *int64 }
	type q struct {
		Q *int64
		M map[string]*int8
		L []p
	}
	type r struct{ R *int64 }
	members := func() (*TupleOf[p], *TupleOf[r], *TupleOf[q]) {
		return NewTupleOf[p](New[int64]().Nullable()), NewTupleOf[r](New[int64]().Nullable()), NewTupleOf[q](New[int64]().Nullable(),
			NewMapNullable(NewString(), New[int8]().Nullable()), NewTupleOf[p](New[int64]().Nullable()).Array())
	}
	ps, rs, qs := members()
	c := NewMapBase(NewVariant(ps, rs, qs), NewString())
	ten := int64(10)
	q1 := q{&ten, map[string]*int8{"a": nil, "b": new(int8(1))}, []p{{&ten}, {nil}}}
	require.NoError(t, c.AppendAny(map[any]string{p{&ten}: "p", r{&ten}: "r", &q1: "q"}))
	row := c.RowAny(0).(map[any]any)
	require.Len(t, row, 3)
	require.Equal(t, row, c.RowAny(0))
	require.NoError(t, c.AppendAny(row))
	require.NoError(t, c.ValidateInsert())
	require.Equal(t, []p{{&ten}, {&ten}}, ps.Data())
	require.Equal(t, []r{{&ten}, {&ten}}, rs.Data())
	require.Equal(t, []q{q1, q1}, qs.Data())
}

// Structs of the user that look like what a key is made of are kept as they are.
func TestMapKeyOfLookalikes(t *testing.T) {
	type inner struct{ P *int64 }
	type lookalike = struct {
		Of *inner
		V  [1]any
	}
	n := func() *int64 { return new(int64(10)) }
	user := lookalike{V: [1]any{int64(10)}}
	require.NotEqual(t, mapKey(user), mapKey(inner{n()}))
	require.Equal(t, user, fromMapKey(mapKey(user)))

	type item = struct{ V int64 }
	type itemOfAny = struct{ V any }
	type itemOrNull = struct {
		V     int64
		Valid bool
	}
	for _, v := range []any{
		[]item{{1}, {2}}, []item{}, [][]item{{{1}}, {}}, []itemOfAny{{int64(1)}, {"a"}}, []itemOfAny{},
		[]itemOrNull{{1, true}, {2, false}}, []itemOrNull{},
	} {
		require.Equal(t, v, fromMapKey(mapKey(v)), "%#v", mapKey(v))
	}
	require.NotEqual(t, mapKey([]item{{1}}), mapKey([]int64{1}))

	type list struct {
		ID int64
		L  []item
		N  []itemOrNull
	}
	testTupleOfKey(t, "list", "Tuple(Int64, Array(Tuple(Int64)), Array(Tuple(Int64, Bool)))", func() []ColumnCore {
		return []ColumnCore{New[int64](), NewNestedOf[item](New[int64]()), NewNestedOf[itemOrNull](New[int64](), New[bool]())}
	}, list{1, []item{{1}, {2}}, []itemOrNull{{1, true}, {}}}, list{ID: 2})
}
