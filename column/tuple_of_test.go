package column

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// readBack writes src and reads it into dst.
func readBack(t *testing.T, src, dst ColumnCore, chType string) {
	t.Helper()
	require.NoError(t, src.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	require.NoError(t, src.ValidateInsert())
	var buf bytes.Buffer
	w := readerwriter.NewWriter()
	src.HeaderWriter(w)
	_, err := w.WriteTo(&buf)
	require.NoError(t, err)
	_, err = src.WriteTo(&buf)
	require.NoError(t, err)

	require.NoError(t, dst.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	require.NoError(t, dst.ReadHeader(readerwriter.NewReader(&buf), shared.EmptyServerInfo()))
	require.NoError(t, dst.ReadRaw(src.NumRow()))
	require.Zero(t, buf.Len())
}

// testTupleField checks a field of type F, between two others, with a column
// of chType.
func testTupleField[F any](t *testing.T, name, chType string, newColumn func() ColumnCore, values ...F) {
	t.Helper()
	type row struct {
		Before int8 // so there is padding
		Value  F
		After  string
	}
	t.Run(name, func(t *testing.T) {
		newTuple := func() *TupleOf[row] { return NewTupleOf[row](New[int8](), newColumn(), NewString()) }
		rows := make([]row, len(values))
		for i, v := range values {
			rows[i] = row{int8(i + 1), v, fmt.Sprint("row ", i)}
		}
		chType := "Tuple(Int8, " + chType + ", String)"
		adds := map[string]func(c *TupleOf[row]){
			"Append": func(c *TupleOf[row]) {
				for _, r := range rows {
					c.Append(r)
				}
			},
			"AppendMulti": func(c *TupleOf[row]) { c.AppendMulti(rows...) },
			"AppendAny": func(c *TupleOf[row]) {
				for i, r := range rows {
					require.True(t, c.canAppend(r))
					require.True(t, c.canAppend(&r))
					if i%2 == 0 {
						require.NoError(t, c.AppendAny(r))
					} else {
						require.NoError(t, c.AppendAny(&r))
					}
				}
			},
		}
		for how, add := range adds {
			t.Run(how, func(t *testing.T) {
				src, got := newTuple(), newTuple()
				add(src)
				require.Equal(t, len(rows), src.NumRow())
				readBack(t, src, got, chType)
				require.Equal(t, rows, got.Data())
				require.Equal(t, append(rows[:1:1], rows...), got.Read(rows[:1:1]))
				require.Equal(t, rows, got.Read(make([]row, 0, 10)))
				for i := range rows {
					require.Equal(t, rows[i], got.Row(i))
					require.Equal(t, rows[i], got.RowAny(i))
					var r row
					require.NoError(t, got.Scan(i, &r))
					require.Equal(t, rows[i], r)
					var a any
					require.NoError(t, got.Scan(i, &a))
					require.Equal(t, rows[i], a)
				}
				// In an Array.
				a := newTuple().Array()
				a.Append(rows)
				a.Append(nil)
				a.Append(rows[:1])
				gotArray := newTuple().Array()
				readBack(t, a, gotArray, "Array("+chType+")")
				require.Equal(t, [][]row{rows, {}, rows[:1]}, gotArray.Data())
			})
		}
	})
}

type (
	tupleOfID   int64
	tupleOfName string
)

func TestTupleOfFieldKinds(t *testing.T) {
	day := time.Date(2026, 5, 6, 0, 0, 0, 0, time.UTC)
	at := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)

	testTupleField(t, "Int64", "Int64", func() ColumnCore { return New[int64]() }, int64(-5), 1<<40)
	testTupleField(t, "named", "Int64", func() ColumnCore { return New[tupleOfID]() }, tupleOfID(-5), 7)
	testTupleField(t, "Float32", "Float32", func() ColumnCore { return New[float32]() }, float32(1.5), 2)
	testTupleField(t, "Bool", "Bool", func() ColumnCore { return New[bool]() }, true, false, true)
	testTupleField(t, "Enum8", "Enum8('a' = 1, 'b' = 2)", func() ColumnCore { return New[int8]() }, int8(1), 2)
	testTupleField(t, "Int256", "Int256",
		func() ColumnCore { return New[types.Int256]() }, types.Int256{Hi: types.Int128{Hi: 3}}, types.Int256{})
	testTupleField(t, "Decimal64", "Decimal(18, 2)", func() ColumnCore { return New[types.Decimal64]() }, types.Decimal64(150))
	testTupleField(t, "Decimal256", "Decimal(76, 2)",
		func() ColumnCore { return New[types.Decimal256]() }, types.Decimal256{Hi: types.Int128{Hi: 9}})
	testTupleField(t, "UUID", "UUID", func() ColumnCore { return New[types.UUID]() }, types.UUID{1, 2, 3}, types.UUID{})
	testTupleField(t, "IPv4", "IPv4", func() ColumnCore { return New[types.IPv4]() }, types.IPv4{1, 2, 3, 4})
	testTupleField(t, "IPv6", "IPv6", func() ColumnCore { return New[types.IPv6]() }, types.IPv6{15: 1})
	testTupleField(t, "FixedString array", "FixedString(3)", func() ColumnCore { return New[[3]byte]() }, [3]byte{'a', 'b', 'c'})
	testTupleField(t, "FixedString", "FixedString(3)", func() ColumnCore { return NewFixedString(3) }, "abc", "xyz")
	testTupleField(t, "String", "String", func() ColumnCore { return NewString() }, "a", "", strings.Repeat("long ", 100))
	testTupleField(t, "named string", "String", func() ColumnCore { return &StringBase[tupleOfName]{} }, tupleOfName("a"), "b")
	testTupleField(t, "Date", "Date", func() ColumnCore { return NewDate[types.Date]().SetLocation(time.UTC) }, day)
	testTupleField(t, "raw Date", "Date", func() ColumnCore { return New[types.Date]() }, types.Date(5), 6)
	testTupleField(t, "DateTime64", "DateTime64(3)",
		func() ColumnCore { return NewDate[types.DateTime64]().SetLocation(time.UTC).SetPrecision(3) }, at, at.Add(time.Millisecond))

	testTupleField(t, "Nullable", "Nullable(Int64)", func() ColumnCore { return New[int64]().Nullable() }, new(int64(1)), nil, new(int64(3)))
	testTupleField(t, "Nullable value", "Nullable(Int64)", func() ColumnCore { return New[int64]().Nullable() }, int64(1), 3)
	testTupleField(t, "Nullable String", "Nullable(String)", func() ColumnCore { return NewString().Nullable() }, new("a"), nil, new(""))
	testTupleField(t, "Nullable String value", "Nullable(String)", func() ColumnCore { return NewString().Nullable() }, "a", "")
	testTupleField(t, "Nullable FixedString", "Nullable(FixedString(1))",
		func() ColumnCore { return NewFixedString(1).Nullable() }, new("a"), nil)
	testTupleField(t, "Nullable DateTime", "Nullable(DateTime)",
		func() ColumnCore { return NewDate[types.DateTime]().SetLocation(time.UTC).Nullable() }, &at, nil)
	testTupleField(t, "Nullable DateTime value", "Nullable(DateTime)",
		func() ColumnCore { return NewDate[types.DateTime]().SetLocation(time.UTC).Nullable() }, at)

	testTupleField(t, "LowCardinality", "LowCardinality(String)", func() ColumnCore { return NewString().LC() }, "a", "b", "a")
	testTupleField(t, "LowCardinality(Nullable)", "LowCardinality(Nullable(String))",
		func() ColumnCore { return NewString().LC().Nullable() }, new("a"), nil, new("a"))
	testTupleField(t, "LowCardinality(Nullable) value", "LowCardinality(Nullable(String))",
		func() ColumnCore { return NewString().LC().Nullable() }, "a", "b")

	testTupleField(t, "Array", "Array(Int64)", func() ColumnCore { return New[int64]().Array() }, []int64{1, 2}, nil, []int64{3})
	testTupleField(t, "Array2", "Array(Array(String))",
		func() ColumnCore { return NewString().Array().Array() }, [][]string{{"a"}, {"b", "c"}}, nil)
	testTupleField(t, "Array3", "Array(Array(Array(Int8)))",
		func() ColumnCore { return New[int8]().Array().Array().Array() }, [][][]int8{{{1}, {2, 3}}}, nil)
	testTupleField(t, "Array4", "Array(Array(Array(Array(Int8))))",
		func() ColumnCore { return NewArray(New[int8]().Array().Array().Array()) }, [][][][]int8{{{{1}, {2, 3}}}}, nil)
	testTupleField(t, "Array(Nullable)", "Array(Nullable(Int64))",
		func() ColumnCore { return New[int64]().Nullable().Array() }, []*int64{new(int64(1)), nil}, nil)
	testTupleField(t, "Array(Nullable) value", "Array(Nullable(Int64))",
		func() ColumnCore { return New[int64]().Nullable().Array() }, []int64{1, 2}, nil)
	testTupleField(t, "Array2(Nullable)", "Array(Array(Nullable(Int64)))",
		func() ColumnCore { return New[int64]().Nullable().Array().Array() }, [][]*int64{{new(int64(1)), nil}}, nil)
	testTupleField(t, "Array3(Nullable)", "Array(Array(Array(Nullable(Int64))))",
		func() ColumnCore { return New[int64]().Nullable().Array().Array().Array() }, [][][]*int64{{{new(int64(1)), nil}}}, nil)

	testTupleField(t, "Map", "Map(String, Int64)", func() ColumnCore { return NewMap(NewString(), New[int64]()) },
		map[string]int64{"a": 1, "b": 2}, map[string]int64{})
	testTupleField(t, "Map(Nullable)", "Map(String, Nullable(Int64))",
		func() ColumnCore { return NewMapNullable(NewString(), New[int64]().Nullable()) },
		map[string]*int64{"a": new(int64(1)), "b": nil}, map[string]*int64{})
	testTupleField(t, "Map(Nullable) value", "Map(String, Nullable(Int64))",
		func() ColumnCore { return NewMapNullable(NewString(), New[int64]().Nullable()) }, map[string]int64{"a": 1})

	testTupleField(t, "Variant", "Variant(Int64, String)", func() ColumnCore { return NewVariant(New[int64](), NewString()) },
		any(int64(1)), nil, "a")
	testTupleField(t, "Array(Variant)", "Array(Variant(Int64, String))",
		func() ColumnCore { return NewVariant(New[int64](), NewString()).Array() }, []any{int64(1), nil, "a"}, nil)
	testTupleField(t, "Dynamic", "Dynamic", func() ColumnCore { return NewDynamic() }, any(int64(1)), nil, "a")
	testTupleField(t, "JSON", "JSON", func() ColumnCore { return NewJSON() },
		any(map[string]any{"a": int64(1)}), any(map[string]any{"a": int64(1), "b": "x"}))

	testTupleField(t, "Point", "Point", func() ColumnCore { return NewPoint() }, types.Point{Col1: 1, Col2: 2}, types.Point{})
	testTupleField(t, "Polygon", "Polygon",
		func() ColumnCore { return NewPoint().Array().Array() }, [][]types.Point{{{Col1: 1, Col2: 2}}, nil})
	testTupleField(t, "Tuple1", "Tuple(String)", func() ColumnCore { return NewTuple1(NewString()) }, "a", "b")
	type pair types.Tuple2[string, int64]
	testTupleField(t, "Tuple2", "Tuple(String, Int64)",
		func() ColumnCore { return NewTuple2[pair](NewString(), New[int64]()) }, pair{"a", 1}, pair{"b", 2})
	testTupleField(t, "Tuple", "Tuple(String, Int64)",
		func() ColumnCore { return NewTuple(NewString(), New[int64]()) }, any([]any{"a", int64(1)}), any([]any{"b", int64(2)}))
	testTupleField(t, "ArrayBase", "Array(Int64)",
		func() ColumnCore { return NewArrayBase(New[int64]()) }, any([]any{int64(1), int64(2)}))
	testTupleField(t, "MapBase", "Map(String, Int64)",
		func() ColumnCore { return NewMapBase(NewString(), New[int64]()) }, any(map[any]any{"a": int64(1)}))
	type inner struct {
		Name *string
		IDs  []int64
		Any  any
	}
	newInner := func() *TupleOf[inner] {
		return NewTupleOf[inner](NewString().Nullable(), New[int64]().Array(), NewVariant(New[int64](), NewString()))
	}
	const innerType = "Tuple(Nullable(String), Array(Int64), Variant(Int64, String))"
	testTupleField(t, "TupleOf", innerType,
		func() ColumnCore { return newInner() }, inner{new("a"), []int64{1}, "x"}, inner{nil, nil, int64(2)})
	testTupleField(t, "Map(TupleOf)", "Map(String, "+innerType+")",
		func() ColumnCore { return NewMap(NewString(), newInner()) }, map[string]inner{"k": {new("a"), []int64{1}, "x"}})
	testTupleField(t, "Nested", "Array("+innerType+")", func() ColumnCore {
		return NewNestedOf[inner](NewString().Nullable(), New[int64]().Array(), NewVariant(New[int64](), NewString()))
	}, []inner{{new("a"), []int64{1}, "x"}, {}}, nil)
}

// An empty Tuple has one column of Nothing.
func TestTupleOfNothing(t *testing.T) {
	type empty struct{ Nothing NothingData }
	c := NewTupleOf[empty](NewNothing())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple()")}))
	require.NoError(t, c.ReadHeader(readerwriter.NewReader(bytes.NewReader([]byte("00"))), shared.EmptyServerInfo()))
	require.NoError(t, c.ReadRaw(2))
	assert.Equal(t, make([]empty, 2), c.Data())
	assert.Equal(t, empty{}, c.Row(1))
	// A field of no size at the end.
	type last struct {
		ID   int64
		Last NothingData
		Null *NothingData
	}
	l := NewTupleOf[last](New[int64](), NewNothing(), NewNothing().Nullable())
	require.NoError(t, l.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(Int64, Nothing, Nullable(Nothing))")}))
	data := []byte("\x05\x00\x00\x00\x00\x00\x00\x000\x010")
	require.NoError(t, l.ReadHeader(readerwriter.NewReader(bytes.NewReader(data)), shared.EmptyServerInfo()))
	require.NoError(t, l.ReadRaw(1))
	assert.Equal(t, []last{{ID: 5}}, l.Data())
}

// Fields that are not exported have no column: they are not written, and are
// zero when read, also in a slice with other values.
func TestTupleOfFieldsWithoutColumn(t *testing.T) {
	type Embedded struct{ A, B int8 }
	type row struct {
		_    [3]int8
		note string
		ID   int64
		Embedded
		_    struct{}
		skip *int
		Name string
	}
	newRow := func() *TupleOf[row] {
		return NewTupleOf[row](New[int64](), NewTupleOf[Embedded](New[int8](), New[int8]()), NewString())
	}
	src, got := newRow(), newRow()
	in := row{note: "x", ID: 1, Embedded: Embedded{2, 3}, skip: new(int), Name: "a"}
	src.AppendMulti(in, in)
	readBack(t, src, got, "Tuple(Int64, Tuple(Int8, Int8), String)")
	want := row{ID: 1, Embedded: Embedded{2, 3}, Name: "a"}
	require.Equal(t, []row{want, want}, got.Data())
	require.Equal(t, want, got.Row(1))
	require.Equal(t, []row{in, want, want}, got.Read([]row{in, in, in}[:1]))
}

func TestTupleOfMoreThanFive(t *testing.T) {
	type row struct {
		A int8
		B int64
		C int16
		D string
		E bool
		F float64
		G []string
		H uint8
	}
	newRow := func() *TupleOf[row] {
		return NewTupleOf[row](New[int8](), New[int64](), New[int16](), NewString(), New[bool](),
			New[float64](), NewString().Array(), New[uint8]())
	}
	src, got := newRow(), newRow()
	rows := []row{{1, 2, 3, "4", true, 5.5, []string{"6"}, 7}, {8, 9, 10, "11", false, 12.5, nil, 13}}
	src.AppendMulti(rows...)
	readBack(t, src, got, "Tuple(Int8, Int64, Int16, String, Bool, Float64, Array(String), UInt8)")
	require.Equal(t, rows, got.Data())
}

// A row that a column refuses adds nothing to any column.
func TestTupleOfRefusedRow(t *testing.T) {
	type inner struct {
		Name string
		Any  any
	}
	type row struct {
		ID    int64
		Tags  map[string]int8
		Inner inner
		Any   any
		Code  string
	}
	newRow := func() *TupleOf[row] {
		return NewTupleOf[row](
			New[int64](),
			NewMap(NewString(), New[int8]()),
			NewTupleOf[inner](NewString().LC(), NewVariant(New[int64](), NewString())),
			NewVariant(New[int64](), NewString()),
			NewFixedString(3),
		)
	}
	good := row{1, map[string]int8{"a": 1}, inner{"n", "s"}, int64(2), "abc"}
	bad := []row{
		{1, map[string]int8{"b": 1}, inner{"m", 1.5}, int64(2), "abc"},
		{1, map[string]int8{"b": 1}, inner{"m", "s"}, struct{}{}, "abc"},
	}
	requireRows := func(c *TupleOf[row], n int) {
		t.Helper()
		in := c.columns[2].(*TupleOf[inner])
		for _, col := range append(c.columns, in.columns...) {
			require.Equal(t, n, col.NumRow(), "%T", col)
		}
	}
	c := newRow()
	c.Append(good)
	for _, v := range bad {
		require.False(t, c.canAppend(v))
		require.False(t, c.canAppend(&v))
		require.Error(t, c.AppendAny(v))
		require.Error(t, c.AppendAny(&v))
		requireRows(c, 1)
	}
	require.ErrorContains(t, c.AppendAny(bad[0]), "could not append field Inner: could not append field Any: ")
	require.Error(t, c.AppendAny([]any{int64(1), map[string]int8{}, inner{}, int64(1), 5}))
	require.Error(t, c.AppendAny([]any{int64(1)}))
	require.Error(t, c.AppendAny((*row)(nil)))
	require.Error(t, c.AppendAny(5))
	requireRows(c, 1)
	require.NoError(t, c.ValidateInsert())
	require.NoError(t, c.AppendAny([]any{int64(1), map[string]int8{"a": 1}, inner{"n", "s"}, int64(2), "abc"}))
	requireRows(c, 2)
	got := newRow()
	readBack(t, c, got, "Tuple(Int64, Map(String, Int8), Tuple(LowCardinality(String), Variant(Int64, String)), "+
		"Variant(Int64, String), FixedString(3))")
	require.Equal(t, []row{good, good}, got.Data())

	// Append has no error to return: the insert fails, until a Reset.
	c.Append(bad[0])
	requireRows(c, 2)
	require.ErrorContains(t, c.ValidateInsert(), "field Inner")
	c.Append(good)
	require.Error(t, c.ValidateInsert())
	c.Reset()
	c.AppendMulti(good, good)
	require.NoError(t, c.ValidateInsert())
	requireRows(c, 2)
}

// A TupleOf is a member of a Variant, by its own struct.
func TestTupleOfInVariant(t *testing.T) {
	type user struct {
		ID   int64
		Name string
	}
	type code struct{ Code string }
	newVariant := func() *Variant {
		return NewVariant(
			New[int64](),
			NewTupleOf[user](New[int64](), NewString()),
			NewTupleOf[code](NewFixedString(2)),
		)
	}
	src, got := newVariant(), newVariant()
	for _, v := range []any{user{1, "a"}, int64(5), nil, &user{2, "b"}, code{"x"}, []any{int64(3), "c"}, []any{"yz"}} {
		require.NoError(t, src.AppendAny(v), "%v", v)
	}
	readBack(t, src, got, "Variant(Int64, Tuple(FixedString(2)), Tuple(Int64, String))")
	require.Equal(t, []any{user{1, "a"}, int64(5), nil, user{2, "b"}, code{"x\x00"}, user{3, "c"}, code{"yz"}}, got.Data())

	// A list has a value for each element.
	for _, v := range [][]any{{}, {int64(1), "a", "b"}, {"a", int64(1)}} {
		require.Error(t, src.AppendAny(v))
	}
	require.NoError(t, src.ValidateInsert())

	// A JSON column takes any struct, and is before a Tuple.
	v := NewVariant(NewJSON(), NewTupleOf[user](New[int64](), NewString()))
	require.NoError(t, v.AppendAny(user{1, "a"}))
	require.Equal(t, user{1, "a"}, v.Row(0))
}

func TestTupleOfScan(t *testing.T) {
	type user struct {
		ID   int64
		Name string
	}
	c := NewTupleOf[user](New[int64](), NewString())
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(id Int64, name String)")}))
	c.AppendMulti(user{1, "a"}, user{2, "b"})
	var u user
	require.NoError(t, c.ScanValue(1, reflect.ValueOf(&u)))
	assert.Equal(t, user{2, "b"}, u)
	require.Error(t, c.ScanValue(1, reflect.ValueOf(u)))
	m := map[string]any{}
	require.NoError(t, c.Scan(0, &m))
	assert.Equal(t, map[string]any{"id": int64(1), "name": "a"}, m)
	var other struct {
		Title string `db:"name"`
	}
	require.NoError(t, c.Scan(0, &other))
	assert.Equal(t, "a", other.Title)
	var users []user
	a := c.Array()
	a.AppendLen(2)
	require.NoError(t, a.Scan(0, &users))
	assert.Equal(t, []user{{1, "a"}, {2, "b"}}, users)
	assert.Equal(t, `{"id":"1","name":"a"}`, string(c.ToJSON(0, false, nil)))
}

func TestTupleOfRemoveAndDelete(t *testing.T) {
	type user struct {
		ID   int64
		Name *string
	}
	c := NewTupleOf[user](New[int64](), NewString().Nullable())
	rows := []user{{1, new("a")}, {2, nil}, {3, new("c")}, {4, new("d")}, {5, nil}}
	c.AppendMulti(rows...)
	c.Remove(4)
	c.Delete(0, 1)
	c.DeleteFunc(func(row int) bool { return row == 1 })
	assert.Equal(t, []user{rows[1], rows[3]}, c.Data())
	c.gather([]int{1, -1, 0})
	assert.Equal(t, []user{rows[3], {}, rows[1]}, c.Data())
}

// Row and Append of a struct without pointers to new values allocate nothing.
func TestTupleOfAllocs(t *testing.T) {
	type row struct {
		ID    int64
		Score float64
		Any   any
	}
	c := NewTupleOf[row](New[int64](), New[float64](), NewVariant(New[int64](), NewString()))
	c.SetWriteBufferSize(1000)
	c.columns[2].(*Variant).discriminatorsIndexPos = make([]int, 0, 1000)
	v := row{1, 2, nil}
	assert.Zero(t, testing.AllocsPerRun(100, func() { c.Append(v) }))
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		if c.Row(5) != v {
			t.Error("wrong row")
		}
	}))
}

// The pointers a TupleOf writes are seen by the garbage collector, also with
// rows on a stack that grows.
func TestTupleOfPointersAndGC(t *testing.T) {
	type row struct {
		ID   int64
		Name *string
		Tags []string
		Map  map[string]string
		Any  any
	}
	newRow := func() *TupleOf[row] {
		return NewTupleOf[row](New[int64](), NewString().Nullable(), NewString().Array(),
			NewMap(NewString(), NewString()), NewVariant(New[int64](), NewString()))
	}
	const n = 300
	src, got := newRow(), newRow()
	want := make([]row, n)
	for i := range want {
		s := fmt.Sprint("value ", i)
		want[i] = row{int64(i), &s, []string{s, s}, map[string]string{s: s}, s}
	}
	src.AppendMulti(want...)
	readBack(t, src, got, "Tuple(Int64, Nullable(String), Array(String), Map(String, String), Variant(Int64, String))")

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				runtime.GC()
			}
		}
	}()
	var data []row
	for range 5 {
		data = got.Read(data[:0])
		require.Equal(t, want, data)
		for i := range n {
			done := make(chan row)
			go func() { // a new stack
				v := got.Row(i)
				c := newRow()
				c.Append(v)
				done <- c.Row(0)
			}()
			if i%10 == 0 {
				require.Equal(t, want[i], <-done)
			} else {
				<-done
			}
		}
	}
	close(stop)
	<-stopped
}
