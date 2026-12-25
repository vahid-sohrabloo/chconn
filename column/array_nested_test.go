package column

import (
	"bytes"
	"math"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type keepScanned struct{ got any }

func (k *keepScanned) Scan(v any) error {
	k.got = v
	return nil
}

// sameAsTyped appends rows to a column made from the name of a type and to the typed one,
// and checks that they do the same with them.
func sameAsTyped(t *testing.T, chType string, typed ColumnCore, field reflect.Type, rows ...any) {
	t.Helper()
	t.Run(chType, func(t *testing.T) {
		byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err)
		switch byName.(type) {
		case *nestedArray, *lowCardinalityAny, *lowCardinalityNullableAny:
		default:
			t.Fatalf("made a %T", byName)
		}
		typed.SetType([]byte(chType))
		for _, col := range []ColumnCore{typed, byName} {
			require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
		}
		assert.Equal(t, typed.chconnType(), byName.chconnType())

		other := []any{nil, 5, "a", []string{"a"}, [][]bool{{true}}, [][][]bool{{{true}}}}
		for _, v := range append(other, rows...) {
			assert.Equal(t, typed.appendsExactly(v), byName.appendsExactly(v), "appendsExactly %T %v", v, v)
			wantErr, gotErr := typed.AppendAny(v), byName.AppendAny(v)
			assert.Equal(t, wantErr == nil, gotErr == nil, "%T: %v, %v", v, wantErr, gotErr)
			require.Equal(t, typed.NumRow(), byName.NumRow(), "%T", v)
		}
		require.NoError(t, byName.ValidateInsert())
		wantField, gotField := typed.fieldAccessFor(typed, field), byName.fieldAccessFor(byName, field)
		for row := range typed.NumRow() {
			want := typed.RowAny(row)
			assert.Equal(t, want, byName.RowAny(row))
			assert.Equal(t, typed.ToJSON(row, false, nil), byName.ToJSON(row, false, nil))

			var wantAny, gotAny any
			require.NoError(t, typed.Scan(row, &wantAny))
			require.NoError(t, byName.Scan(row, &gotAny))
			assert.Equal(t, wantAny, gotAny)

			var wantScan, gotScan keepScanned
			require.NoError(t, typed.Scan(row, &wantScan))
			require.NoError(t, byName.Scan(row, &gotScan))
			assert.Equal(t, wantScan, gotScan)

			for _, dest := range []reflect.Type{
				reflect.TypeOf(want), field, reflect.PointerTo(field), reflect.TypeFor[*any](),
				reflect.TypeFor[[]any](), reflect.TypeFor[[][]any](), reflect.TypeFor[int](),
			} {
				wantDest, gotDest := reflect.New(dest), reflect.New(dest)
				wantErr, gotErr := typed.Scan(row, wantDest.Interface()), byName.Scan(row, gotDest.Interface())
				assert.Equal(t, wantErr == nil, gotErr == nil, "Scan into %s: %v, %v", dest, wantErr, gotErr)
				assert.Equal(t, wantDest.Interface(), gotDest.Interface(), "Scan into %s", dest)
			}

			wantDest, gotDest := reflect.New(field), reflect.New(field)
			wantField.read(wantDest.UnsafePointer(), row)
			gotField.read(gotDest.UnsafePointer(), row)
			assert.Equal(t, wantDest.Interface(), gotDest.Interface())
			require.NoError(t, gotField.add(gotDest.UnsafePointer(), false))
			if field == reflect.TypeOf(want) {
				assert.Equal(t, want, byName.RowAny(byName.NumRow()-1))
			}
			byName.Remove(typed.NumRow())
		}

		for i, change := range []func(c ColumnCore){
			func(ColumnCore) {},
			func(c ColumnCore) { c.Delete(0, 1) },
			func(c ColumnCore) { c.Remove(1) },
			func(c ColumnCore) { c.Reset(); _ = c.AppendAny(rows[0]) },
		} {
			change(typed)
			change(byName)
			var want, got bytes.Buffer
			_, wantErr := typed.WriteTo(&want)
			_, gotErr := byName.WriteTo(&got)
			assert.Equal(t, wantErr, gotErr)
			assert.Equal(t, want.Bytes(), got.Bytes(), "change %d", i)
		}
	})
}

func TestNestedArrayIsLikeTyped(t *testing.T) {
	one, two := int64(1), int64(2)
	date := NewDate[types.DateTime]()
	date.SetLocation(time.UTC)
	at := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	sameAsTyped(t, "Array(Array(Int64))", New[int64]().Array().Array(), reflect.TypeFor[[][]int64](),
		[][]int64{{1, 2}, {}, {3}}, [][]int64{}, [][]int64(nil), [][]int64{nil}, []any{[]int64{4}, []any{int64(5)}})
	sameAsTyped(t, "Array(Array(Array(Int64)))", New[int64]().Array().Array().Array(), reflect.TypeFor[[][][]int64](),
		[][][]int64{{{1}, {}}, {}, nil, {{2, 3}}}, [][][]int64{}, []any{[][]int64{{4}}})
	sameAsTyped(t, "Array(Array(Nullable(Int64)))", New[int64]().Nullable().Array().Array(), reflect.TypeFor[[][]int64](),
		[][]*int64{{&one, nil}, {}, {&two}}, [][]int64{{1}, {2, 3}}, [][]*int64{}, [][]*int64{nil})
	sameAsTyped(t, "Array(Array(Nullable(Int64)))", New[int64]().Nullable().Array().Array(), reflect.TypeFor[[][]*int64](),
		[][]*int64{{&one, nil}, {}, {&two}}, [][]int64{{1}, {2, 3}})
	sameAsTyped(t, "Array(Array(Array(Nullable(Int64))))", New[int64]().Nullable().Array().Array().Array(), reflect.TypeFor[[][][]*int64](),
		[][][]*int64{{{&one, nil}, {}}, {}, {{&two}}}, [][][]int64{{{1}}})
	sameAsTyped(t, "Array(Array(String))", NewString().Array().Array(), reflect.TypeFor[[][]string](),
		[][]string{{"a", ""}, {"b"}}, [][]string{})
	sameAsTyped(t, "Array(Array(LowCardinality(Nullable(String))))", NewString().LC().Nullable().Array().Array(),
		reflect.TypeFor[[][]string](),
		[][]string{{"a", ""}, {"b"}}, [][]string{})
	sameAsTyped(t, "Array(Array(DateTime('UTC')))", date.Array().Array(), reflect.TypeFor[[][]time.Time](),
		[][]time.Time{{at}, {}})
	sameAsTyped(t, "Array(Array(FixedString(2)))", NewFixedString(2).Array().Array(), reflect.TypeFor[[][]string](),
		[][]string{{"ab", "cd"}, {}})
	sameAsTyped(t, "Array(Array(Dynamic))", NewDynamic().Array().Array(), reflect.TypeFor[[][]any](),
		[][]any{{int64(1), "a"}, {}})
}

func TestNestedArrayRefusedValue(t *testing.T) {
	col, err := ColumnByType([]byte("Array(Array(Array(String)))"), 0, false, false, "UTC")
	require.NoError(t, err)
	assert.Equal(t, "Array(Array(Array(String)))", col.FullType())
	require.NoError(t, col.AppendAny([][][]string{{{"a"}}}))
	require.Error(t, col.AppendAny([]any{[][]string{{"b"}}, []any{[]string{"c"}, 5}}))
	require.NoError(t, col.ValidateInsert())
	require.Equal(t, 1, col.NumRow())
	require.NoError(t, col.AppendAny([][][]string{{{"d"}}}))
	assert.Equal(t, [][][]string{{{"d"}}}, col.RowAny(1))
}

func TestNestedArrayErrorsNameTheTypes(t *testing.T) {
	col, err := ColumnByType([]byte("Array(Array(Nullable(Int64)))"), 0, false, false, "UTC")
	require.NoError(t, err)
	assert.EqualError(t, col.AppendAny(7), "AppendAny error: expected [][]int64 or [][]*int64, got int")
	tuple := NewTupleOf[struct{ A []int64 }](col)
	assert.ErrorContains(t, tuple.ValidateInsert(), "[][]int64 or [][]*int64")
}

func TestLowCardinalityByTypeIsLikeTyped(t *testing.T) {
	one, two := int64(1), int64(2)
	at := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	date := func() *Date[types.DateTime] {
		d := NewDate[types.DateTime]()
		d.SetLocation(time.UTC)
		return d
	}
	sameAsTyped(t, "LowCardinality(Int64)", New[int64]().LC(), reflect.TypeFor[int64](),
		int64(1), int64(2), int64(1), int64(0))
	sameAsTyped(t, "LowCardinality(Float64)", New[float64]().LC(), reflect.TypeFor[float64](),
		0.0, math.Copysign(0, -1), math.Inf(1), 1.5, 1.5)
	sameAsTyped(t, "LowCardinality(DateTime('UTC'))", date().LC(), reflect.TypeFor[time.Time](),
		at, at.Add(time.Hour), at, at.Add(time.Nanosecond))
	sameAsTyped(t, "LowCardinality(Nullable(Int64))", New[int64]().LC().Nullable(), reflect.TypeFor[int64](),
		&one, nil, int64(0), &two, (*int64)(nil), int64(1))
	sameAsTyped(t, "LowCardinality(Nullable(Int64))", New[int64]().LC().Nullable(), reflect.TypeFor[*int64](),
		nil, &one, &two)
	sameAsTyped(t, "LowCardinality(Nullable(DateTime('UTC')))", date().LC().Nullable(), reflect.TypeFor[*time.Time](),
		at, nil, &at)
	sameAsTyped(t, "Array(LowCardinality(Int64))", New[int64]().LC().Array(), reflect.TypeFor[[]int64](),
		[]int64{1, 2, 1}, []int64{}, []int64(nil), []any{int64(3)})
	sameAsTyped(t, "Array(LowCardinality(Nullable(Int64)))", New[int64]().LC().Nullable().Array(), reflect.TypeFor[[]*int64](),
		[]*int64{&one, nil}, []int64{1, 0}, []*int64{})
	sameAsTyped(t, "Array(Array(LowCardinality(Int64)))", New[int64]().LC().Array().Array(), reflect.TypeFor[[][]int64](),
		[][]int64{{1, 2}, {}}, [][]int64{})
}

func TestByTypeDecimalIsLikeTyped(t *testing.T) {
	type dec = types.Decimal32
	one := dec(123)
	column := func() *Base[dec] { return New[dec]() }
	sameAsTyped(t, "Array(Array(Decimal(9, 2)))", column().Array().Array(), reflect.TypeFor[[][]dec](),
		[][]dec{{1, 2}, {}}, [][]dec{})
	sameAsTyped(t, "Array(Array(Nullable(Decimal(9, 2))))", column().Nullable().Array().Array(), reflect.TypeFor[[][]*dec](),
		[][]*dec{{&one, nil}, {}})
	sameAsTyped(t, "LowCardinality(Decimal(9, 2))", column().LC(), reflect.TypeFor[dec](), one, dec(5), 1.5)
	sameAsTyped(t, "LowCardinality(Nullable(Decimal(9, 2)))", column().LC().Nullable(), reflect.TypeFor[dec](), one, nil)
	sameAsTyped(t, "Array(LowCardinality(Decimal(9, 2)))", column().LC().Array(), reflect.TypeFor[[]dec](),
		[]dec{1, 2, 1}, []dec{})
	sameAsTyped(t, "Array(LowCardinality(Nullable(Decimal(9, 2))))", column().LC().Nullable().Array(), reflect.TypeFor[[]*dec](),
		[]*dec{&one, nil}, []*dec{})
	sameAsTyped(t, "Array(Array(LowCardinality(Decimal(9, 2))))", column().LC().Array().Array(), reflect.TypeFor[[][]dec](),
		[][]dec{{1, 2}, {}})
}

func TestVariantTimeInLowCardinalityByType(t *testing.T) {
	at := time.Date(2020, 1, 2, 12, 34, 56, 0, time.UTC)
	for _, member := range []string{"DateTime('UTC')", "Nullable(DateTime('UTC'))"} {
		date, err := ColumnByType([]byte("Date"), 0, false, false, "UTC")
		require.NoError(t, err)
		lc, err := ColumnByType([]byte("LowCardinality("+member+")"), 0, false, false, "UTC")
		require.NoError(t, err)
		col := NewVariant(date, lc)
		require.NoError(t, col.AppendAny(at))
		assert.Equal(t, 0, date.NumRow(), member)
		assert.Equal(t, 1, lc.NumRow(), member)
	}
}

func TestLowCardinalityByTypeRowBelowNull(t *testing.T) {
	typed := NewDate[types.DateTime]()
	typed.SetLocation(time.UTC)
	chType := "LowCardinality(Nullable(DateTime('UTC')))"
	byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	var got [2]time.Time
	for i, col := range []ColumnCore{typed.LC().Nullable(), byName} {
		col.SetType([]byte(chType))
		require.NoError(t, col.AppendAny(nil))
		col.fieldAccessFor(col, reflect.TypeFor[time.Time]()).read(unsafe.Pointer(&got[i]), 0)
		require.Error(t, col.Scan(0, (*any)(nil)))
	}
	assert.Equal(t, got[0], got[1])
}

func TestLowCardinalityByTypeNaN(t *testing.T) {
	col, err := ColumnByType([]byte("LowCardinality(Float64)"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny(math.NaN()))
	require.NoError(t, col.AppendAny(1.5))
	require.Error(t, col.AppendAny([]int{1}))
	require.Error(t, col.AppendAny(nil))
	assert.Equal(t, 2, col.NumRow())
	assert.True(t, math.IsNaN(col.RowAny(0).(float64)))
	assert.Equal(t, 1.5, col.RowAny(1))
}

// allocsLikeTyped checks that rows of a column made from the name of a type take no more
// allocations than those of the typed one. A LowCardinality made from a name also has one
// for each new value of its dictionary, which is not in this.
func allocsLikeTyped(t *testing.T, chType string, typed ColumnCore, value any) {
	t.Helper()
	byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	var allocs [2][4]float64
	for i, col := range []ColumnCore{typed, byName} {
		require.NoError(t, col.AppendAny(value))
		dest := reflect.New(reflect.TypeOf(col.RowAny(0))).Interface()
		for j, do := range []func(){
			func() { _ = col.AppendAny(value) },
			func() { _ = col.RowAny(0) },
			func() { _ = col.Scan(0, dest) },
			func() { _ = col.canAppend(value) },
		} {
			allocs[i][j] = testing.AllocsPerRun(100, do)
		}
	}
	for j, op := range []string{"AppendAny", "RowAny", "Scan", "canAppend"} {
		assert.LessOrEqual(t, allocs[1][j], allocs[0][j], "%s of %s", op, chType)
	}
}

func TestNestedArrayAllocs(t *testing.T) {
	x, y := int64(1000), int64(2000)
	allocsLikeTyped(t, "Array(Array(Int64))", New[int64]().Array().Array(), [][]int64{{x, y}, {x}, {y}})
	allocsLikeTyped(t, "Array(Array(Array(Int64)))", New[int64]().Array().Array().Array(), [][][]int64{{{x, y}, {x}}, {{y}}})
	allocsLikeTyped(t, "Array(Array(Nullable(Int64)))", New[int64]().Nullable().Array().Array(), [][]*int64{{&x, nil}, {&y}})
	allocsLikeTyped(t, "LowCardinality(Int64)", New[int64]().LC(), x)
	allocsLikeTyped(t, "LowCardinality(Nullable(Int64))", New[int64]().LC().Nullable(), &x)
	allocsLikeTyped(t, "Array(LowCardinality(Int64))", New[int64]().LC().Array(), []int64{x, y, x})
	allocsLikeTyped(t, "Array(LowCardinality(Nullable(Int64)))", New[int64]().LC().Nullable().Array(), []*int64{&x, nil, &y})
	allocsLikeTyped(t, "Array(Array(LowCardinality(Int64)))", New[int64]().LC().Array().Array(), [][]int64{{x, y}, {x}})
	allocsLikeTyped(t, "Array(Array(String))", NewString().Array().Array(), [][]string{{"a", "b"}, {"c"}})
}

func TestNestedArrayRefusedItem(t *testing.T) {
	col, err := ColumnByType([]byte("Array(Array(Array(Dynamic)))"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny([][][]any{{{"a"}}}))
	require.Error(t, col.AppendAny([][][]any{{{"b"}, {"c", make(chan int)}}}))
	require.Equal(t, 1, col.NumRow())
	require.NoError(t, col.ValidateInsert(), "the refused row leaves no error")
	require.NoError(t, col.AppendAny([][][]any{{{"d"}}}))
	assert.Equal(t, [][][]any{{{"d"}}}, col.RowAny(1))
}

func TestNestedArrayRowBelowNull(t *testing.T) {
	const chType = "Array(Array(Nullable(FixedString(2))))"
	type row struct{ A [][]string }
	byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	for _, col := range []ColumnCore{NewFixedString(2).Nullable().Array().Array(), byName} {
		require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
		ab := "ab"
		require.NoError(t, col.AppendAny([][]*string{{&ab, nil}}))
		tuple := NewTupleOf[row](col)
		assert.Equal(t, row{[][]string{{"ab", "\x00\x00"}}}, tuple.Row(0), "%T", col)
		var got row
		require.NoError(t, tuple.Scan(0, &got))
		assert.Equal(t, row{[][]string{{"ab", ""}}}, got, "%T", col)
	}
}

// nilScanner can scan into nil.
type nilScanner struct{}

func (*nilScanner) Scan(any) error { return nil }

func TestNestedArrayScanNil(t *testing.T) {
	col, err := ColumnByType([]byte("Array(Array(Int64))"), 0, false, false, "UTC")
	require.NoError(t, err)
	require.NoError(t, col.AppendAny([][]int64{{1}}))
	for _, dest := range []any{nil, (*[][]int64)(nil), (*any)(nil), (*[]any)(nil), (*int)(nil)} {
		var scanErr error
		assert.NotPanics(t, func() { scanErr = col.Scan(0, dest) }, "%T", dest)
		assert.ErrorAs(t, scanErr, &ErrScanType{}, "%T", dest)
	}
	assert.NoError(t, col.Scan(0, (*nilScanner)(nil)))
}

func TestLowCardinalityByTypeNilPointers(t *testing.T) {
	const chType = "Array(LowCardinality(Nullable(DateTime('UTC'))))"
	col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	for n := range 3 { // go test -race checks that a pointer is not read as a time
		require.NoError(t, col.AppendAny(make([]*time.Time, n)))
		assert.Len(t, col.RowAny(n), n)
	}

	for _, member := range []ColumnCore{New[int64]().LC().Nullable(), nil} {
		if member == nil {
			member, err = ColumnByType([]byte("LowCardinality(Nullable(Int64))"), 0, false, false, "UTC")
			require.NoError(t, err)
		}
		assert.False(t, member.canAppend((*any)(nil)), "%T", member)
		assert.True(t, member.canAppend((*int64)(nil)), "%T", member)
	}
}

func TestLowCardinalityByTypeFieldOfAny(t *testing.T) {
	for _, chType := range []string{"LowCardinality(Int64)", "LowCardinality(Nullable(Int64))"} {
		col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err)
		assert.ErrorContains(t, NewTupleOf[struct{ V any }](col).ValidateInsert(), "field V is interface {}", chType)
		assert.ErrorContains(t, NewTupleOf[struct{ V *any }](col).ValidateInsert(), "field V is *interface {}", chType)
	}
}
