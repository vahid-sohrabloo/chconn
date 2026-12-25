package column

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type keepScanned struct{ got any }

func (k *keepScanned) Scan(v any) error {
	k.got = v
	return nil
}

// sameArrays appends rows to a column made from the name of a type and to the typed one,
// and checks that they do the same with them.
func sameArrays(t *testing.T, chType string, typed ColumnCore, field reflect.Type, rows ...any) {
	t.Helper()
	t.Run(chType, func(t *testing.T) {
		byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err)
		require.IsType(t, &nestedArray{}, byName)
		typed.SetType([]byte(chType))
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
				reflect.TypeOf(want), field, reflect.TypeFor[[]any](), reflect.TypeFor[[][]any](), reflect.TypeFor[int](),
			} {
				wantDest, gotDest := reflect.New(dest), reflect.New(dest)
				wantErr, gotErr := typed.Scan(row, wantDest.Interface()), byName.Scan(row, gotDest.Interface())
				assert.Equal(t, wantErr, gotErr, "Scan into %s", dest)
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
		}
	})
}

func TestNestedArrayIsLikeTyped(t *testing.T) {
	one, two := int64(1), int64(2)
	date := NewDate[types.DateTime]()
	date.SetLocation(time.UTC)
	at := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	sameArrays(t, "Array(Array(Int64))", New[int64]().Array().Array(), reflect.TypeFor[[][]int64](),
		[][]int64{{1, 2}, {}, {3}}, [][]int64{}, [][]int64(nil), [][]int64{nil}, []any{[]int64{4}, []any{int64(5)}})
	sameArrays(t, "Array(Array(Array(Int64)))", New[int64]().Array().Array().Array(), reflect.TypeFor[[][][]int64](),
		[][][]int64{{{1}, {}}, {}, nil, {{2, 3}}}, [][][]int64{}, []any{[][]int64{{4}}})
	sameArrays(t, "Array(Array(Nullable(Int64)))", New[int64]().Nullable().Array().Array(), reflect.TypeFor[[][]int64](),
		[][]*int64{{&one, nil}, {}, {&two}}, [][]int64{{1}, {2, 3}}, [][]*int64{}, [][]*int64{nil})
	sameArrays(t, "Array(Array(Nullable(Int64)))", New[int64]().Nullable().Array().Array(), reflect.TypeFor[[][]*int64](),
		[][]*int64{{&one, nil}, {}, {&two}}, [][]int64{{1}, {2, 3}})
	sameArrays(t, "Array(Array(Array(Nullable(Int64))))", New[int64]().Nullable().Array().Array().Array(), reflect.TypeFor[[][][]*int64](),
		[][][]*int64{{{&one, nil}, {}}, {}, {{&two}}}, [][][]int64{{{1}}})
	sameArrays(t, "Array(Array(String))", NewString().Array().Array(), reflect.TypeFor[[][]string](),
		[][]string{{"a", ""}, {"b"}}, [][]string{})
	sameArrays(t, "Array(Array(LowCardinality(Nullable(String))))", NewString().LC().Nullable().Array().Array(), reflect.TypeFor[[][]string](),
		[][]string{{"a", ""}, {"b"}}, [][]string{})
	sameArrays(t, "Array(Array(DateTime('UTC')))", date.Array().Array(), reflect.TypeFor[[][]time.Time](),
		[][]time.Time{{at}, {}})
	sameArrays(t, "Array(Array(FixedString(2)))", NewFixedString(2).Array().Array(), reflect.TypeFor[[][]string](),
		[][]string{{"ab", "cd"}, {}})
	sameArrays(t, "Array(Array(Dynamic))", NewDynamic().Array().Array(), reflect.TypeFor[[][]any](),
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

// allocsLikeTyped checks that rows of a column made from the name of a type take no more
// allocations than those of the typed one.
func allocsLikeTyped(t *testing.T, chType string, typed ColumnCore, value any) {
	t.Helper()
	byName, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	var allocs [2][4]float64
	for i, col := range []ColumnCore{typed, byName} {
		require.NoError(t, col.AppendAny(value))
		dest := reflect.New(reflect.TypeOf(col.RowAny(0))).Interface()
		for j, do := range []func(){
			func() { col.Reset(); _ = col.AppendAny(value) },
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
