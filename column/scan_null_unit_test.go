package column

import (
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// recordScanner is a sql.Scanner that keeps what it was given.
type recordScanner struct {
	calls int
	value any
}

func (s *recordScanner) Scan(v any) error {
	s.calls++
	s.value = v
	return nil
}

type scanNullCase struct {
	chType string
	value  any
	// null is what a NULL is in a plain *T.
	null any
}

var scanNullCases = []scanNullCase{
	{"Nullable(Bool)", true, false},
	{"Nullable(Int8)", int8(-5), int8(0)},
	{"Nullable(Int64)", int64(-5), int64(0)},
	{"Nullable(UInt64)", uint64(5), uint64(0)},
	{"Nullable(Float32)", float32(1.5), float32(0)},
	{"Nullable(Float64)", 1.5, 0.0},
	{"Nullable(UUID)", types.UUID{1}, types.UUID{}},
	{"Nullable(String)", "a value", ""},
	{"Nullable(FixedString(3))", "abc", ""},
	{"Nullable(Date)", time.Unix(86400, 0).UTC(), time.Time{}},
	{"Nullable(Date32)", time.Unix(86400, 0).UTC(), time.Time{}},
	{"Nullable(DateTime('UTC'))", time.Unix(5, 0).UTC(), time.Time{}},
	{"Nullable(DateTime64(3, 'UTC'))", time.Unix(5, 0).UTC(), time.Time{}},
	{"LowCardinality(Nullable(String))", "a value", ""},
	{"LowCardinality(Nullable(FixedString(3)))", "abc", ""},
	{"LowCardinality(Nullable(UInt64))", uint64(5), uint64(0)},
	{"LowCardinality(Nullable(DateTime('UTC')))", time.Unix(5, 0).UTC(), time.Time{}},
	{"Variant(String, UInt64)", "a value", ""},
	{"Variant(String, UInt64)", uint64(5), uint64(0)},
	{"Variant(DateTime('UTC'), UInt64)", time.Unix(5, 0).UTC(), time.Time{}},
	{"Dynamic", "a value", ""},
	{"Dynamic", int64(5), int64(0)},
}

// scanNullColumn reads back a block of c.value, NULL and c.value. A Nullable
// column has c.value below its NULL too, as the server sends for nullIf(x, y).
func scanNullColumn(t *testing.T, c scanNullCase) ColumnCore {
	t.Helper()
	k := kindsCase{chType: c.chType}
	values := []any{c.value, nil, c.value}
	masked := strings.HasPrefix(c.chType, "Nullable(")
	if masked {
		values[1] = c.value
	}
	prefix, data := columnData(t, kindsColumn(t, k, values))
	if masked {
		data[1] = 1
	}
	col, err := readKindsColumn(c.chType, ColumnHeader{}, 3, append(prefix, data...))
	require.NoError(t, err)
	return col
}

func requireSameValue(t *testing.T, want, got any) {
	t.Helper()
	if w, ok := want.(time.Time); ok {
		g, ok := got.(time.Time)
		require.True(t, ok, "%T", got)
		require.True(t, w.Equal(g), "want %s, got %s", w, g)
		return
	}
	require.Equal(t, want, got)
}

func TestScanNull(t *testing.T) {
	for _, c := range scanNullCases {
		t.Run(c.chType+" "+reflect.TypeOf(c.value).String(), func(t *testing.T) {
			col := scanNullColumn(t, c)
			appended := kindsColumn(t, kindsCase{chType: c.chType}, []any{c.value, nil, c.value})
			if strings.HasPrefix(c.chType, "LowCardinality(") {
				appended = col // its rows can only be read from a block
			}
			for name, col := range map[string]ColumnCore{"read": col, "appended": appended} {
				t.Run(name, func(t *testing.T) { testScanNull(t, c, col) })
			}
		})
	}
}

// testScanNull scans every row of col into the same destinations.
func testScanNull(t *testing.T, c scanNullCase, col ColumnCore) {
	typ := reflect.TypeOf(c.value)
	plain, pointer := reflect.New(typ), reflect.New(reflect.PointerTo(typ))
	var scanner recordScanner
	var iface any
	for row, null := range []bool{false, true, false} {
		want, wantPlain := c.value, c.value
		if null {
			want, wantPlain = nil, c.null
		}
		t.Run([]string{"value", "NULL", "value after NULL"}[row], func(t *testing.T) {
			t.Run("T", func(t *testing.T) {
				require.NoError(t, col.Scan(row, plain.Interface()))
				requireSameValue(t, wantPlain, plain.Elem().Interface())
			})
			t.Run("pointer", func(t *testing.T) {
				require.NoError(t, col.Scan(row, pointer.Interface()))
				require.Equal(t, null, pointer.Elem().IsNil())
				if !null {
					requireSameValue(t, want, pointer.Elem().Elem().Interface())
				}
			})
			t.Run("any", func(t *testing.T) {
				require.NoError(t, col.Scan(row, &iface))
				got := iface
				if p, ok := got.(*time.Time); ok && p != nil {
					got = *p // Nullable dates give a pointer
				}
				requireSameValue(t, want, got)
			})
			t.Run("Scanner", func(t *testing.T) {
				require.NoError(t, col.Scan(row, &scanner))
				require.Equal(t, row+1, scanner.calls)
				requireSameValue(t, want, scanner.value)
			})
			t.Run("sql.Null", func(t *testing.T) {
				var valid bool
				var got any
				switch typ.Kind() {
				case reflect.Array:
					t.Skip("not a type of database/sql")
				case reflect.Struct:
					d := sql.NullTime{Valid: null}
					require.NoError(t, col.Scan(row, &d))
					valid, got = d.Valid, d.Time
				case reflect.String:
					d := sql.NullString{Valid: null}
					require.NoError(t, col.Scan(row, &d))
					valid, got = d.Valid, d.String
				default:
					d := sql.NullString{Valid: null}
					require.NoError(t, col.Scan(row, &d))
					require.Equal(t, !null, d.Valid)
					return
				}
				require.Equal(t, !null, valid)
				if !null {
					requireSameValue(t, want, got)
				}
			})
			if typ.Kind() == reflect.String {
				t.Run("bytes", func(t *testing.T) {
					b := []byte("the row before")
					require.NoError(t, col.Scan(row, &b))
					require.Equal(t, wantPlain, string(b))
					require.Equal(t, null, b == nil)
				})
			}
		})
	}
}

func TestScanNullNothing(t *testing.T) {
	col := kindsColumn(t, kindsCase{chType: "Nullable(Nothing)"}, []any{nil})
	str, ptr, iface, null, scanner := "old", new("old"), any("old"), sql.NullString{Valid: true}, recordScanner{value: "old"}
	for _, dest := range []any{&str, &ptr, &iface, &null, &scanner} {
		require.NoError(t, col.Scan(0, dest))
	}
	assert.Empty(t, str)
	assert.Nil(t, ptr)
	assert.Nil(t, iface)
	assert.False(t, null.Valid)
	assert.Equal(t, recordScanner{calls: 1}, scanner)
	require.Error(t, col.Scan(0, "no pointer"))
	require.Error(t, col.Scan(0, (*string)(nil)))

	array := kindsColumn(t, kindsCase{chType: "Array(Nullable(Nothing))"}, []any{[]any{nil}})
	list := []any{"old"}
	require.NoError(t, array.Scan(0, &list))
	assert.Equal(t, []any{nil}, list)
}

// Arrays scan their elements one by one into a slice of another type.
func TestScanNullInArray(t *testing.T) {
	for _, chType := range []string{
		"Array(Nullable(String))", "Array(LowCardinality(Nullable(String)))", "Array(Variant(String, UInt64))", "Array(Dynamic)",
	} {
		t.Run(chType, func(t *testing.T) {
			var value any = []*string{new("a"), nil}
			if !strings.Contains(chType, "Nullable") {
				value = []any{"a", nil}
			}
			prefix, data := columnData(t, kindsColumn(t, kindsCase{chType: chType}, []any{value}))
			col, err := readKindsColumn(chType, ColumnHeader{}, 1, append(prefix, data...))
			require.NoError(t, err)

			var nulls []sql.NullString
			require.NoError(t, col.Scan(0, &nulls))
			assert.Equal(t, []sql.NullString{{String: "a", Valid: true}, {}}, nulls)
			var strs []string
			require.NoError(t, col.Scan(0, &strs))
			assert.Equal(t, []string{"a", ""}, strs)
			var ptrs []*string
			require.NoError(t, col.Scan(0, &ptrs))
			assert.Equal(t, []*string{new("a"), nil}, ptrs)
		})
	}

	nothing := NewNothing().Nullable().Array()
	nothing.AppendP([]*NothingData{nil, nil})
	ptrs := []*string{new("old")}
	require.NoError(t, nothing.Scan(0, &ptrs))
	assert.Equal(t, []*string{nil, nil}, ptrs)
}

func TestScanNullNilPointer(t *testing.T) {
	for _, chType := range []string{
		"Variant(String, UInt64)", "Dynamic", "Nullable(Nothing)", "Nullable(String)", "Nullable(UInt64)", "Nullable(FixedString(3))",
		"Nullable(DateTime('UTC'))", "LowCardinality(Nullable(String))", "LowCardinality(Nullable(UInt64))",
	} {
		col := kindsColumn(t, kindsCase{chType: chType}, []any{nil})
		require.Error(t, col.Scan(0, (*sql.NullString)(nil)), chType)
		if strings.HasPrefix(chType, "LowCardinality(") {
			require.Error(t, col.Scan(0, (*[]byte)(nil)), chType)
		}
	}
	shared := NewSharedVariant()
	shared.Append("\x00")
	require.Error(t, shared.Scan(0, (*sql.NullString)(nil)))
}

type namedString string

// A NULL is refused where a value is.
func TestScanNullOtherTypes(t *testing.T) {
	for _, c := range []struct {
		chType string
		value  any
		good   []any
		bad    []any
	}{
		{
			"Nullable(FixedString(3))", "abc",
			[]any{new(namedString("old")), new([]byte("old")), &[3]byte{1}, new(new(namedString("old"))), new(&[3]byte{1}), new(&sql.NullString{})},
			[]any{new(1.5), &[2]byte{1}, new(new(1.5)), new(&[2]byte{1})},
		},
		{
			"LowCardinality(Nullable(FixedString(3)))", "abc",
			[]any{new(namedString("old")), new([]byte("old")), &[3]byte{1}, new(new(namedString("old"))), new(&[3]byte{1}), new(&sql.NullString{})},
			[]any{new(1.5), &[2]byte{1}, new(new(1.5)), new(&[2]byte{1})},
		},
		{
			"LowCardinality(Nullable(UInt64))", uint64(5),
			[]any{new(uint64(1)), new(new(uint64(1))), new(&sql.NullInt64{})},
			[]any{new(1.5), new(new(1.5)), new([]byte("old"))},
		},
		{
			"LowCardinality(Nullable(DateTime('UTC')))", time.Unix(5, 0).UTC(),
			[]any{new(types.DateTime(1)), new(new(types.DateTime(1))), new(time.Unix(1, 0)), new(new(time.Unix(1, 0)))},
			[]any{new("old"), new(new("old"))},
		},
	} {
		t.Run(c.chType, func(t *testing.T) {
			col := scanNullColumn(t, scanNullCase{chType: c.chType, value: c.value})
			for _, dest := range c.good {
				require.NoError(t, col.Scan(0, dest), "%T", dest)
				require.NoError(t, col.Scan(1, dest), "%T", dest)
				require.True(t, reflect.ValueOf(dest).Elem().IsZero(), "%T", dest)
			}
			for _, dest := range c.bad {
				before := reflect.ValueOf(dest).Elem().Interface()
				require.Error(t, col.Scan(0, dest), "%T", dest)
				require.Error(t, col.Scan(1, dest), "%T", dest)
				require.Equal(t, before, reflect.ValueOf(dest).Elem().Interface())
			}
		})
	}
}

// noNullScanner is a sql.Scanner that refuses a NULL.
type noNullScanner struct{ value any }

func (s *noNullScanner) Scan(v any) error {
	if v == nil {
		return errors.New("no NULL")
	}
	s.value = v
	return nil
}

// A NULL sets a pointer to a sql.Scanner to nil and does not call the scanner.
func TestScanNullPointerToScanner(t *testing.T) {
	for _, chType := range []string{
		"Nullable(FixedString(3))", "LowCardinality(Nullable(FixedString(3)))", "LowCardinality(Nullable(String))",
	} {
		col := scanNullColumn(t, scanNullCase{chType: chType, value: "abc"})
		var dest *noNullScanner
		require.NoError(t, col.Scan(0, &dest), chType)
		require.Equal(t, &noNullScanner{value: "abc"}, dest, chType)
		require.NoError(t, col.Scan(1, &dest), chType)
		require.Nil(t, dest, chType)
		require.Error(t, col.Scan(1, &noNullScanner{}), chType)
	}
}

func TestScanNullNilPointerToDate(t *testing.T) {
	for _, chType := range []string{"Date", "Date32", "DateTime('UTC')", "DateTime64(3, 'UTC')"} {
		col := kindsColumn(t, kindsCase{chType: "Nullable(" + chType + ")"}, []any{nil})
		require.Error(t, col.Scan(0, (**time.Time)(nil)), chType)
	}
	require.Error(t, kindsColumn(t, kindsCase{chType: "Nullable(DateTime)"}, []any{nil}).Scan(0, (**types.DateTime)(nil)))
}

// A slice that is given without & cannot be set.
func TestScanArrayIntoSlice(t *testing.T) {
	nothing := NewNothing().Nullable().Array()
	nothing.AppendP([]*NothingData{nil})
	require.Error(t, nothing.Scan(0, []int{23}))
	for chType, value := range map[string]any{
		"Array(String)":                          []string{"a"},
		"Array(Nullable(String))":                []*string{nil},
		"Array(LowCardinality(String))":          []string{"a"},
		"Array(Array(String))":                   [][]string{{"a"}},
		"Array(Array(Nullable(String)))":         [][]*string{{nil}},
		"Array(Array(Array(String)))":            [][][]string{{{"a"}}},
		"Array(Array(Array(Nullable(String))))":  [][][]*string{{{nil}}},
		"Array(Tuple(String, Nullable(String)))": []any{[]any{"a", new("b")}},
	} {
		col := kindsColumn(t, kindsCase{chType: chType}, []any{value})
		for _, dest := range []any{[]string{"old"}, []any{"old"}, [][]string{{"old"}}, value} {
			require.Error(t, col.Scan(0, dest), "%s %T", chType, dest)
		}
	}
}
