package column

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type setupUser struct {
	ID   int64
	Name string
}

// newBrokenUser returns a TupleOf with a column that does not fit.
func newBrokenUser() *TupleOf[setupUser] {
	return NewTupleOf[setupUser](New[int64](), New[int32]())
}

const brokenUserErr = "column.NewTupleOf[column.setupUser]: field Name is string, " +
	"but its column *column.Base[int32] has values of type int32"

// testBroken checks that all uses of a column that was made wrong are safe and
// return want.
func testBroken[T any](t *testing.T, want string, columns ...ColumnCore) {
	t.Helper()
	t.Run(want, func(t *testing.T) {
		c := NewTupleOf[T](columns...)
		var zero T
		requireErrs := func() {
			t.Helper()
			require.EqualError(t, c.AppendErr(), want)
			require.EqualError(t, c.ValidateInsert(), want)
			require.EqualError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(Int64, String)")}), want)
			require.EqualError(t, c.AppendAny(zero), want)
			require.EqualError(t, c.AppendAny(&zero), want)
			require.EqualError(t, c.AppendAny([]any{int64(1), "a"}), want)
			require.EqualError(t, c.AppendAny(nil), want)
			require.EqualError(t, c.Scan(0, &zero), want)
			require.EqualError(t, c.ScanValue(0, reflect.ValueOf(&zero)), want)
			require.EqualError(t, c.ReadHeader(readerwriter.NewReader(&bytes.Buffer{}), shared.EmptyServerInfo()), want)
			require.EqualError(t, c.ReadRaw(1), want)
		}
		requireErrs()
		c.SetWriteBufferSize(4)
		c.Append(zero)
		c.AppendMulti(zero, zero, zero)
		require.Equal(t, 4, c.NumRow())
		require.Equal(t, make([]T, 4), c.Data())
		require.Equal(t, make([]T, 5), c.Read(make([]T, 1, 9)))
		require.Equal(t, zero, c.Row(3))
		require.Equal(t, any(zero), c.RowAny(3))
		c.ToJSON(0, false, nil)
		c.HeaderWriter(readerwriter.NewWriter())
		c.writeBinaryDataTo(readerwriter.NewWriter())
		_, err := c.appendRowBinary(nil, 0)
		require.NoError(t, err)
		_, err = c.WriteTo(&bytes.Buffer{})
		require.NoError(t, err)
		require.NotEmpty(t, c.FullType())
		require.NotEmpty(t, c.structType())
		require.NotEmpty(t, c.chconnType())
		c.Remove(3)
		c.Delete(0, 1)
		c.DeleteFunc(func(row int) bool { return row == 0 })
		require.Equal(t, 1, c.NumRow())
		requireErrs()
		c.Reset()
		require.Zero(t, c.NumRow())
		require.Empty(t, c.Data())
		requireErrs()
	})
}

func TestTupleOfSetupError(t *testing.T) {
	type noFields struct {
		id int64
		B  string `db:"-"`
	}
	_ = noFields{}.id
	type pointers struct {
		A *string
		B map[string]*int
		C any
	}
	const user = "column.NewTupleOf[column.setupUser]: "
	testBroken[int64](t, "column.NewTupleOf[int64]: int64 is not a struct", New[int64]())
	testBroken[string](t, "column.NewTupleOf[string]: string is not a struct")
	testBroken[*setupUser](t, "column.NewTupleOf[*column.setupUser]: *column.setupUser is not a struct", New[int64](), NewString())
	testBroken[struct{}](t, "column.NewTupleOf[struct {}]: struct {} has no fields for columns")
	testBroken[noFields](t, "column.NewTupleOf[column.noFields]: column.noFields has no fields for columns", New[int64]())
	testBroken[setupUser](t, user+"column.setupUser has 2 fields for columns (ID, Name), but the number of columns is 1", New[int64]())
	testBroken[setupUser](t, user+"column.setupUser has 2 fields for columns (ID, Name), but the number of columns is 0")
	testBroken[setupUser](t, brokenUserErr, New[int64](), New[int32]())
	testBroken[setupUser](t, user+"field ID is int64, but its column *column.BaseNullable[uint8] has values of type uint8 or *uint8; "+
		"field Name is string, but its column *column.ArrayBase has values of type any", New[uint8]().Nullable(), NewArrayBase(New[int8]()))
	testBroken[setupUser](t, user+"the column of field ID is nil; the column of field Name is nil", nil, (*String)(nil))
	testBroken[struct{ A int64 }](t, "column.NewTupleOf[struct { A int64 }]: the column of field A is nil", NewTuple1[int64](nil))
	testBroken[setupUser](t, user+"the column of field ID is nil; the column of field Name is nil",
		NewTuple1(NewTuple1[int64](nil)), (*Tuple1[string])(nil))
	testBroken[struct{ A []any }](t, "column.NewTupleOf[struct { A []interface {} }]: the column of field A is nil",
		NewArrayBase(NewTuple(New[int64](), nil)))
	s, n := NewString(), New[int64]()
	testBroken[struct{ A, B string }](t, "column.NewTupleOf[struct { A string; B string }]: fields A and B have the same column", s, s)
	testBroken[struct{ A, B, C int64 }](t, "column.NewTupleOf[struct { A int64; B int64; C int64 }]: "+
		"fields A and C have the same column", n, New[int64](), NewTuple1(n))
	testBroken[pointers](t, "column.NewTupleOf[column.pointers]: "+
		"field A is *string, but its column *column.Base[int64] has values of type int64; "+
		"field B is map[string]*int, but its column *column.Base[int64] has values of type int64; "+
		"field C is interface {}, but its column *column.Base[int64] has values of type int64",
		New[int64](), New[int64](), New[int64]())
}

// A column that is inside of two fields would get two values for each row.
func TestTupleOfSameColumnInside(t *testing.T) {
	n, s := New[int64](), NewString()
	numbers := NewLC(n)
	type row struct{ A, B any }
	for name, columns := range map[string][2]ColumnCore{
		"TupleOf":         {n, NewTupleOf[struct{ A int64 }](n)},
		"both":            {NewTupleOf[struct{ A int64 }](n), NewTuple1(n).Array()},
		"Tuple":           {NewTuple(NewString(), n), n},
		"Array":           {n, n.Array()},
		"Array3":          {n.Array().Array().Array(), n},
		"Map key":         {n, NewMap(n, NewString())},
		"Map value":       {NewMap(NewString(), n), n},
		"MapNullable":     {NewMapNullable(NewString(), n.Nullable()), n},
		"Variant":         {n, NewVariant(NewString(), n)},
		"Dynamic":         {NewDynamic(NewString(), n), n},
		"Nullable":        {n, n.Nullable()},
		"Nullables":       {n.Nullable(), n.Nullable().Array()},
		"LowCardinality":  {n, numbers},
		"LowCardinality2": {numbers.Array(), NewLCNullable(n)},
		"String":          {s, s.Nullable()},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, NewTupleOf[row](columns[0], columns[1]).AppendErr(), "fields A and B have the same column")
		})
	}
	date, fixed, nothing := NewDate[types.Date](), NewFixedString(2), NewNothing()
	for _, columns := range [][2]ColumnCore{{date, date.Nullable()}, {fixed, fixed.Nullable()}, {nothing, NewNothingNullable(nothing)}} {
		require.ErrorContains(t, NewTupleOf[row](columns[0], columns[1]).AppendErr(), "fields A and B have the same column")
	}
}

// A column that is twice inside of one field gets two values for each row too.
func TestTupleOfColumnTwiceInField(t *testing.T) {
	n, s := New[int64](), NewString()
	type row struct {
		A int64
		B any
	}
	for name, col := range map[string]ColumnCore{
		"Tuple":       NewTuple(s, s),
		"Tuple1":      NewTuple(NewTuple1(s), s),
		"Tuple2":      NewTuple2[types.Tuple2[int64, int64]](n, n),
		"TupleOf":     NewTuple(n, NewTupleOf[struct{ A int64 }](n)),
		"Map":         NewMap(s, s),
		"MapNullable": NewMapNullable(s, s.Nullable()),
		"Array":       NewTuple(n.Array(), n),
		"Variant":     NewVariant(n, NewArrayBase(n)),
		"Dynamic":     NewDynamic(n, n.Array()),
		"Nullable":    NewTuple(n, n.Nullable()),
		"LC":          NewTuple(s.LC(), s),
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, NewTupleOf[row](New[int64](), col).AppendErr(), "the column of field B has the same column twice")
		})
	}
}

// No column has one inside twice by itself.
func TestTupleOfColumnsOnce(t *testing.T) {
	str := NewString
	num := func() *Base[int64] { return New[int64]() }
	date := func() *Date[types.DateTime] { return NewDate[types.DateTime]() }
	for name, col := range map[string]ColumnCore{
		"Base": num(), "Base Nullable": num().Nullable(), "Base LC": num().LC(), "Base LC Nullable": num().LC().Nullable(),
		"String": str(), "String Nullable": str().Nullable(), "String LC": str().LC(), "String LC Nullable": str().LC().Nullable(),
		"String Array": str().Array(), "String Array3": str().Array().Array().Array(),
		"Nullable Array3": str().Nullable().Array().Array().Array(), "LC Nullable Array": str().LC().Nullable().Array(),
		"StringBase": NewStringBase[string](), "StringBase Nullable": NewStringBase[string]().Nullable(),
		"Date": date(), "Date Nullable": date().Nullable(), "Date LC": date().LC(),
		"FixedString": NewFixedString(2), "FixedString Nullable": NewFixedString(2).Nullable(), "FixedString LC": NewFixedString(2).LC(),
		"Nothing": NewNothing(), "Nothing Nullable": NewNothing().Nullable(),
		"ArrayBase": NewArrayBase(str()), "Nested": NewNested(str(), str()), "NestedOf": NewNestedOf[setupUser](num(), str()),
		"MapBase": NewMapBase(str(), str()), "Map": NewMap(str(), str()), "MapNullable": NewMapNullable(str(), str().Nullable()),
		"Variant": NewVariant(num(), str(), str().Array()), "Variant Array": NewVariant(num(), str()).Array(),
		"SharedVariant": NewSharedVariant(), "Dynamic": NewDynamic(), "Dynamic types": NewDynamic(num(), str()),
		"Dynamic shared": NewDynamic(num(), NewSharedVariant()), "Dynamic Array": NewDynamic().Array(),
		"JSON": NewJSON(), "JSON Array": NewJSON().Array(), "Point": NewPoint(), "Ring": NewPoint().Array(),
		"Tuple": NewTuple(str(), str()), "Tuple1": NewTuple1(str()), "Tuple1 twice": NewTuple1(NewTuple1(str())),
		"Tuple2": NewTuple2[types.Tuple2[string, string]](str(), str()), "TupleOf": NewTupleOf[setupUser](num(), str()),
		"broken": newBrokenUser(),
	} {
		_, twice := firstField(map[ColumnCore]int{}, columnsIn(col), 0)
		require.False(t, twice, name)
	}
}

// The error comes out of every column a TupleOf can be in, and not one that
// the rows do not match.
func TestTupleOfSetupErrorInside(t *testing.T) {
	type outer struct {
		N    int8
		User setupUser
	}
	type outer3 struct {
		N    int8
		User []setupUser
	}
	type two struct {
		Col1 int8
		Col2 setupUser
	}
	const userType = "Tuple(Int64, String)"
	u := setupUser{1, "a"}
	for name, tt := range map[string]struct {
		col    ColumnCore
		chType string
		add    any
	}{
		"Nested":    {NewNestedOf[setupUser](New[int64](), New[int32]()), "Nested(id Int64, name String)", []setupUser{u}},
		"Array":     {newBrokenUser().Array(), "Array(" + userType + ")", []setupUser{u}},
		"Array2":    {newBrokenUser().Array().Array(), "Array(Array(" + userType + "))", [][]setupUser{{u}}},
		"ArrayBase": {NewArrayBase(newBrokenUser()), "Array(" + userType + ")", []any{u}},
		"Map":       {NewMap(NewString(), newBrokenUser()), "Map(String, " + userType + ")", map[string]setupUser{"a": u}},
		"Map key":   {NewMap(newBrokenUser(), NewString()), "Map(" + userType + ", String)", map[setupUser]string{u: "a"}},
		"MapBase":   {NewMapBase(NewString(), newBrokenUser()), "Map(String, " + userType + ")", map[string]any{"a": u}},
		"Variant":   {NewVariant(New[int64](), newBrokenUser(), NewString()), "Variant(Int64, String, " + userType + ")", u},
		"Dynamic":   {NewDynamic(New[int64](), newBrokenUser()), "Dynamic", u},
		"Tuple":     {NewTuple(New[int8](), newBrokenUser()), "Tuple(Int8, " + userType + ")", []any{int8(1), u}},
		"Tuple2":    {NewTuple2[two](New[int8](), newBrokenUser()), "Tuple(Int8, " + userType + ")", two{1, u}},
		"TupleOf":   {NewTupleOf[outer](New[int8](), newBrokenUser()), "Tuple(Int8, " + userType + ")", outer{1, u}},
		"TupleOfArray": {
			NewTupleOf[outer3](New[int8](), newBrokenUser().Array()),
			"Tuple(Int8, Array(" + userType + "))", outer3{1, []setupUser{u}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			header := ColumnHeader{ChType: []byte(tt.chType)}
			check := func() {
				t.Helper()
				require.ErrorContains(t, tt.col.ValidateInsert(), brokenUserErr)
				if name != "Dynamic" { // its header names no types
					require.ErrorContains(t, tt.col.SetColumnHeader(header), brokenUserErr)
				}
			}
			check()
			// Array, Map and Tuple2 use Append for a value of their own type.
			if err := tt.col.AppendAny(tt.add); err != nil {
				require.ErrorContains(t, err, brokenUserErr)
			}
			check()
			// Append has no error to return.
			if add := reflect.ValueOf(tt.col).MethodByName("Append"); add.IsValid() && add.Type().In(0) == reflect.TypeOf(tt.add) {
				add.Call([]reflect.Value{reflect.ValueOf(tt.add)})
				check()
			}
			tt.col.Reset()
			check()
		})
	}
}

type orderAB struct{ A, B string }

const orderErr = `: element 1 is "b", but field 1 of column.orderAB is A and field 2 is B; put the fields and columns in the server's order`

func newOrderAB() *TupleOf[orderAB] { return NewTupleOf[orderAB](NewString(), NewString()) }

func TestTupleOfNames(t *testing.T) {
	type tagged struct {
		First  string `db:"user_name"`
		Skip   int    `db:"-"`
		Second string `db:""`
	}
	type same struct {
		UserID string
		User   string `db:"user_id"`
		Name   string
	}
	newTagged := func() ColumnCore { return NewTupleOf[tagged](NewString(), NewString()) }
	newSame := func() ColumnCore { return NewTupleOf[same](NewString(), NewString(), NewString()) }
	type ids struct{ UserID, User_ID string } //nolint:revive // the names differ in _ only
	newIDs := func() ColumnCore { return NewTupleOf[ids](NewString(), NewString()) }
	type twiceNamed struct {
		First  string `db:"name"`
		Second string `db:"name"`
	}
	type quoted struct {
		A string `db:"a,b"`
		B string `db:"c,d"`
	}
	newQuoted := func() ColumnCore { return NewTupleOf[quoted](NewString(), NewString()) }
	newTwice := func() ColumnCore { return NewTupleOf[twiceNamed](NewString(), NewString()) }
	newAB := func() ColumnCore { return newOrderAB() }
	for _, tt := range []struct {
		col    ColumnCore
		chType string
		err    string
	}{
		{newAB(), "Tuple(String, String)", ""},
		{newAB(), "Tuple(a String, b String)", ""},
		{newAB(), "Tuple(_A String, B_ String)", ""},
		{newAB(), "Tuple(x String, y String)", ""},
		{newAB(), "Tuple(x String, b String)", ""},
		{newAB(), "Tuple(a String, A String)", `elements 1 "a" and 2 "A" can both be field 1 (A) of column.orderAB`},
		{newAB(), "Tuple(A String, a String)", `elements 1 "A" and 2 "a" can both be field 1 (A) of column.orderAB`},
		{newAB(), "Tuple(B String, b String)", "column.orderAB"},
		{newTwice(), "Tuple(name String, other String)", `element 1 "name" can be field 1 (name) or 2 (name) of column.twiceNamed`},
		{newTwice(), "Tuple(other String, name String)", `element 2 "name" can be field 1 (name) or 2 (name) of column.twiceNamed`},
		{newTwice(), "Tuple(x String, y String)", ""},
		{newAB(), "Tuple(a String, _a String)", `elements 1 "a" and 2 "_a" can both be field 1 (A) of column.orderAB`},
		{newAB(), "Tuple(b String, a String)", "tuple t" + orderErr},
		{newAB(), "Tuple(`b` String, x String)", "tuple t" + orderErr},
		{newAB(), "Tuple(x String, a String)", `tuple t: element 2 is "a", but field 2 of column.orderAB is B and field 1 is A; ` +
			"put the fields and columns in the server's order"},
		{newAB(), "Tuple(b Int8, a String)", "tuple t" + orderErr},
		{newAB(), "Tuple(a Int8, b String)", "does not match the expected ClickHouse type"},
		{newAB(), "Tuple(b String, a String, c String)", "columns number for t"},
		{newAB(), "String", "does not match the expected ClickHouse type"},
		{newTagged(), "Tuple(UserName String, second String)", ""},
		{newTagged(), "Tuple(skip String, first String)", ""},
		{newQuoted(), "Tuple(`a,b` String, `c,d` String)", ""},
		{newQuoted(), "Tuple(`c,d` String, `a,b` String)", `element 1 is "c,d", but field 1 of column.quoted is a,b and field 2 is c,d`},
		{newTagged(), "Tuple(second String, user_name String)",
			`element 1 is "second", but field 1 of column.tagged is user_name and field 2 is Second`},
		{newIDs(), "Tuple(UserID String, User_ID String)", ""},
		{newIDs(), "Tuple(x String, User_ID String)", ""},
		{newIDs(), "Tuple(User_ID String, UserID String)",
			`element 1 is "User_ID", but field 1 of column.ids is UserID and field 2 is User_ID`},
		{newIDs(), "Tuple(User_ID String, x String)", `element 1 is "User_ID", but field 1 of column.ids is UserID`},
		{newIDs(), "Tuple(UserID String, user_id String)", ""}, // UserID is taken
		{newIDs(), "Tuple(user_id String, x String)", `element 1 "user_id" can be field 1 (UserID) or 2 (User_ID) of column.ids`},
		{newSame(), "Tuple(name2 String, user_id String, x String)", ""},
		{newSame(), "Tuple(name2 String, userid String, x String)", `element 2 "userid" can be field 1 (UserID) or 2 (user_id) of column.same`},
		{newSame(), "Tuple(UserID String, name String, x String)",
			`element 2 is "name", but field 2 of column.same is user_id and field 3 is Name`},
	} {
		t.Run(tt.chType, func(t *testing.T) {
			for range 2 { // the type is the same the second time
				err := tt.col.SetColumnHeader(ColumnHeader{Name: []byte("t"), ChType: []byte(tt.chType)})
				if tt.err == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tt.err)
				}
			}
		})
	}

	// The error is that of the last type.
	c := newAB()
	require.Error(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(b String, a String)")}))
	require.NotContains(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("String")}).Error(), "element")
	require.NoError(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(a String, b String)")}))
	require.Error(t, c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(b String, a String)")}))

	// A field left out by its tag is not written, and is zero when read.
	src := NewTupleOf[tagged](NewString(), NewString())
	src.Append(tagged{"x", 3, "y"})
	dst := NewTupleOf[tagged](NewString(), NewString())
	readBack(t, src, dst, "Tuple(user_name String, second String)")
	assert.Equal(t, []tagged{{"x", 0, "y"}}, dst.Read([]tagged{{Skip: 1}}[:0]))
}

func TestTupleOfNamesInside(t *testing.T) {
	type outer struct {
		N  int8
		AB orderAB
	}
	const swapped = "Tuple(b String, a String)"
	for name, tt := range map[string]struct {
		col    ColumnCore
		chType string
	}{
		"Nested":   {NewNestedOf[orderAB](NewString(), NewString()), "Nested(b String, a String)"},
		"Array":    {newOrderAB().Array().Array(), "Array(Array(" + swapped + "))"},
		"Map":      {NewMap(NewString(), newOrderAB()), "Map(String, " + swapped + ")"},
		"Map key":  {NewMap(newOrderAB(), NewString()), "Map(" + swapped + ", String)"},
		"Variant":  {NewVariant(newOrderAB(), New[int64]()), "Variant(Int64, " + swapped + ")"},
		"Tuple":    {NewTuple(New[int8](), newOrderAB()), "Tuple(Int8, " + swapped + ")"},
		"TupleOf":  {NewTupleOf[outer](New[int8](), newOrderAB()), "Tuple(n Int8, ab " + swapped + ")"},
		"TupleOf2": {NewTupleOf[outer](New[int8](), newOrderAB()).Array(), "Array(Tuple(n Int8, ab " + swapped + "))"},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, tt.col.SetColumnHeader(ColumnHeader{ChType: []byte(tt.chType)}), orderErr)
		})
	}

	// What is wrong with the column itself comes first.
	type brokenOuter struct {
		N    int8
		User setupUser
	}
	c := NewTupleOf[brokenOuter](New[int8](), newBrokenUser())
	err := c.SetColumnHeader(ColumnHeader{ChType: []byte("Tuple(user Int8, n Tuple(Int64, String))")})
	require.ErrorContains(t, err, brokenUserErr)
}

// Elem keeps the check of the names, and the error of a T that does not fit.
func TestTupleOfElem(t *testing.T) {
	type names struct{ First, Last string }
	c := NewTupleOf[names](NewString(), NewString())
	require.Same(t, c, c.Elem(0))
	for level := range 5 {
		of := func(tuple string) ColumnHeader {
			return ColumnHeader{ChType: []byte(strings.Repeat("Array(", level) + tuple + strings.Repeat(")", level))}
		}
		elem := NewTupleOf[names](NewString(), NewString()).Elem(level)
		require.NoError(t, elem.SetColumnHeader(of("Tuple(first String, last String)")))
		require.ErrorContains(t, elem.SetColumnHeader(of("Tuple(last String, first String)")), `element 1 is "last"`)
		require.EqualError(t, newBrokenUser().Elem(level).SetColumnHeader(of("Tuple(Int64, String)")), brokenUserErr)
		require.ErrorContains(t, newBrokenUser().Elem(level).ValidateInsert(), brokenUserErr)
	}
}
