package column

import (
	"cmp"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func byType(t *testing.T, chType string, arrayLevel int, nullable, lc bool) ColumnCore {
	t.Helper()
	col, err := ColumnByType([]byte(chType), arrayLevel, nullable, lc, "UTC")
	require.NoError(t, err, chType)
	return col
}

// dynamicNames returns the names in the header d writes.
func dynamicNames(t *testing.T, d *Dynamic) []string {
	t.Helper()
	w := readerwriter.NewWriter()
	d.HeaderWriter(w)
	r := readerwriter.NewReader(w.Output())
	_, err := r.Uint64()
	require.NoError(t, err)
	n, err := r.Uvarint()
	require.NoError(t, err)
	names := make([]string, n)
	for i := range names {
		names[i], err = r.String()
		require.NoError(t, err)
	}
	return names
}

// A column made by hand has the name it makes itself, whatever its Type is.
func TestMemberNamesOfColumns(t *testing.T) {
	columns := []struct {
		name string
		make func() ColumnCore
	}{
		{"UInt8", func() ColumnCore { return New[uint8]() }},
		{"String", func() ColumnCore { return NewString() }},
		{"Array(String)", func() ColumnCore { return NewString().Array() }},
		{"Tuple(Float64, Float64)", func() ColumnCore { return NewPoint() }},
		{
			"Array(Tuple(Float64, Float64))",
			func() ColumnCore { return NewPoint().Array() },
		},
		{"Map(String, Int64)", func() ColumnCore { return NewMap(NewString(), New[int64]()) }},
		{"Array(UInt8)", func() ColumnCore { return byType(t, "UInt8", 1, false, false) }},
		{"Nullable(UInt8)", func() ColumnCore { return byType(t, "UInt8", 0, true, false) }},
		{
			"Array(LowCardinality(Nullable(String)))",
			func() ColumnCore { return NewString().LowCardinality().Nullable().Array() },
		},
		{"LowCardinality(String)", func() ColumnCore { return byType(t, "String", 0, false, true) }},
		{
			"Array(LowCardinality(UInt8))",
			func() ColumnCore { return byType(t, "UInt8", 1, false, true) },
		},
		{
			"Tuple(UInt8, String)",
			func() ColumnCore { return byType(t, "Tuple(UInt8,String)", 0, false, false) },
		},
		{
			"Tuple(UInt8, UInt16)",
			func() ColumnCore { return byType(t, "Tuple(UInt8, UInt16)", 0, false, false) },
		},
	}
	for i, a := range columns {
		assert.Equal(t, []string{a.name}, dynamicNames(t, NewDynamic(a.make())))
		for j, b := range columns {
			if i == j {
				continue
			}
			names := []string{a.name, b.name}
			slices.Sort(names)
			first := a.make()
			v := NewVariant(first, b.make())
			assert.Equal(t, slices.Index(names, a.name), int(first.getLocationInParent()), names)
			assert.Equal(t, names, dynamicNames(t, NewDynamic(a.make(), b.make())))
			chType := "Variant(" + strings.Join(names, ", ") + ")"
			require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}), names)
			assert.Equal(t, chType, v.FullType())
		}
	}
	for _, chType := range []string{"Tuple(UInt8, String)", "Tuple(UInt8,String)"} {
		c := NewDynamic(byType(t, "Tuple(UInt8, String)", 0, false, false), byType(t, chType, 0, false, false))
		assert.EqualError(t, c.ValidateInsert(), "column.NewDynamic: two columns have the type Tuple(UInt8, String)")
	}
}

// The names in the text of a type are put in the server's form.
func TestMemberNamesOfVariantType(t *testing.T) {
	for text, want := range map[string]string{
		"Variant(Tuple(UInt8,UInt16),Tuple(UInt8,String),Point)":           "Variant(Point, Tuple(UInt8, String), Tuple(UInt8, UInt16))",
		"Variant(UInt8, Ring, String, Array(Date))":                        "Variant(Array(Date), Ring, String, UInt8)",
		"Variant(String,Enum8('a,b' = 1,'c\\',d' = 2))":                    "Variant(Enum8('a,b' = 1, 'c\\',d' = 2), String)",
		"Variant(Tuple(`x,y` UInt8,b Point), Nested(a UInt8,b Ring))":      "Variant(Nested(a UInt8, b Ring), Tuple(`x,y` UInt8, b Point))",
		"Variant(Array(Variant(UInt8, Date)), Array(Variant(Int8, UUID)))": "Variant(Array(Variant(Date, UInt8)), Array(Variant(Int8, UUID)))",
		"Variant(Enum8('a' = 1, 'b' = -2), Enum8('b' = 1, 'a' = -2))":      "Variant(Enum8('a' = -2, 'b' = 1), Enum8('b' = -2, 'a' = 1))",
		"Variant(Tuple(`a)\\`(` Enum8(')' = 2, '= 9' = 1)), Date)":         "Variant(Date, Tuple(`a)\\`(` Enum8('= 9' = 1, ')' = 2)))",
		"Variant(Nested(a UInt8), Map(UInt8, String))":                     "Variant(Map(UInt8, String), Nested(a UInt8))",
		"Variant(Tuple(Enum8('='=1), Date), Tuple(Enum8('=' = 2), Bool))":  "Variant(Tuple(Enum8('=' = 1), Date), Tuple(Enum8('=' = 2), Bool))",
		"Variant(Tuple(`z` String), Tuple(a UInt8))":                       "Variant(Tuple(a UInt8), Tuple(z String))",
		"Variant(Tuple(a UInt8), Tuple(`table` UInt8, `1` Int8))":          "Variant(Tuple(`table` UInt8, `1` Int8), Tuple(a UInt8))",
	} {
		assert.Equal(t, want, byType(t, text, 0, false, false).FullType())
		v := byType(t, text, 0, false, false)
		require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(want)}), want)
		d := NewDynamic(byType(t, text, 0, false, false))
		assert.Equal(t, []string{want}, dynamicNames(t, d))
	}
}

// readDynamic returns a Dynamic read with members of these types, and no rows.
func readDynamic(t *testing.T, names ...string) *Dynamic {
	t.Helper()
	w := readerwriter.NewWriter()
	w.Uint64(2)
	w.Uvarint(uint64(len(names)))
	for _, name := range names {
		w.String(name)
	}
	w.Write(make([]byte, 64)) // the header of the Variant, and of a JSON in it
	d := NewDynamic()
	require.NoError(t, d.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	require.NoError(t, d.ReadHeader(readerwriter.NewReader(w.Output()), &shared.ServerInfo{Timezone: "UTC"}))
	require.NoError(t, d.ReadRaw(0))
	return d
}

// A Dynamic that was read is written with the names it was read with, and a
// value appended goes to the column of its own type first.
func TestDynamicKeepsReadNames(t *testing.T) {
	const aggregate = "SimpleAggregateFunction(anyLast, String)"
	read := func(names ...string) *Dynamic { return readDynamic(t, names...) }
	names := []string{"Array(Point)", "Nested(a UInt8, b String)", "Point", "Ring", aggregate, "String"}
	d := read(names...)
	assert.Equal(t, names, dynamicNames(t, d))
	require.NoError(t, d.AppendAny("x"))
	require.NoError(t, d.AppendAny(int64(1)))
	assert.Equal(t, slices.Insert(slices.Clone(names), 1, "Int64"), dynamicNames(t, d))
	assert.Equal(t, []any{"x", int64(1)}, d.Data())
	col, _ := d.variant.RowPos(0)
	assert.Equal(t, "String", d.variant.memberName(int(col)))
	_, err := d.WriteTo(io.Discard)
	require.NoError(t, err)

	d = read(aggregate)
	require.NoError(t, d.AppendAny("x"))
	assert.Equal(t, []string{aggregate, "String"}, dynamicNames(t, d))

	const inArray = "Array(" + aggregate + ")"
	d = read(inArray)
	require.NoError(t, d.AppendAny([]string{"x"}))
	assert.Equal(t, []string{inArray, "Array(String)"}, dynamicNames(t, d))

	names = names[:0]
	for i := 1; i < maxDynamicTypes; i++ {
		names = append(names, fmt.Sprintf("FixedString(%d)", i))
	}
	d = read(append(names, aggregate)...)
	require.NoError(t, d.AppendAny("x"), "with no place for a String")
	assert.Equal(t, []any{"x"}, d.Data())

	d = read(append(names, "SimpleAggregateFunction(sum, UInt64)")...)
	require.NoError(t, d.AppendAny(uint64(1)), "with no place for a UInt64")
	require.NoError(t, d.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
	assert.Equal(t, []any{uint64(1)}, d.Data())
	d = read(append(names, inArray)...)
	require.NoError(t, d.AppendAny([]string{"x"}), "with no place for an Array")
	assert.Equal(t, []any{[]string{"x"}}, d.Data())
}

// Members with names are in the order of these.
func TestVariantNamedMembers(t *testing.T) {
	const chType = "Variant(a UInt8, b String)"
	v := byType(t, chType, 0, false, false)
	require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	assert.Equal(t, []string{chType}, dynamicNames(t, NewDynamic(v)))

	header := []byte(chType)
	require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: header}))
	for i := range header {
		header[i] = 'x'
	}
	assert.Equal(t, []string{"a UInt8", "b String"}, []string{v.(*Variant).memberName(0), v.(*Variant).memberName(1)})

	v = byType(t, "Variant(UInt8, String)", 0, false, false)
	const named = "Variant(a String, b UInt8)"
	require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(named)}))
	assert.Equal(t, named, v.FullType())
}

// The names stay when the buffer of the header is used again.
func TestVariantNamesAreCopied(t *testing.T) {
	const chType = "Variant(Point, String)"
	v := byType(t, "Variant(Ring, String)", 0, false, false)
	require.Error(t, v.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}))
	v = byType(t, chType, 0, false, false)
	header := []byte("Variant(Tuple(Float64, Float64), String)")
	require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: header}))
	clear(header)
	assert.Equal(t, "Variant(Tuple(Float64, Float64), String)", v.FullType())
}

// What was read goes back to a server of the same order as it is. For another,
// members go as shared values, and a Variant in one is refused.
func TestDynamicReadForServer(t *testing.T) {
	servers := map[string]*shared.ServerInfo{
		"24.8": {MajorVersion: 24, MinorVersion: 8}, "25.8": {MajorVersion: 25, MinorVersion: 8},
		"26.3": {MajorVersion: 26, MinorVersion: 3}, "26.8": {MajorVersion: 26, MinorVersion: 8}, "file": nil,
	}
	const asIs, asShared, refused = "as is", "as shared", "refused"
	for _, tc := range []struct {
		names []string
		want  map[string]string // others are as is
	}{
		{[]string{"Tuple(a UInt8)", "Tuple(from UInt8)"}, map[string]string{"26.8": asShared, "file": asShared}},
		{[]string{"Tuple(`from` UInt8)", "Tuple(a UInt8)"}, map[string]string{
			"24.8": asShared, "25.8": asShared, "26.3": asShared, "file": asShared,
		}},
		{[]string{"JSON(a UInt8)", "JSON(skip UInt8)"}, map[string]string{
			"25.8": asShared, "26.3": asShared, "26.8": asShared, "file": asShared,
		}},
		{[]string{"Int8", "Tuple(from UInt8)"}, nil},
		{[]string{"Array(Variant(Tuple(a UInt8), Tuple(from UInt8)))"}, map[string]string{"26.8": refused}},
		{[]string{"Array(Variant(Tuple(`select` UInt8), Tuple(a UInt8)))"}, map[string]string{"24.8": refused, "25.8": refused}},
		// The Variant has no order as a shared value, so the other member goes as one.
		{[]string{"Tuple(a UInt8)", "Tuple(from Array(Variant(Tuple(`select` UInt8), Tuple(a UInt8))))"}, map[string]string{
			"24.8": refused, "25.8": refused, "26.8": asShared, "file": asShared,
		}},
		{[]string{"JSON(a UInt8)", "JSON(skip UInt8)", "Tuple(Array(Variant(Tuple(a UInt8), Tuple(select UInt8))))"}, map[string]string{
			"25.8": asShared, "26.3": refused, "26.8": refused, "file": asShared,
		}},
	} {
		for name, server := range servers {
			d := readDynamic(t, tc.names...)
			require.NoError(t, d.ValidateInsert())
			w := readerwriter.NewWriter()
			w.Server = server
			d.HeaderWriter(w)
			_, err := d.WriteTo(io.Discard)
			got := asIs
			if err != nil {
				got = refused
				require.ErrorContains(t, err, "server "+name+" orders")
			} else if len(d.asShared) > 0 {
				got = asShared
			}
			want := cmp.Or(tc.want[name], asIs)
			assert.Equal(t, want, got, "%v for %s", tc.names, name)
		}
	}
}

// A file has the rows of the members its header names, whatever the version the
// block is from.
func TestDynamicReadToFile(t *testing.T) {
	w := readerwriter.NewWriter()
	w.Uint64(1)
	w.Uvarint(3)
	w.Uvarint(3)
	w.String("JSON(a UInt8)")
	w.String("JSON(skip UInt8)") // as 24.8 writes it
	w.String("Tuple(Array(Variant(Tuple(a UInt8), Tuple(select UInt8))))")
	w.Uint64(0) // the Variant of the members
	for range 2 {
		w.Uint64(jsonObjectV1SerializationVersion)
		w.Uvarint(0) // max_dynamic_paths
		w.Uvarint(0) // paths
	}
	w.Uint64(0)                  // the Variant in the Tuple
	w.Write([]byte{0, 1, 3, 11}) // discriminators, a
	w.Uint64(0)
	w.Uint8(22) // skip
	w.Uint64(0)
	w.Uint64(1) // one element
	w.Write([]byte{0, 33})

	read := func(data io.Reader) *Dynamic {
		d := NewDynamic()
		require.NoError(t, d.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}))
		require.NoError(t, d.ReadHeader(readerwriter.NewReader(data), &shared.ServerInfo{Timezone: "UTC"}))
		require.NoError(t, d.ReadRaw(3))
		return d
	}
	d := read(w.Output())
	file := readerwriter.NewWriter()
	d.HeaderWriter(file)
	_, err := d.WriteTo(file.Output())
	require.NoError(t, err)
	again := read(file.Output())
	for row, want := range []string{`{"a":11}`, `{"skip":22}`, `[[{"a":33}]]`} {
		assert.Equal(t, want, string(d.ToJSON(row, false, nil)))
		assert.Equal(t, want, string(again.ToJSON(row, false, nil)))
	}
}

// The members of a Variant made by hand follow the order of the header, also when
// one has no name yet, or another than the server's.
func TestVariantFollowsHeader(t *testing.T) {
	field := func(name string, value ColumnCore) ColumnCore {
		value.SetName([]byte(name))
		return NewTuple(value)
	}
	uint8s := func(name string) ColumnCore { return field(name, New[uint8]()) }
	for _, tc := range []struct {
		types   string // in the order of 25.8
		columns []ColumnCore
		want    []int // where each of columns goes
	}{
		{"Tuple(a UInt8), Tuple(select UInt8)", []ColumnCore{uint8s("a"), uint8s("select")}, []int{0, 1}},
		{
			"DateTime, Tuple(a UInt8), Tuple(select UInt8)",
			[]ColumnCore{NewDate[types.DateTime](), uint8s("a"), uint8s("select")},
			[]int{0, 1, 2},
		},
		{
			"DateTime, Point, Tuple(a UInt8), Tuple(select UInt8)",
			[]ColumnCore{NewPoint(), uint8s("select"), uint8s("a"), NewDate[types.DateTime]()},
			[]int{1, 3, 2, 0},
		},
		// Two that no name fits.
		{
			"Tuple(a Enum8('x' = 1)), Tuple(select Enum8('x' = 1))",
			[]ColumnCore{field("select", New[int8]()), field("a", New[int8]())},
			[]int{1, 0},
		},
		// One name for two: they are as given.
		{
			"Enum8('x' = 1), Int8, Tuple(a UInt8), Tuple(select UInt8)",
			[]ColumnCore{New[int8](), New[int8](), uint8s("select"), uint8s("a")},
			[]int{0, 1, 3, 2},
		},
	} {
		v := NewVariant(tc.columns...)
		row := make(map[ColumnCore]int)
		for i := range tc.columns { // a row for each member
			row[v.columns[i]] = i
			v.AppendDiscriminators(uint8(i))
		}
		require.NoError(t, v.SetColumnHeader(ColumnHeader{ChType: []byte("Variant(" + tc.types + ")")}), tc.types)
		for i, want := range tc.want {
			assert.Equal(t, want, slices.Index(v.columns, tc.columns[i]), "%s: column %d", tc.types, i)
			assert.Equal(t, uint8(want), v.discriminators.Row(row[tc.columns[i]]), "%s: column %d", tc.types, i)
		}
	}
}
