package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnsGenerate_AllTypes(t *testing.T) {
	tmpDir := t.TempDir()
	outFile := filepath.Join(tmpDir, "all_types_model_columns_gen.go")

	err := generateColumns("testdata/all_types_model.go", outFile, false)
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)

	testSnapshot(t, "testdata/all_types_model_columns_gen.go.golden", string(got))
}

func TestColumnsGenerate_AllTypesWithIter(t *testing.T) {
	tmpDir := t.TempDir()
	outFile := filepath.Join(tmpDir, "all_types_model_columns_gen.go")

	err := generateColumns("testdata/all_types_model.go", outFile, true)
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)

	testSnapshot(t, "testdata/all_types_model_columns_iter_gen.go.golden", string(got))
}

func TestColumnsGenerate_Tuple(t *testing.T) {
	tmpDir := t.TempDir()
	outFile := filepath.Join(tmpDir, "tuple_model_columns_gen.go")

	err := generateColumns("testdata/tuple_model.go", outFile, false)
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)

	testSnapshot(t, "testdata/tuple_model_columns_gen.go.golden", string(got))
}

// A func of the package that has the name of a predeclared type is the func.
func TestColumnsGenerate_ConvFuncNamedAsType(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	require.NoError(t, generateColumns("testdata/shadow/model.go", outFile, false))

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	content := string(got)
	for _, want := range []string{
		"column.New[int64]()", "t.Len.Append(int32(m.Len))",
		"column.New[uint64]()", "t.Cents.Append(int16(m.Cents))",
	} {
		require.Contains(t, content, want)
	}
	// Read cannot invert a func, so it sets neither field.
	require.NotContains(t, content, ".Row(row)")
}

func TestColumnsGenerate_SkipsUntaggedFields(t *testing.T) {
	tmpDir := t.TempDir()
	outFile := filepath.Join(tmpDir, "out.go")

	err := generateColumns("testdata/all_types_model.go", outFile, false)
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	content := string(got)

	require.NotContains(t, content, "IgnoredNoTag")
	require.NotContains(t, content, "IgnoredNoDb")
	require.NotContains(t, content, "IgnoredDbDash")
	require.NotContains(t, content, "IgnoredNoChtype")
	require.NotContains(t, content, "IgnoredPrivate")
	require.NotContains(t, content, "ColTuple")
	require.NotContains(t, content, "ColNested")
}

func TestColumnsGenerate_Errors(t *testing.T) {
	cases := []struct {
		file    string
		wantErr string
	}{
		{"top_bad.go", "TopBad.Bad: incompatible"},
		{"array4_nullable.go", `Array4Nullable.V: unsupported: "Array(Array(Array(Array(Nullable(Int8)))))" has more than three levels`},
		{"sub_bad.go", "SubBad.T: BadElem.X: incompatible"},
		{"sub_missing.go", `SubMissing.T: OneElem.X: db name "x" is not in chtype`},
		{"sub_type_mismatch.go", `SubTypeMismatch.T: OneElem.X: chtype "String" does not match "Int8" in "Tuple(x Int8)"`},
		{"sub_order.go", `SubOrder.T: TwoElem fields are in order [a b], chtype "Tuple(b Int8, a String)" needs [b a]`},
		{"sub_extra.go", `SubExtra.T: chtype "Tuple(x String, z Int8)" element "z" has no field in OneElem`},
		{"conv_unknown.go", "ConvUnknown.V: chconv: no package-level func noSuchFunc"},
		{"conv_multi.go", "ConvMulti.V: chconv: multiResult must take 1 argument and return exactly one value"},
		{"conv_arg_type.go", "ConvArgType.V: chconv: takesInt64 takes int64, field is int32"},
		{"named_pointer.go", "NamedPointer.V: incompatible"},
		{"conv_mismatch.go", "ConvMismatch.V: chconv: toString returns string: incompatible"},
		{"conv_no_method.go", "ConvNoMethod.V: chconv: int8 has no method Nope"},
		{"conv_type.go", "ConvType.V: chconv: string does not convert to int32"},
		{"conv_type_one_way.go", "ConvTypeOneWay.V: chconv: string does not convert back to int32"},
		{"embedded.go", "Embedded: embedded field OneElem cannot be a column"},
		{"multi_name.go", "MultiName: fields A, B share one tag"},
		{"dup_db.go", `DupDB.B: db name "a" is already used by A`},
		{"sub_dup.go", `SubDup.T: DupElem.Y: db name "x" is used by another field`},
		{"arrlen_not_array.go", "ArrLenNotArray.V: charrlen needs an Array column, not *column.String"},
		{"arrlen_bad.go", `ArrLenBad.V: charrlen "0" is not a positive integer`},
		{"arrlen_empty.go", "ArrLenEmpty.V: charrlen needs an Array column, not *column.String"},
		{"arrlen_empty_array.go", `ArrLenEmptyArray.V: charrlen "" is not a positive integer`},
		{"name_invalid.go", `NameInvalid: chgen:name "1Cols" cannot name a type`},
		{"name_blank.go", `NameBlank: chgen:name "_" cannot name a type`},
		{"name_init.go", `NameInit: chgen:name "init" cannot name a type`},
		{"unresolved_conv.go", "UnresolvedConv.V: type Missing does not resolve: "},
		{"unresolved_under.go", "UnresolvedUnder.V: type BadUnder does not resolve: "},
		{"name_taken.go", "NameTaken: Taken is already declared at "},
		{"name_ctor_taken.go", "NameCtorTaken: NewCtorTaken is already declared at "},
		{"name_predeclared.go", "NamePredeclared: string is a predeclared identifier"},
		{"name_self.go", "NameSelf: chgen:name cannot be the row struct's own name"},
		{"name_dup.go", "NameDupB: columns struct SharedColumns is already generated for NameDupA"},
		{"row_invalid.go", `RowInvalid: chgen:row "1Row" cannot name a type`},
		{"row_missing.go", "RowMissing: chgen:row NoSuchRow is not a type in the package"},
		{"row_not_struct.go", "RowNotStruct: chgen:row RowNotStructType is not a struct"},
		{"row_no_field.go", "RowNoField.B: chgen:row RowNoFieldType has no field B"},
		{"row_field_type.go", "RowFieldType.A: chgen:row RowFieldTypeOther.A is int16, not int8"},
		{"row_generic.go", "RowGeneric: chgen:row RowGenericType is generic"},
		{"row_foreign.go", "RowForeign.wall: chgen:row RowForeignType has no field wall"},
		{"row_no_columns.go", "RowNoColumns: chgen:row needs a struct with columns"},
		{"row_shadow.go", "RowShadow: chgen:row row is a name the generated code uses"},
		{"row_blank.go", "_.A: chgen:row RowBlankType.A is int16, not int8"},
		{"map_tuple_size.go", `MapTupleSize.V: map value: incompatible: ThreeScore has 2 exported fields without db:"-", ` +
			`"Tuple(String, Float32, Int8)" has 3 elements`},
		{"map_tuple_scalar.go", `MapTupleScalar.V: map value: incompatible: string for "Tuple(String, Float32)" is not a struct`},
		{"map_tuple_key.go", `MapTupleKey.V: map key: "Tuple(Int8)" is not supported`},
		{"map_tuple_key_tuple.go", `MapTupleKeyTuple.V: map key: "Tuple(Int8)" is not supported`},
		{"map_tuple_enum.go", `MapTupleEnum.V: map value: EnumScore.Kind: incompatible: ` +
			`Go type "**int8" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"enum_width.go", `EnumWidth.V: incompatible: Go type "[]Wide" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"enum_map.go", `EnumMap.V: incompatible: Go type "map[string]**int8" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"enum_map_key.go", `EnumMapKey.V: incompatible: Go type "map[string]int8" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"map_tuple_enum_key.go", `MapTupleEnumKey.V: incompatible: ` +
			`Go type "map[int16]EnumKeyScore" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"map_tuple_enum_map.go", `MapTupleEnumMap.V: map value: EnumMapScore.Kinds: incompatible: ` +
			`Go type "map[string]**int8" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"enum_low_cardinality.go", `EnumLowCardinality.V: incompatible: Go type "*int8" cannot map to chtype "Enum8('a' = 1)" (expected int8)`},
		{"map_tuple_array.go", `MapTupleArray.V: map value: ArrayScore.List: unsupported: "Tuple(Int8)" in an Array`},
		{"array_map_nullable.go", `ArrayMapNullable.V: map value: NullableCounts.Counts: ` +
			`unsupported: "Map(String, Nullable(Int8))" in an Array`},
		{"map_tuple_names.go", `MapTupleNames.V: map value: incompatible: "Tuple(label String, name String)": element 1 is "label", ` +
			`but field 1 of SwappedScore is Name and field 2 is label; put the fields and columns in the server's order`},
		{"map_tuple_elem.go", `MapTupleElem.V: map value: IntScore.Col2: incompatible: Go type "int32" cannot map to chtype "Float32"`},
		{"map_tuple_json.go", `MapTupleJSON.V: map value: JSONScore.Col1: json.RawMessage on "JSON" cannot be a typed Tuple element`},
		{"map_tuple_json_array.go", `MapTupleJSONArray.V: map value: JSONArrayScore.Col1: []json.RawMessage on "Array(JSON)" ` +
			`cannot be a typed Tuple element`},
		{"map_tuple_named_map.go", `MapTupleNamedMap.V: map value: OuterScore.Col1: InnerScores on "Map(String, Tuple(String, Float32))" ` +
			`cannot be a typed Tuple element`},
		{"map_tuple_named.go", `MapTupleNamed.V: map value: NamedTypeScore.Col2: Score on "Float32" cannot be a typed Tuple element`},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			outFile := filepath.Join(t.TempDir(), "out.go")
			err := generateColumns(filepath.Join("testdata", "errcases", tc.file), outFile, false)
			require.ErrorContains(t, err, tc.wantErr)
			require.NoFileExists(t, outFile)
		})
	}
}

func TestColumnsGenerate_ImportAlias(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	err := generateColumns("testdata/alias_model.go", outFile, false)
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	require.Contains(t, string(got), "Day32:    column.New[types.Date32](),")
	require.Contains(t, string(got), "At:       column.New[types.DateTime](),")
	require.Contains(t, string(got), "NullDay:  column.New[types.Date]().Nullable(),")
	require.Contains(t, string(got), "ArrayDay: column.New[types.Date]().Array(),")
}

func TestColumnsGenerate_WriteOverride(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	err := generateColumns("testdata/simple_model.go", outFile, false, "testdata/templates/write_override.tmpl")
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	testSnapshot(t, "testdata/simple_model_write_override_gen.go.golden", string(got))
}

func TestColumnsGenerate_TemplateErrors(t *testing.T) {
	cases := []struct {
		name      string
		templates []string
		wantErr   string
	}{
		{"invalid Go", []string{"testdata/templates/broken.tmpl"}, "generated code is not valid Go (templates testdata/templates/broken.tmpl)"},
		{
			"duplicate block",
			[]string{"testdata/templates/extra_a.tmpl", "testdata/templates/extra_b.tmpl"},
			`block "extra" is defined in both testdata/templates/extra_a.tmpl and testdata/templates/extra_b.tmpl`,
		},
		{"missing file", []string{"testdata/templates/nope.tmpl"}, "reading template"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outFile := filepath.Join(t.TempDir(), "out.go")
			err := generateColumns("testdata/simple_model.go", outFile, false, tc.templates...)
			require.ErrorContains(t, err, tc.wantErr)
			require.NoFileExists(t, outFile)
		})
	}
}

func TestColumnsGenerate_EmptyBlockRemovesMethod(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	err := generateColumns("testdata/simple_model.go", outFile, false, "testdata/templates/blank_reset.tmpl")
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	require.NotContains(t, string(got), "Reset()")
	require.Contains(t, string(got), "SetWriteBufferSize(")
}

func TestColumnsGenerate_FromModelOutput(t *testing.T) {
	dir, err := os.MkdirTemp("testdata", "modelpipe-")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	model, err := os.ReadFile("testdata/model_output.go.golden")
	require.NoError(t, err)
	input := filepath.Join(dir, "events.go")
	require.NoError(t, os.WriteFile(input, model, 0o600))

	outFile := filepath.Join(dir, "events_columns_gen.go")
	require.NoError(t, generateColumns(input, outFile, false))

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	require.Contains(t, string(got), "t.Id.SetName")
	require.NotContains(t, string(got), "NestedData")
}

func TestColumnsGenerate_GoTypeFromTypeChecker(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	err := generateColumns("chgentest/conv_model.go", outFile, false, "testdata/templates/gotype.tmpl")
	require.NoError(t, err)

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	require.Contains(t, string(got), "// GoType Opt: ConvOpt[int]")
	require.Contains(t, string(got), "// GoType Byte: byte")
}

func TestColumnsGenerate_NameAndHandWrittenMethod(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	require.NoError(t, generateColumns("testdata/named_model.go", outFile, false))

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	testSnapshot(t, "testdata/named_model_columns_gen.go.golden", string(got))
}

func TestColumnsGenerate_RowType(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "out.go")
	require.NoError(t, generateColumns("testdata/row_model.go", outFile, true))

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	testSnapshot(t, "testdata/row_model_columns_gen.go.golden", string(got))
}

func TestColumnsGenerate_IgnoresPreviousOutput(t *testing.T) {
	dir, err := os.MkdirTemp("testdata", "stale-")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	model, err := os.ReadFile("testdata/named_model.go")
	require.NoError(t, err)
	input := filepath.Join(dir, "named_model.go")
	require.NoError(t, os.WriteFile(input, model, 0o600))
	outFile := filepath.Join(dir, "named_model_columns_gen.go")
	require.NoError(t, os.WriteFile(outFile, []byte("package testdata\n\nthis is not Go\n"), 0o600))

	require.NoError(t, generateColumns(input, outFile, false))
	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	require.Contains(t, string(got), "type EventColumns struct")
}

func TestColumnsGenerate_HandWrittenMethodDetection(t *testing.T) {
	dir, err := os.MkdirTemp("testdata", "hand-")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	model := `package hand

//chgen:name EventColumns
type EventRow struct {
	ID uint64 ` + "`db:\"id\" chtype:\"UInt64\"`" + `
}

// Read returns a pointer, unlike the generated Read.
func (t (*EventColumns)) Read(row int) *EventRow { return &EventRow{ID: t.ID.Row(row)} }
`
	// Another tool's generated file: its methods are not hand-written.
	other := `// Code generated by othertool; DO NOT EDIT.

package hand

func (t *EventColumns) Reset() {}
`
	input := filepath.Join(dir, "event.go")
	require.NoError(t, os.WriteFile(input, []byte(model), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "other_gen.go"), []byte(other), 0o600))
	outFile := filepath.Join(dir, "event_columns_gen.go")
	require.NoError(t, generateColumns(input, outFile, true))

	got, err := os.ReadFile(outFile)
	require.NoError(t, err)
	content := string(got)
	require.NotContains(t, content, ") Read(", "parenthesized receiver is hand-written")
	require.NotContains(t, content, ") Iter(", "Iter needs the generated Read")
	require.Contains(t, content, "func (t *EventColumns) Reset()", "a generated file is not hand-written")
}
