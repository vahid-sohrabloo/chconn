package main

import (
	"bytes"
	"cmp"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/scanner"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"
	"unicode"

	"golang.org/x/tools/go/packages"
	"golang.org/x/tools/imports"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

//go:embed columns.tmpl
var columnsTemplate string

type columnsConfig struct {
	input     string
	withIter  bool
	templates stringList
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func runColumns(args []string) error {
	var cfg columnsConfig
	fs := flag.NewFlagSet("columns", flag.ExitOnError)
	fs.StringVar(&cfg.input, "input", "", "Input Go file (default: $GOFILE)")
	fs.BoolVar(&cfg.withIter, "with-iter", false, "Generate Iter() method")
	fs.Var(&cfg.templates, "template", "Extra template file (repeatable); may add an \"extra\" block or override built-in blocks")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if cfg.input == "" {
		cfg.input = os.Getenv("GOFILE")
	}
	if cfg.input == "" {
		return errors.New("--input is required (or run via go:generate)")
	}

	base := strings.TrimSuffix(cfg.input, filepath.Ext(cfg.input))
	outFile := base + "_columns_gen.go"

	return generateColumns(cfg.input, outFile, cfg.withIter, cfg.templates...)
}

// File is the data passed to the "file" template block.
type File struct {
	Package  string
	WithIter bool
	Structs  []*Struct
}

// Struct is the data passed to every per-struct template block.
type Struct struct {
	Name     string // Go row struct name
	ColsName string // generated columns struct name
	RowType  string // type Write takes and Read returns: Name, or the //chgen:row type
	Fields   []*Field

	handWritten map[string]bool // methods the package already declares on ColsName
}

// Generates reports whether chgen writes method on ColsName: false when the
// package already declares it by hand.
func (s *Struct) Generates(method string) bool {
	return !s.handWritten[method]
}

// HasTupleOrNested reports whether any field is a Tuple or Nested column.
func (s *Struct) HasTupleOrNested() bool {
	for _, f := range s.Fields {
		if f.IsTuple || f.IsNested {
			return true
		}
	}
	return false
}

// ColumnNames returns the comma-separated column names in field order.
func (s *Struct) ColumnNames() string {
	names := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		names[i] = f.DBName
	}
	return strings.Join(names, ", ")
}

// Field is one top-level column.
type Field struct {
	Name             string // Go field name, also the column field name
	GoType           string // Go type of the row field
	DBName           string
	ChType           string
	FieldType        string // column type, e.g. *column.Base[uint64]
	Constructor      string // empty for Tuple/Nested
	AppendMethod     string // empty for Tuple/Nested
	WriteExpr        string // value passed to AppendMethod, e.g. m.ID or int8(m.Status)
	ReadExpr         string // value read back for row; empty when it cannot be inverted
	NeedsStrictFalse bool
	ArrLen           int // charrlen: expected elements per row, presizes an Array's inner column
	IsTuple          bool
	IsNested         bool
	TupleType        string // Go struct type of Tuple/Nested elements
	SubColumns       []*SubColumn
}

// SubColumn is one element column of a Tuple or Nested field.
type SubColumn struct {
	FieldName    string // Go field name in the element struct
	ColVar       string // unexported column field name, e.g. addressCityCol
	DBName       string
	ChType       string
	FieldType    string
	Constructor  string
	AppendMethod string
	WriteExpr    string // m.Address.City for Tuple, v.Number for Nested
	ReadExpr     string
}

// fieldTags holds the chgen tags of one struct field.
type fieldTags struct {
	db, chType, conv, arrLen string
	hasArrLen                bool
}

// columnTags returns the tags of a struct field, or ok=false when the field
// is not a column (no db tag, db:"-", or no chtype).
func columnTags(field *ast.Field) (fieldTags, bool) {
	if field.Tag == nil {
		return fieldTags{}, false
	}
	tag := reflect.StructTag(strings.Trim(field.Tag.Value, "`"))
	ft := fieldTags{db: tag.Get("db"), chType: tag.Get("chtype"), conv: tag.Get("chconv")}
	ft.arrLen, ft.hasArrLen = tag.Lookup("charrlen")
	if ft.db == "" || ft.db == "-" || ft.chType == "" {
		return fieldTags{}, false
	}
	return ft, true
}

// columnFieldName returns the name of a column field. An embedded field, or
// several names sharing one tag, would silently lose columns, so both are errors.
func columnFieldName(field *ast.Field) (string, error) {
	switch len(field.Names) {
	case 0:
		return "", fmt.Errorf("embedded field %s cannot be a column; give it a name", typeString(field.Type))
	case 1:
		return field.Names[0].Name, nil
	}
	names := make([]string, len(field.Names))
	for i, n := range field.Names {
		names[i] = n.Name
	}
	return "", fmt.Errorf("fields %s share one tag; declare each on its own line", strings.Join(names, ", "))
}

// typeString converts an AST type expression to a Go type string.
func typeString(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.SelectorExpr:
		return typeString(t.X) + "." + t.Sel.Name
	case *ast.StarExpr:
		return "*" + typeString(t.X)
	case *ast.ArrayType:
		if t.Len == nil {
			return "[]" + typeString(t.Elt)
		}
		// Fixed-size array like [16]byte
		if lit, ok := t.Len.(*ast.BasicLit); ok && lit.Kind == token.INT {
			return "[" + lit.Value + "]" + typeString(t.Elt)
		}
		return "[]" + typeString(t.Elt)
	case *ast.MapType:
		return "map[" + typeString(t.Key) + "]" + typeString(t.Value)
	default:
		return fmt.Sprintf("%T", expr)
	}
}

// lowerFirst returns s with the first letter lowercased.
func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	r := []rune(s)
	r[0] = unicode.ToLower(r[0])
	return string(r)
}

// resolver maps struct fields to columns using the loaded package.
type resolver struct {
	pkg       *packages.Package
	qual      types.Qualifier
	typeErrs  []packages.Error // tolerated: code outside the row structs may use the generated types
	generated map[string]bool  // file names of generated files in the package
}

func newResolver(pkg *packages.Package, typeErrs []packages.Error) *resolver {
	generated := make(map[string]bool)
	for _, f := range pkg.Syntax {
		if ast.IsGenerated(f) {
			generated[pkg.Fset.Position(f.Pos()).Filename] = true
		}
	}
	return &resolver{
		pkg:       pkg,
		typeErrs:  typeErrs,
		generated: generated,
		qual: func(p *types.Package) string {
			if p == pkg.Types {
				return ""
			}
			return p.Name()
		},
	}
}

// mapped is a resolved column for one field. writeFmt and readFmt wrap the
// field value and the column row value; readFmt is empty when the
// conversion cannot be inverted.
type mapped struct {
	col      colInfo
	writeFmt string
	readFmt  string
}

// mapField resolves the column for a field: through the chconv tag if set,
// otherwise through mapType.
func (r *resolver) mapField(field *ast.Field, tags fieldTags) (mapped, error) {
	goType := typeString(field.Type)
	t := r.pkg.TypesInfo.TypeOf(field.Type)
	if !resolved(t) {
		err := fmt.Errorf("type %s does not resolve", goType)
		if len(r.typeErrs) > 0 {
			err = fmt.Errorf("%w: %v", err, r.typeErrs[0])
		}
		return mapped{}, err
	}
	var (
		m   mapped
		err error
	)
	if tags.conv != "" {
		m, err = r.mapConv(t, goType, tags)
	} else {
		m, err = r.mapType(t, goType, tags.chType)
	}
	if err != nil && len(r.typeErrs) > 0 {
		err = fmt.Errorf("%w (the package has type errors: %v)", err, r.typeErrs[0])
	}
	return m, err
}

// resolved reports whether t and the types it is built from type-checked.
// The package may have type errors, and an invalid type is assignable to
// another invalid type or to any, so a chconv func could otherwise accept it.
func resolved(t types.Type) bool {
	return resolvedSeen(t, make(map[*types.Named]bool))
}

func resolvedSeen(t types.Type, seen map[*types.Named]bool) bool {
	switch u := types.Unalias(t).(type) {
	case nil:
		return false
	case *types.Basic:
		return u.Kind() != types.Invalid
	case *types.Named:
		if seen[u] {
			return true
		}
		seen[u] = true
		return resolvedSeen(u.Underlying(), seen)
	case *types.Pointer:
		return resolvedSeen(u.Elem(), seen)
	case *types.Slice:
		return resolvedSeen(u.Elem(), seen)
	case *types.Array:
		return resolvedSeen(u.Elem(), seen)
	case *types.Map:
		return resolvedSeen(u.Key(), seen) && resolvedSeen(u.Elem(), seen)
	}
	return true
}

const chconnTypesPath = "github.com/vahid-sohrabloo/chconn/v3/types"

// pathQual qualifies a type by its package path, and chconn's types package
// by the name the mappings use.
func pathQual(p *types.Package) string {
	if p.Path() == chconnTypesPath {
		return "types"
	}
	return p.Path()
}

// mapType maps a Go type to a column. Order: a map on Map(K, Tuple(...)), direct mapping, the type
// spelled by package path (import aliases), the canonical name of a basic
// type (byte, aliases), then a cast through a named type's underlying type.
func (r *resolver) mapType(t types.Type, goType, chType string) (mapped, error) {
	if err := enumErr(t, goType, chType); err != nil {
		return mapped{}, err
	}
	if keyChType, valChType, ok := mapTupleArgs(chType); ok {
		if m, isMap := t.Underlying().(*types.Map); isMap {
			ci, err := r.mapTupleValue(m, keyChType, valChType)
			if err != nil {
				return mapped{}, err
			}
			if _, named := types.Unalias(t).(*types.Named); named {
				return mapped{col: ci, writeFmt: types.TypeString(m, r.qual) + "(%s)", readFmt: types.TypeString(t, r.qual) + "(%s)"}, nil
			}
			return mapped{col: ci, writeFmt: "%s", readFmt: "%s"}, nil
		}
	}

	ci, err := colMapping(goType, chType)
	if err == nil {
		return mapped{col: ci, writeFmt: "%s", readFmt: "%s"}, nil
	}

	// The same type spelled by package path, so an import alias such as
	// chtypes.Date32 still maps.
	if canon := types.TypeString(t, pathQual); canon != goType {
		if ci, cErr := colMapping(canon, chType); cErr == nil {
			return mapped{col: ci, writeFmt: "%s", readFmt: "%s"}, nil
		}
	}

	switch u := types.Unalias(t).(type) {
	case *types.Basic:
		if ci, bErr := colMapping(types.Typ[u.Kind()].Name(), chType); bErr == nil {
			return mapped{col: ci, writeFmt: "%s", readFmt: "%s"}, nil
		}
	case *types.Named:
		switch u.Underlying().(type) {
		case *types.Struct, *types.Pointer, *types.Interface:
			return mapped{}, err
		}
		under := types.TypeString(u.Underlying(), r.qual)
		ci, uErr := colMapping(under, chType)
		if uErr != nil {
			return mapped{}, fmt.Errorf("%w (underlying type %s: %w)", err, under, uErr)
		}
		if ci.isTuple || ci.isNested {
			return mapped{}, err
		}
		return mapped{col: ci, writeFmt: under + "(%s)", readFmt: types.TypeString(t, r.qual) + "(%s)"}, nil
	}
	return mapped{}, err
}

// enumErr returns an error if an Enum in chType is not an integer of its size in
// t: column.New takes no other type, and colMapping knows only names of types.
func enumErr(t types.Type, goType, chType string) error {
	chType, err := unwrapSimpleAggregate(strings.TrimSpace(chType))
	if err != nil {
		return err
	}
	if inner, ok := strings.CutPrefix(chType, "LowCardinality("); ok {
		return enumErr(t, goType, strings.TrimSuffix(inner, ")"))
	}
	if inner, ok := strings.CutPrefix(chType, "Nullable("); ok {
		if p, isPointer := t.Underlying().(*types.Pointer); isPointer {
			t = p.Elem()
		}
		return enumErr(t, goType, strings.TrimSuffix(inner, ")"))
	}
	if inner, ok := strings.CutPrefix(chType, "Array("); ok {
		if s, isSlice := t.Underlying().(*types.Slice); isSlice {
			t = s.Elem()
		}
		return enumErr(t, goType, strings.TrimSuffix(inner, ")"))
	}
	if key, value, ok := mapArgs(chType); ok {
		m, isMap := t.Underlying().(*types.Map)
		if !isMap {
			return nil // colMapping has the error for that
		}
		if err := enumErr(m.Key(), goType, key); err != nil {
			return err
		}
		return enumErr(m.Elem(), goType, value)
	}
	want := types.Int8
	switch {
	case strings.HasPrefix(chType, "Enum16("):
		want = types.Int16
	case !strings.HasPrefix(chType, "Enum8("):
		return nil
	}
	if b, ok := t.Underlying().(*types.Basic); !ok || b.Kind() != want {
		return fmt.Errorf("incompatible: Go type %q cannot map to chtype %q (expected %s)", goType, chType, types.Typ[want])
	}
	return nil
}

// mapTupleValue maps a Go map on Map(K, Tuple(...)) to a Map with a TupleOf value column.
func (r *resolver) mapTupleValue(m *types.Map, keyChType, valChType string) (colInfo, error) {
	key := types.TypeString(m.Key(), r.qual)
	keyInfo, err := colMapping(key, keyChType)
	if err != nil {
		return colInfo{}, fmt.Errorf("map key: %w", err)
	}
	if keyInfo.isTuple || keyInfo.isNested {
		return colInfo{}, fmt.Errorf("map key: %q is not supported", keyChType)
	}
	val := types.TypeString(m.Elem(), r.qual)
	valCtor, err := r.tupleConstructor(m.Elem(), val, valChType)
	if err != nil {
		return colInfo{}, fmt.Errorf("map value: %w", err)
	}
	return colInfo{
		fieldType:    fmt.Sprintf("*column.Map[%s, %s]", key, val),
		constructor:  fmt.Sprintf("column.NewMap[%s, %s](%s, %s)", key, val, keyInfo.constructor, valCtor),
		appendMethod: "Append",
		rowMethod:    "Row",
	}, nil
}

// tupleConstructor returns the NewTupleOf constructor for the struct elem. Its
// fields are the elements in order.
func (r *resolver) tupleConstructor(elem types.Type, name, chType string) (string, error) {
	st, ok := elem.Underlying().(*types.Struct)
	if !ok {
		return "", fmt.Errorf("incompatible: %s for %q is not a struct", name, chType)
	}
	elems, elemNames := tupleElems(chType)
	fields, fieldNames := tupleFields(st)
	if len(fields) != len(elems) {
		return "", fmt.Errorf("incompatible: %s has %d exported fields without db:\"-\", %q has %d elements",
			name, len(fields), chType, len(elems))
	}
	if err := helper.CheckTupleNames(elemNames, fieldNames, name); err != nil {
		return "", fmt.Errorf("incompatible: %q: %w", chType, err)
	}
	ctors := make([]string, len(elems))
	for i, elemChType := range elems {
		f := fields[i]
		goType := types.TypeString(f.Type(), r.qual)
		m, err := r.mapType(f.Type(), goType, elemChType)
		if err != nil {
			return "", fmt.Errorf("%s.%s: %w", name, f.Name(), err)
		}
		// TupleOf needs a column with values of the field's own type, which a
		// converted, JSON, Tuple or Nested element does not have.
		if m.writeFmt != "%s" || m.col.appendMethod == "" || strings.Contains(m.col.constructor, "column.NewJSON()") {
			return "", fmt.Errorf("%s.%s: %s on %q cannot be a typed Tuple element", name, f.Name(), goType, elemChType)
		}
		ctors[i] = m.col.constructor
	}
	return fmt.Sprintf("column.NewTupleOf[%s](%s)", name, strings.Join(ctors, ", ")), nil
}

// tupleFields returns the fields of st that column.NewTupleOf pairs with columns,
// and the names it compares with those of the elements.
func tupleFields(st *types.Struct) (fields []*types.Var, names []string) {
	for i := range st.NumFields() {
		db := reflect.StructTag(st.Tag(i)).Get("db")
		if f := st.Field(i); f.Exported() && db != "-" {
			fields = append(fields, f)
			names = append(names, cmp.Or(db, f.Name()))
		}
	}
	return fields, names
}

// lookupTypeName returns the type named name in the package, or in the universe
// when the package declares nothing with that name.
func (r *resolver) lookupTypeName(name string) (*types.TypeName, bool) {
	obj := r.pkg.Types.Scope().Lookup(name)
	if obj == nil {
		obj = types.Universe.Lookup(name)
	}
	tn, ok := obj.(*types.TypeName)
	return tn, ok
}

// mapConv resolves a chconv tag: "Func" calls a package-level func with the
// field value; ".Method" calls a method on the field value; "Type" converts
// the field value to Type, and Read converts back.
func (r *resolver) mapConv(t types.Type, goType string, tags fieldTags) (mapped, error) {
	if tn, ok := r.lookupTypeName(tags.conv); ok {
		return r.mapTypeConv(t, goType, tn, tags)
	}
	var (
		sig     *types.Signature
		convFmt string
	)
	if method, ok := strings.CutPrefix(tags.conv, "."); ok {
		obj, _, _ := types.LookupFieldOrMethod(t, true, r.pkg.Types, method)
		fn, ok := obj.(*types.Func)
		if !ok {
			return mapped{}, fmt.Errorf("chconv: %s has no method %s", goType, method)
		}
		sig = fn.Signature()
		if sig.Params().Len() != 0 || sig.Results().Len() != 1 {
			return mapped{}, fmt.Errorf("chconv: %s must take no arguments and return exactly one value", tags.conv)
		}
		convFmt = "%s." + method + "()"
	} else {
		fn, ok := r.pkg.Types.Scope().Lookup(tags.conv).(*types.Func)
		if !ok {
			return mapped{}, fmt.Errorf("chconv: no package-level func %s in package %s", tags.conv, r.pkg.Name)
		}
		sig = fn.Signature()
		if sig.TypeParams().Len() > 0 || sig.Variadic() {
			return mapped{}, fmt.Errorf("chconv: %s must not be generic or variadic", tags.conv)
		}
		if sig.Params().Len() != 1 || sig.Results().Len() != 1 {
			return mapped{}, fmt.Errorf("chconv: %s must take 1 argument and return exactly one value", tags.conv)
		}
		if param := sig.Params().At(0).Type(); !types.AssignableTo(t, param) {
			return mapped{}, fmt.Errorf("chconv: %s takes %s, field is %s", tags.conv,
				types.TypeString(param, r.qual), types.TypeString(t, r.qual))
		}
		convFmt = tags.conv + "(%s)"
	}

	rt := sig.Results().At(0).Type()
	result := types.TypeString(rt, r.qual)
	m, err := r.mapType(rt, result, tags.chType)
	if err != nil {
		return mapped{}, fmt.Errorf("chconv: %s returns %s: %w", tags.conv, result, err)
	}
	if m.col.isTuple || m.col.isNested {
		return mapped{}, errors.New("chconv: not supported on Tuple or Nested columns")
	}
	return mapped{col: m.col, writeFmt: strings.Replace(m.writeFmt, "%s", convFmt, 1)}, nil
}

// mapTypeConv resolves a chconv tag that names a type: the field converts to
// it on write and back on read.
func (r *resolver) mapTypeConv(t types.Type, goType string, tn *types.TypeName, tags fieldTags) (mapped, error) {
	target := tn.Type()
	if !types.ConvertibleTo(t, target) {
		return mapped{}, fmt.Errorf("chconv: %s does not convert to %s", goType, tags.conv)
	}
	if !types.ConvertibleTo(target, t) {
		return mapped{}, fmt.Errorf("chconv: %s does not convert back to %s", tags.conv, goType)
	}
	name := types.TypeString(target, r.qual)
	m, err := r.mapType(target, name, tags.chType)
	if err != nil {
		return mapped{}, fmt.Errorf("chconv: %s: %w", tags.conv, err)
	}
	if m.col.isTuple || m.col.isNested {
		return mapped{}, errors.New("chconv: not supported on Tuple or Nested columns")
	}
	return mapped{
		col:      m.col,
		writeFmt: strings.Replace(m.writeFmt, "%s", name+"(%s)", 1),
		readFmt:  types.TypeString(t, r.qual) + "(" + m.readFmt + ")",
	}, nil
}

// isAnyPlaceholder reports whether t is any or a slice of any. chgen model
// emits these for Tuple/Nested columns that need a hand-written struct.
func isAnyPlaceholder(t types.Type) bool {
	for {
		s, ok := types.Unalias(t).(*types.Slice)
		if !ok {
			break
		}
		t = s.Elem()
	}
	iface, ok := types.Unalias(t).(*types.Interface)
	return ok && iface.Empty()
}

// findStruct returns the struct type with the given name in the package.
func findStruct(pkg *packages.Package, name string) (*ast.StructType, bool) {
	for _, f := range pkg.Syntax {
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gd.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok || ts.Name.Name != name {
					continue
				}
				if st, ok := ts.Type.(*ast.StructType); ok {
					return st, true
				}
			}
		}
	}
	return nil, false
}

// parseTupleOrNestedArgs parses the inner part of "Tuple(name Type, name2 Type2)"
// or "Nested(name Type, name2 Type2)" and returns a map from db name to CH type
// plus the names in declaration order.
func parseTupleOrNestedArgs(chType string) (byName map[string]string, order []string) {
	// Strip outer wrapper
	var inner string
	if strings.HasPrefix(chType, "Tuple(") {
		inner = chType[len("Tuple(") : len(chType)-1]
	} else if strings.HasPrefix(chType, "Nested(") {
		inner = chType[len("Nested(") : len(chType)-1]
	} else {
		return nil, nil
	}

	byName = make(map[string]string)
	// Split by top-level commas
	for inner != "" {
		comma := findTopLevelComma(inner)
		var part string
		if comma < 0 {
			part = strings.TrimSpace(inner)
			inner = ""
		} else {
			part = strings.TrimSpace(inner[:comma])
			inner = inner[comma+1:]
		}
		// Each part is "name Type" — split on first space
		name, typ, ok := strings.Cut(part, " ")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		typ = strings.TrimSpace(typ)
		byName[name] = typ
		order = append(order, name)
	}
	return byName, order
}

// resolveSubColumns resolves the element columns of a Tuple or Nested field.
// Every tagged element field must map, and its db name must appear in the
// chtype with the same type and in the same order, and every chtype element
// must have a field.
func (r *resolver) resolveSubColumns(f *Field) error {
	st, ok := findStruct(r.pkg, f.TupleType)
	if !ok {
		return fmt.Errorf("struct %q not found in package", f.TupleType)
	}
	chArgs, order := parseTupleOrNestedArgs(f.ChType)
	if chArgs == nil {
		return fmt.Errorf("cannot parse chtype args from %q", f.ChType)
	}

	prefix := lowerFirst(f.Name)
	seen := make(map[string]bool, len(chArgs))
	for _, field := range st.Fields.List {
		tags, ok := columnTags(field)
		if !ok {
			continue
		}
		name, err := columnFieldName(field)
		if err != nil {
			return fmt.Errorf("%s: %w", f.TupleType, err)
		}
		if tags.hasArrLen {
			return fmt.Errorf("%s.%s: charrlen is not supported on Tuple/Nested elements", f.TupleType, name)
		}
		if seen[tags.db] {
			return fmt.Errorf("%s.%s: db name %q is used by another field", f.TupleType, name, tags.db)
		}
		argType, ok := chArgs[tags.db]
		if !ok {
			return fmt.Errorf("%s.%s: db name %q is not in chtype %q", f.TupleType, name, tags.db, f.ChType)
		}
		if strings.ReplaceAll(argType, " ", "") != strings.ReplaceAll(tags.chType, " ", "") {
			return fmt.Errorf("%s.%s: chtype %q does not match %q in %q", f.TupleType, name, tags.chType, argType, f.ChType)
		}
		m, err := r.mapField(field, tags)
		if err != nil {
			return fmt.Errorf("%s.%s: %w", f.TupleType, name, err)
		}
		if m.col.isTuple || m.col.isNested {
			return fmt.Errorf("%s.%s: Tuple/Nested inside Tuple/Nested is not supported", f.TupleType, name)
		}
		seen[tags.db] = true

		src := "v." + name
		if f.IsTuple {
			src = "m." + f.Name + "." + name
		}
		colVar := prefix + name + "Col"
		sc := &SubColumn{
			FieldName:    name,
			ColVar:       colVar,
			DBName:       tags.db,
			ChType:       tags.chType,
			FieldType:    m.col.fieldType,
			Constructor:  m.col.constructor,
			AppendMethod: m.col.appendMethod,
			WriteExpr:    fmt.Sprintf(m.writeFmt, src),
		}
		if m.readFmt != "" {
			sc.ReadExpr = fmt.Sprintf(m.readFmt, "t."+colVar+"."+m.col.rowMethod+"(row)")
		}
		f.SubColumns = append(f.SubColumns, sc)
	}
	for name := range chArgs {
		if !seen[name] {
			return fmt.Errorf("chtype %q element %q has no field in %s", f.ChType, name, f.TupleType)
		}
	}
	got := make([]string, len(f.SubColumns))
	for i, sc := range f.SubColumns {
		got[i] = sc.DBName
	}
	if !slices.Equal(got, order) {
		return fmt.Errorf("%s fields are in order %v, chtype %q needs %v", f.TupleType, got, f.ChType, order)
	}
	return nil
}

// columnsName returns the name a //chgen:name directive in doc gives the
// generated columns struct, or "" when doc has none.
func columnsName(doc *ast.CommentGroup) (string, error) {
	return directiveName(doc, "chgen:name")
}

// directiveName returns the name after a //key line in doc, or "" when there is none.
func directiveName(doc *ast.CommentGroup, key string) (string, error) {
	if doc == nil {
		return "", nil
	}
	for _, c := range doc.List {
		rest, ok := strings.CutPrefix(c.Text, "//"+key)
		if !ok || (rest != "" && rest[0] != ' ' && rest[0] != '\t') {
			continue
		}
		name := strings.TrimSpace(rest)
		if !token.IsIdentifier(name) || name == "_" || name == "init" {
			return "", fmt.Errorf("%s %q cannot name a type", key, name)
		}
		return name, nil
	}
	return "", nil
}

// checkRowType checks that name is a non-generic struct with every column field of s, with the same type.
func (r *resolver) checkRowType(s *Struct, name string) error {
	switch name {
	case "t", "row", "stmt", "yield", "n", "err": // names in Read and Iter that would hide the type
		return fmt.Errorf("%s: chgen:row %s is a name the generated code uses", s.Name, name)
	}
	tn, ok := r.pkg.Types.Scope().Lookup(name).(*types.TypeName)
	if !ok {
		return fmt.Errorf("%s: chgen:row %s is not a type in the package", s.Name, name)
	}
	if g, ok := tn.Type().(interface{ TypeParams() *types.TypeParamList }); ok && g.TypeParams().Len() > 0 {
		return fmt.Errorf("%s: chgen:row %s is generic", s.Name, name)
	}
	other, ok := tn.Type().Underlying().(*types.Struct)
	if !ok {
		return fmt.Errorf("%s: chgen:row %s is not a struct", s.Name, name)
	}
	row := r.pkg.Types.Scope().Lookup(s.Name).Type().Underlying().(*types.Struct)
	for _, f := range s.Fields {
		got := structField(other, f.Name)
		if got == nil || !got.Exported() && got.Pkg() != r.pkg.Types {
			return fmt.Errorf("%s.%s: chgen:row %s has no field %s", s.Name, f.Name, name, f.Name)
		}
		want := structField(row, f.Name)
		if !types.Identical(got.Type(), want.Type()) {
			return fmt.Errorf("%s.%s: chgen:row %s.%s is %s, not %s", s.Name, f.Name, name, f.Name,
				types.TypeString(got.Type(), r.qual), types.TypeString(want.Type(), r.qual))
		}
	}
	return nil
}

func structField(st *types.Struct, name string) *types.Var {
	for f := range st.Fields() {
		if f.Name() == name {
			return f
		}
	}
	return nil
}

// handWrittenMethods returns the methods declared in the package per
// receiver type name. Generated files are skipped: their methods are not
// written by hand.
func handWrittenMethods(pkg *packages.Package) map[string]map[string]bool {
	out := make(map[string]map[string]bool)
	for _, f := range pkg.Syntax {
		if ast.IsGenerated(f) {
			continue
		}
		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Recv == nil || len(fd.Recv.List) != 1 {
				continue
			}
			recv := ast.Unparen(fd.Recv.List[0].Type)
			if star, ok := recv.(*ast.StarExpr); ok {
				recv = ast.Unparen(star.X)
			}
			id, ok := recv.(*ast.Ident)
			if !ok {
				continue
			}
			if out[id.Name] == nil {
				out[id.Name] = make(map[string]bool)
			}
			out[id.Name][fd.Name.Name] = true
		}
	}
	return out
}

// buildStruct returns the columns model for a struct, or nil if it has no
// column fields. colsName is the generated struct name, "" for the default.
func (r *resolver) buildStruct(name, colsName string, st *ast.StructType) (*Struct, error) {
	if colsName == "" {
		colsName = name + "Columns"
	}
	if colsName == name {
		return nil, fmt.Errorf("%s: chgen:name cannot be the row struct's own name", name)
	}
	s := &Struct{Name: name, ColsName: colsName, RowType: name}
	dbNames := make(map[string]string)
	for _, field := range st.Fields.List {
		tags, ok := columnTags(field)
		if !ok {
			continue
		}
		fieldName, err := columnFieldName(field)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if prev, ok := dbNames[tags.db]; ok {
			return nil, fmt.Errorf("%s.%s: db name %q is already used by %s", name, fieldName, tags.db, prev)
		}
		dbNames[tags.db] = fieldName
		if isAnyPlaceholder(r.pkg.TypesInfo.TypeOf(field.Type)) {
			fmt.Fprintf(os.Stderr, "warning: skipping field %s.%s: type any needs a hand-written struct\n", name, fieldName)
			continue
		}
		m, err := r.mapField(field, tags)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", name, fieldName, err)
		}
		var arrLen int
		if tags.hasArrLen {
			if !strings.HasPrefix(m.col.fieldType, "*column.Array") {
				return nil, fmt.Errorf("%s.%s: charrlen needs an Array column, not %s", name, fieldName, m.col.fieldType)
			}
			arrLen, err = strconv.Atoi(tags.arrLen)
			if err != nil || arrLen < 1 {
				return nil, fmt.Errorf("%s.%s: charrlen %q is not a positive integer", name, fieldName, tags.arrLen)
			}
		}
		f := &Field{
			Name:             fieldName,
			GoType:           types.TypeString(r.pkg.TypesInfo.TypeOf(field.Type), r.qual),
			DBName:           tags.db,
			ChType:           tags.chType,
			FieldType:        m.col.fieldType,
			Constructor:      m.col.constructor,
			AppendMethod:     m.col.appendMethod,
			NeedsStrictFalse: m.col.needsStrictFalse,
			ArrLen:           arrLen,
			IsTuple:          m.col.isTuple,
			IsNested:         m.col.isNested,
		}
		if f.IsTuple || f.IsNested {
			f.TupleType = m.col.goType
			if err := r.resolveSubColumns(f); err != nil {
				return nil, fmt.Errorf("%s.%s: %w", name, fieldName, err)
			}
		} else {
			f.WriteExpr = fmt.Sprintf(m.writeFmt, "m."+fieldName)
			if m.readFmt != "" {
				f.ReadExpr = fmt.Sprintf(m.readFmt, "t."+fieldName+"."+m.col.rowMethod+"(row)")
			}
		}
		s.Fields = append(s.Fields, f)
	}
	if len(s.Fields) == 0 {
		return nil, nil
	}
	return s, nil
}

// loadPackage loads the package of absInput without absOut, the previous
// output, and returns the type errors it tolerates.
func loadPackage(absInput, absOut string) (*packages.Package, *ast.File, []packages.Error, error) {
	clause, err := parser.ParseFile(token.NewFileSet(), absInput, nil, parser.PackageClauseOnly)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parsing input: %w", err)
	}

	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
		Fset: token.NewFileSet(),
		Dir:  filepath.Dir(absInput),
		// The previous output is replaced, so it is never read: a stale or
		// broken file must not block regenerating it.
		Overlay: map[string][]byte{absOut: []byte("package " + clause.Name.Name + "\n")},
	}

	pkgs, err := packages.Load(cfg, ".")
	if err != nil {
		return nil, nil, nil, fmt.Errorf("loading package: %w", err)
	}
	if len(pkgs) == 0 {
		return nil, nil, nil, errors.New("no packages found")
	}

	pkg := pkgs[0]
	// Type errors are expected while the output is replaced: hand-written
	// code uses the generated types. go list repeats them as a compile
	// error, so a list error only stops generation when no type error
	// explains it. A row field that does not resolve still fails to map.
	var typeErrs []packages.Error
	listErr := false
	for _, e := range pkg.Errors {
		switch e.Kind {
		case packages.TypeError:
			typeErrs = append(typeErrs, e)
		case packages.ListError:
			listErr = true
		default:
			return nil, nil, nil, fmt.Errorf("package errors: %v", pkg.Errors)
		}
	}
	if listErr && len(typeErrs) == 0 {
		return nil, nil, nil, fmt.Errorf("package errors: %v", pkg.Errors)
	}

	for _, f := range pkg.Syntax {
		if filepath.Clean(cfg.Fset.Position(f.Pos()).Filename) == filepath.Clean(absInput) {
			return pkg, f, typeErrs, nil
		}
	}
	return nil, nil, nil, fmt.Errorf("could not find syntax file for %s", absInput)
}

// checkFree returns an error when name, which chgen declares, is already
// declared by hand in the package or is predeclared. Declarations in
// generated files, such as an earlier output, do not count.
func (r *resolver) checkFree(name string) error {
	if obj := r.pkg.Types.Scope().Lookup(name); obj != nil {
		pos := r.pkg.Fset.Position(obj.Pos())
		if !r.generated[pos.Filename] {
			return fmt.Errorf("%s is already declared at %s", name, pos)
		}
	}
	if types.Universe.Lookup(name) != nil {
		return fmt.Errorf("%s is a predeclared identifier", name)
	}
	return nil
}

// collectStructs returns the columns model of every tagged struct in file.
func collectStructs(r *resolver, file *ast.File) ([]*Struct, error) {
	methods := handWrittenMethods(r.pkg)
	usedBy := make(map[string]string)
	var out []*Struct
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok {
				continue
			}
			doc := ts.Doc
			if doc == nil && !gd.Lparen.IsValid() {
				doc = gd.Doc
			}
			colsName, err := columnsName(doc)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", ts.Name.Name, err)
			}
			rowType, err := directiveName(doc, "chgen:row")
			if err != nil {
				return nil, fmt.Errorf("%s: %w", ts.Name.Name, err)
			}
			s, err := r.buildStruct(ts.Name.Name, colsName, st)
			if err != nil {
				return nil, err
			}
			if s == nil {
				if rowType != "" {
					return nil, fmt.Errorf("%s: chgen:row needs a struct with columns", ts.Name.Name)
				}
				continue
			}
			if rowType != "" {
				if err := r.checkRowType(s, rowType); err != nil {
					return nil, err
				}
				s.RowType = rowType
			}
			if prev, ok := usedBy[s.ColsName]; ok {
				return nil, fmt.Errorf("%s: columns struct %s is already generated for %s", s.Name, s.ColsName, prev)
			}
			if err := r.checkFree(s.ColsName); err != nil {
				return nil, fmt.Errorf("%s: %w", s.Name, err)
			}
			if err := r.checkFree("New" + s.ColsName); err != nil {
				return nil, fmt.Errorf("%s: %w", s.Name, err)
			}
			usedBy[s.ColsName] = s.Name
			s.handWritten = methods[s.ColsName]
			out = append(out, s)
		}
	}
	return out, nil
}

// generateColumns parses inputFile, finds tagged structs, and writes generated code to outFile.
func generateColumns(inputFile, outFile string, withIter bool, templateFiles ...string) error {
	absInput, err := filepath.Abs(inputFile)
	if err != nil {
		return fmt.Errorf("resolving input path: %w", err)
	}
	absOut, err := filepath.Abs(outFile)
	if err != nil {
		return fmt.Errorf("resolving output path: %w", err)
	}

	pkg, targetFile, typeErrs, err := loadPackage(absInput, absOut)
	if err != nil {
		return err
	}
	structs, err := collectStructs(newResolver(pkg, typeErrs), targetFile)
	if err != nil {
		return err
	}
	if len(structs) == 0 {
		return errors.New("no structs with db+chtype tags found")
	}
	file := &File{Package: pkg.Name, WithIter: withIter, Structs: structs}

	src, err := renderColumns(file, templateFiles)
	if err != nil {
		return err
	}

	formatted, err := imports.Process(outFile, src, nil)
	if err != nil {
		return formatError(err, src, templateFiles)
	}

	if err := os.WriteFile(outFile, formatted, 0o644); err != nil { //nolint:gosec
		return fmt.Errorf("writing output: %w", err)
	}
	return nil
}

// renderColumns executes the built-in template plus the user templates.
// A block a user template defines replaces the built-in one, even when
// empty; the same block defined in two user templates is an error.
func renderColumns(file *File, templateFiles []string) ([]byte, error) {
	builtin, err := template.New("columns.tmpl").Parse(columnsTemplate)
	if err != nil {
		return nil, fmt.Errorf("parsing built-in template: %w", err)
	}

	blocks := make(map[string]*parse.Tree)
	for _, t := range builtin.Templates() {
		if t.Tree != nil && t.Name() != builtin.Name() {
			blocks[t.Name()] = t.Tree
		}
	}

	definedIn := make(map[string]string)
	for _, path := range templateFiles {
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("reading template: %w", err)
		}
		root := "user:" + path
		user, err := template.New(root).Parse(string(content))
		if err != nil {
			return nil, fmt.Errorf("parsing template %s: %w", path, err)
		}
		for _, t := range user.Templates() {
			if t.Name() == root || t.Tree == nil {
				continue
			}
			if prev, ok := definedIn[t.Name()]; ok {
				return nil, fmt.Errorf("block %q is defined in both %s and %s", t.Name(), prev, path)
			}
			definedIn[t.Name()] = path
			blocks[t.Name()] = t.Tree
		}
	}

	tmpl := template.New("chgen")
	for name, tree := range blocks {
		if _, err := tmpl.AddParseTree(name, tree); err != nil {
			return nil, fmt.Errorf("adding block %q: %w", name, err)
		}
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, "file", file); err != nil {
		return nil, fmt.Errorf("executing template: %w", err)
	}
	return buf.Bytes(), nil
}

// formatError reports a goimports failure with the offending generated line.
func formatError(err error, src []byte, templateFiles []string) error {
	where := "built-in template"
	if len(templateFiles) > 0 {
		where = "templates " + strings.Join(templateFiles, ", ")
	}
	var list scanner.ErrorList
	if errors.As(err, &list) && len(list) > 0 {
		lines := strings.Split(string(src), "\n")
		if n := list[0].Pos.Line; n > 0 && n <= len(lines) {
			return fmt.Errorf("generated code is not valid Go (%s): %w\n%d: %s", where, err, n, lines[n-1])
		}
	}
	return fmt.Errorf("generated code is not valid Go (%s): %w", where, err)
}
