package column

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// TupleOf is a column of Tuple(T1,T2,.....,Tn) ClickHouse data type with the
// values in a struct T. See [NewTupleOf].
type TupleOf[T any] struct {
	Tuple
	fields []tupleField
	// hasOthers is set when T has fields without a column.
	hasOthers bool
	// scans is set when a field can hold an any.
	scans bool
	// nulls is set when a field can have the value below a NULL.
	nulls bool
	// checked is set when a field can refuse a value.
	checked bool
	// onHeap is set when a field needs its address in the heap.
	onHeap bool
	// broken is set when T and the columns do not fit: there are no fields then.
	broken *brokenTuple
	// namesErr is for a type with the elements in another order than the
	// fields, and namesOf is the type it was last checked for.
	namesErr error
	namesOf  []byte
}

// brokenTuple is what is wrong with a TupleOf. All its uses return err, and its
// only column is rows, which counts the rows appended, so that a check of the
// number of rows does not hide err.
type brokenTuple struct {
	err     error
	columns []ColumnCore // as given: they can be nil
	rows    *Base[uint8]
}

// tupleField is a field of the struct of a TupleOf and its column.
type tupleField struct {
	fieldAccess
	// col is the column in a Tuple1, which has the same values.
	col  ColumnCore
	name string
	// element is the name of the element in ClickHouse: the db tag, or name.
	element string
	offset  uintptr
	typ     reflect.Type
	// custom is set for a column of another package, whose Append can do anything.
	custom bool
	// reflected is set for one whose access is by reflectAccess.
	reflected bool
	// canRefuse is set when a value of the field's type can be refused, and
	// hasSize when it can have a string for a FixedString.
	canRefuse, hasSize bool
	// scans is set when the field can hold an any.
	scans bool
	// elements are the fields of a Tuple2 to Tuple5 that can hold an any.
	elements []tupleField
}

// NewTupleOf create a new tuple of Tuple(T1,T2,.....,Tn) ClickHouse data type
// for the struct T:
//
//	type User struct {
//		ID    int64
//		Name  string
//		Score *float64
//	}
//	col := column.NewTupleOf[User](column.New[int64](), column.NewString(), column.New[float64]().Nullable())
//
// T can have any number of fields. The fields and the columns are paired in
// order, and that must be the order of the elements in ClickHouse. If the type
// from the server has names, they are compared with the name of each field, or
// its db tag, ignoring case and underscores: an insert or select returns an
// error when an element has the name of another field, or a name that could be
// that of two fields. An exact name comes first. A name that no field has is
// allowed. An embedded struct is one field. Fields that are not exported,
// are named _ or have the tag db:"-" have no column: they are not written, and
// are zero when read.
//
// A field has the type of the values of its column (Row and Append). For a
// nullable column it can also be the pointer type (RowP and AppendP), as Score
// is above, which has nil for NULL. It is any for a Variant, Dynamic or JSON.
//
// If T is not a struct, or its fields do not fit the columns, the column keeps
// that error: AppendAny, AppendErr and ValidateInsert return it, and an insert
// or select fails with it before any data is sent or read.
func NewTupleOf[T any](columns ...ColumnCore) *TupleOf[T] {
	c := &TupleOf[T]{Tuple: Tuple{columns: slices.Clone(columns)}}
	if err := c.setFields(); err != nil {
		rows := New[uint8]()
		return &TupleOf[T]{
			Tuple:     Tuple{columns: []ColumnCore{rows}},
			hasOthers: true,
			checked:   true,
			broken: &brokenTuple{
				err:     fmt.Errorf("column.NewTupleOf[%s]: %w", reflect.TypeFor[T](), err),
				columns: columns,
				rows:    rows,
			},
		}
	}
	return c
}

// setFields pairs the fields of T with the columns.
func (c *TupleOf[T]) setFields() error {
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		return fmt.Errorf("%s is not a struct", t)
	}
	var fields []reflect.StructField
	var names, elements []string
	for f := range t.Fields() {
		element, ok := elementName(&f)
		if !ok {
			continue
		}
		fields = append(fields, f)
		names = append(names, f.Name)
		elements = append(elements, element)
	}
	if len(fields) == 0 {
		return fmt.Errorf("%s has no fields for columns", t)
	}
	if len(fields) != len(c.columns) {
		return fmt.Errorf("%s has %d fields for columns (%s), but the number of columns is %d",
			t, len(fields), strings.Join(names, ", "), len(c.columns))
	}

	c.fields = make([]tupleField, len(fields))
	c.hasOthers = len(fields) != t.NumField()
	var wrong []string
	fieldOf := make(map[ColumnCore]int) // the first field each column is in
	for i, col := range c.columns {
		f := &fields[i]
		columns := columnsIn(col)
		if slices.ContainsFunc(columns, isNilColumn) {
			wrong = append(wrong, fmt.Sprintf("the column of field %s is nil", f.Name))
			continue
		}
		j, twice := firstField(fieldOf, columns, i)
		if j != i {
			wrong = append(wrong, fmt.Sprintf("fields %s and %s have the same column", fields[j].Name, f.Name))
			continue
		}
		if twice {
			wrong = append(wrong, fmt.Sprintf("the column of field %s has the same column twice", f.Name))
			continue
		}
		inner := unwrapTuple1(col)
		field := newTupleField(inner, f)
		c.onHeap = c.onHeap || field.reflected
		if field.read == nil {
			wrong = append(wrong, fmt.Sprintf("field %s is %s, but its column %T has values of type %s",
				f.Name, f.Type, col, fieldTypes(col)))
			continue
		}
		field.element = elements[i]
		field.setChecks(f.Type)
		c.fields[i] = field
		c.scans = c.scans || field.scans
		c.nulls = c.nulls || hidesNull(inner)
		c.checked = c.checked || c.onHeap || field.canRefuse || field.custom
	}
	if len(wrong) > 0 {
		return errors.New(strings.Join(wrong, "; "))
	}
	return nil
}

// newTupleField returns the field f with its column, without a read if col does not
// have the type of f.
func newTupleField(col ColumnCore, f *reflect.StructField) tupleField {
	access := col.fieldAccessFor(col, f.Type)
	reflected := access.read == nil
	if reflected {
		access = reflectAccess(col, f.Type)
	}
	return tupleField{
		fieldAccess: access,
		col:         col,
		name:        f.Name,
		offset:      f.Offset,
		typ:         f.Type,
		custom:      isCustomColumn(col),
		reflected:   reflected,
	}
}

// elementName returns the name of the element of a field, or false for a field
// without a column.
func elementName(f *reflect.StructField) (string, bool) {
	name := dbTag(f)
	if name == "" {
		name = f.Name
	}
	return name, f.IsExported() && name != "-"
}

// dbTag returns the name in the db tag of a field: all of it, as the name of an
// element can have a comma.
func dbTag(f *reflect.StructField) string {
	return f.Tag.Get("db")
}

// NewNestedOf create a new nested of Nested(T1,T2,.....,Tn) ClickHouse data type
// for the struct T
//
// this is actually an alias for NewTupleOf[T](T1,T2,.....,Tn).Array()
func NewNestedOf[T any](columns ...ColumnCore) *Array[T] {
	return NewTupleOf[T](columns...).Array()
}

// setChecks finds out how the column can refuse a value of the field, which has
// type t, and whether Scan needs that of the column.
func (f *tupleField) setChecks(t reflect.Type) {
	f.setScans()
	if f.custom {
		return // what is inside can get other values than the field has
	}
	f.hasSize = hasFixedString(f.col)
	f.canRefuse = t.Kind() == reflect.Interface || refusalOf(f.col) != refusesNever
}

// setScans finds out whether Scan needs that of the column. A Tuple2 to Tuple5 is
// scanned by its elements: its own Scan goes by their names when those are Col1 to ColN,
// and Row does not.
func (f *tupleField) setScans() {
	if f.reflected {
		return // Scan can be that of the column inside, for another type
	}
	if nested, ok := f.col.(interface{ hasScans() bool }); ok {
		f.scans = nested.hasScans()
		return
	}
	f.scans = holdsInterface(f.typ)
	tuple, ok := f.col.(interface{ Columns() []ColumnCore })
	if !ok || f.custom || f.typ.Kind() != reflect.Struct {
		return
	}
	for i, col := range tuple.Columns() {
		sf := f.typ.Field(i)
		element := newTupleField(unwrapTuple1(col), &sf)
		element.setScans()
		f.elements = append(f.elements, element)
		f.scans = f.scans || element.scans
	}
}

// hasFixedString reports whether there is a FixedString in col.
func hasFixedString(col ColumnCore) bool {
	switch c := col.(type) {
	case *Variant:
		return slices.ContainsFunc(c.columns, hasFixedString)
	case *Dynamic:
		return !c.withDynamicColumn && slices.ContainsFunc(c.variant.columns, hasFixedString)
	case interface{ fixedSize() int }:
		return true
	case interface{ Column() ColumnCore }: // an Array
		return hasFixedString(c.Column())
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, value := c.keyAndValue()
		return hasFixedString(key) || hasFixedString(value)
	case interface{ Columns() []ColumnCore }: // a Tuple
		return slices.ContainsFunc(c.Columns(), hasFixedString)
	}
	return false
}

// firstField returns the first field that has one of the columns of field i, or
// i, and whether one of them is in field i twice. It keeps in fieldOf that they are
// in field i.
func firstField(fieldOf map[ColumnCore]int, columns []ColumnCore, i int) (first int, twice bool) {
	first = i
	for _, col := range columns {
		if !reflect.ValueOf(col).Comparable() {
			continue
		}
		if j, ok := fieldOf[col]; ok {
			first, twice = min(first, j), twice || i == j
		} else {
			fieldOf[col] = i
		}
	}
	return first, twice
}

// columnsIn returns col and all the columns inside of it.
func columnsIn(col ColumnCore) []ColumnCore {
	columns := []ColumnCore{col}
	if isNilColumn(col) {
		return columns
	}
	var inside []ColumnCore
	switch c := col.(type) {
	case *Dynamic:
		if !c.withDynamicColumn {
			inside = c.variant.columns
		}
	case *String:
		inside = []ColumnCore{&c.StringBase} // which its Nullable has
	case interface{ valuesColumn() ColumnCore }: // a Nullable or LowCardinality
		inside = []ColumnCore{c.valuesColumn()}
	case interface{ Column() ColumnCore }: // an Array
		inside = []ColumnCore{c.Column()}
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, value := c.keyAndValue()
		inside = []ColumnCore{key, value}
	case interface{ Columns() []ColumnCore }: // a Tuple or Variant
		inside = c.Columns()
	}
	for _, col := range inside {
		columns = append(columns, columnsIn(col)...)
	}
	return columns
}

// isNilColumn reports whether col is nil, or a nil pointer.
func isNilColumn(col ColumnCore) bool {
	v := reflect.ValueOf(col)
	return !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil()
}

func (c *TupleOf[T]) canRefuse() bool {
	return c.checked
}

// Data get all the data in current block as a slice.
func (c *TupleOf[T]) Data() []T {
	return c.Read(make([]T, 0, c.NumRow()))
}

// Read reads all the data in current block and append to the input.
func (c *TupleOf[T]) Read(value []T) []T {
	start, n := len(value), c.NumRow()
	if n == 0 {
		return value
	}
	if cap(value)-start >= n {
		value = value[:start+n]
		if c.hasOthers {
			clear(value[start:])
		}
	} else {
		value = append(value, make([]T, n)...)
	}
	p := unsafe.Pointer(&value[start])
	for i := range c.fields {
		f := &c.fields[i]
		f.readField(unsafe.Add(p, f.offset), unsafe.Sizeof(value[0]), n)
	}
	return value
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *TupleOf[T]) Row(row int) T {
	if c.onHeap {
		h := new(T)
		readRow(c.fields, unsafe.Pointer(h), row)
		return *h
	}
	var v T
	readRow(c.fields, noescape(unsafe.Pointer(&v)), row)
	return v
}

func readRow(fields []tupleField, p unsafe.Pointer, row int) {
	for i := range fields {
		f := &fields[i]
		f.rowField(unsafe.Add(p, f.offset), row)
	}
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *TupleOf[T]) RowAny(row int) any {
	return c.Row(row)
}

// Scan scans the row into dest: a *T, or what [Tuple.Scan] takes.
//
// In a *T, a field that can hold an any gets what Scan of its column gives, or its
// error. Row gives what Row of the column does: a Decimal in a Variant is a
// [types.Decimal64] and not a float64, and a Dynamic value that cannot be read is
// nil.
func (c *TupleOf[T]) Scan(row int, dest any) error {
	if isNilPointer(dest) {
		return fmt.Errorf("scan dest is a nil %T", dest)
	}
	if c.broken != nil {
		return c.broken.err
	}
	switch d := dest.(type) {
	case *T:
		if c.scans {
			v := new(T)
			if err := scanFields(c.fields, unsafe.Pointer(v), row); err != nil {
				return err
			}
			*d = *v
			if c.nulls {
				clearNulls(c, row, reflect.ValueOf(d).Elem())
			}
			return nil
		}
		*d = c.scanRow(row)
		return nil
	case *any:
		*d = c.scanRow(row)
		return nil
	}
	return c.Tuple.Scan(row, dest)
}

// scanRow is Row, with the zero value for a NULL.
func (c *TupleOf[T]) scanRow(row int) T {
	if c.nulls {
		return withoutNulls(c, row, c.Row(row))
	}
	return c.Row(row)
}

func (c *TupleOf[T]) tupleFields() []tupleField {
	return c.fields
}

func (c *TupleOf[T]) hasScans() bool {
	return c.scans
}

// scanFields scans the row into the zero struct at p.
func scanFields(fields []tupleField, p unsafe.Pointer, row int) error {
	for i := range fields {
		f := &fields[i]
		p := unsafe.Add(p, f.offset)
		var err error
		switch {
		case !f.scans:
			f.rowField(p, row)
		case f.elements != nil:
			err = scanFields(f.elements, p, row)
		default:
			err = f.col.Scan(row, reflect.NewAt(f.typ, p).Interface())
		}
		if err != nil {
			return fmt.Errorf("tuple: scan %s: %w", f.name, err)
		}
	}
	return nil
}

// ScanValue is Scan for a [reflect.Value].
func (c *TupleOf[T]) ScanValue(row int, dest reflect.Value) error {
	if dest.Kind() != reflect.Pointer {
		return fmt.Errorf("scan dest should be a pointer")
	}
	return c.Scan(row, dest.Interface())
}

// Append value for insert
//
// If a field of type any has a value that its column refuses, no row is added,
// and ValidateInsert, and so the insert, fail until the next Reset. AppendAny
// returns that error instead.
func (c *TupleOf[T]) Append(v T) {
	if c.checked {
		if c.broken != nil {
			c.broken.rows.Append(0)
			return
		}
		keepAppendErr(&c.column, c.tryAppend(v))
		return
	}
	p := noescape(unsafe.Pointer(&v))
	for i := range c.fields {
		f := &c.fields[i]
		f.appendField(unsafe.Add(p, f.offset))
	}
}

// tryAppend appends a row, or nothing if a column refuses its value.
func (c *TupleOf[T]) tryAppend(v T) error {
	if c.broken != nil {
		return c.broken.err
	}
	p := noescape(unsafe.Pointer(&v))
	if c.onHeap {
		h := new(T)
		*h = v
		p = unsafe.Pointer(h)
	}
	for i := range c.fields {
		f := &c.fields[i]
		if err := f.tryAppend(unsafe.Add(p, f.offset)); err != nil {
			removeLast(c.columns[:i]...)
			return fmt.Errorf("could not append field %s: %w", f.name, err)
		}
	}
	return nil
}

// AppendMulti value for insert
func (c *TupleOf[T]) AppendMulti(v ...T) {
	for i := range v {
		c.Append(v[i])
	}
}

// tryAppend appends the field at p, or returns why its column refuses it.
func (f *tupleField) tryAppend(p unsafe.Pointer) error {
	switch {
	case f.custom:
		return tryCustom(f.col, 1, func() error {
			f.appendField(p)
			return nil
		})
	case f.canRefuse:
		return f.tryField(p)
	}
	f.appendField(p)
	return nil
}

// tryAppendAny is tryAppend for a value that AppendAny of the column converts.
func (f *tupleField) tryAppendAny(v any) error {
	if f.custom {
		return tryCustom(f.col, 1, func() error { return f.col.AppendAny(v) })
	}
	return f.col.AppendAny(v)
}

func (c *TupleOf[T]) canAppend(value any) bool {
	if _, ok, isRow := c.fixedStringSize(value); isRow {
		return ok
	}
	if c.broken != nil || !c.Tuple.canAppend(value) {
		return false
	}
	items := reflect.ValueOf(value)
	for i, col := range c.columns {
		// A Map takes one of its own type without a look at the strings in it.
		if n, ok := fixedStringSize(col, items.Index(i).Interface()); n > 0 || !ok && !holdsCustomColumn(col) {
			return false
		}
	}
	return true
}

// appendsExactly reports a T or *T: other columns, such as JSON, take any struct.
func (c *TupleOf[T]) appendsExactly(value any) bool {
	_, ok, _ := c.fixedStringSize(value)
	return ok
}

// fixedStringSize is the function fixedStringSize for a T or *T, and has isRow
// false for another value.
func (c *TupleOf[T]) fixedStringSize(value any) (size int, ok, isRow bool) {
	p, isRow := value.(*T)
	if v, isValue := value.(T); isValue {
		p, isRow = &v, true
	}
	if !isRow || p == nil {
		return 0, false, false
	}
	for i := range c.fields {
		f := &c.fields[i]
		if !f.canRefuse && !f.hasSize {
			continue
		}
		n, ok := fixedStringSize(f.col, f.fieldValue(unsafe.Add(unsafe.Pointer(p), f.offset)))
		if !ok && !holdsCustomColumn(f.col) {
			return 0, false, true
		}
		size = max(size, n)
	}
	return size, true, true
}

// AppendAny appends a T, a *T, or a slice with a value for each element.
func (c *TupleOf[T]) AppendAny(value any) error {
	if c.broken != nil {
		return c.broken.err
	}
	switch v := value.(type) {
	case *T:
		if v == nil {
			return fmt.Errorf("cannot append a nil %T to a non-nullable column", value)
		}
		return c.tryAppend(*v)
	case T:
		return c.tryAppend(v)
	}
	return c.appendList(value)
}

// appendList appends a row of the values in a slice, or nothing if a column
// refuses its value.
func (c *TupleOf[T]) appendList(value any) error {
	items := reflect.ValueOf(value)
	if items.Kind() != reflect.Slice {
		return fmt.Errorf("value is not a slice")
	}
	if items.Len() != len(c.fields) {
		return fmt.Errorf("value length is not equal to columns length")
	}
	for i := range c.fields {
		item := items.Index(i).Interface()
		if err := c.fields[i].tryAppendAny(item); err != nil {
			removeLast(c.columns[:i]...)
			return fmt.Errorf("cannot append %dth item to tuple %T: %w", i, item, err)
		}
	}
	return nil
}

// ReadHeader reads header data from reader.
// it uses internally
func (c *TupleOf[T]) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	if c.broken != nil {
		return c.broken.err
	}
	c.appendErr = nil
	return c.Tuple.ReadHeader(r, serverInfo)
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *TupleOf[T]) ReadRaw(num int) error {
	if c.broken != nil {
		return c.broken.err
	}
	return c.Tuple.ReadRaw(num)
}

// SetColumnHeader set the type of the column, and checks the names in it.
func (c *TupleOf[T]) SetColumnHeader(ch ColumnHeader) error {
	if c.broken != nil {
		c.columnHeader = ch
		return c.broken.err
	}
	err := c.Tuple.SetColumnHeader(ch)
	if err != nil && (!isInvalidType(err) || !helper.IsTuple(helper.FilterSimpleAggregate(ch.ChType))) {
		return err
	}
	if !bytes.Equal(c.namesOf, c.typesOf) {
		c.namesOf, c.namesErr = c.typesOf, c.checkNames()
	}
	if c.namesErr != nil {
		// It says more than that the types differ.
		return c.namesErr
	}
	return err
}

// checkNames returns an error if an element has the name of another field.
func (c *TupleOf[T]) checkNames() error {
	if len(c.elementTypes) != len(c.fields) {
		return nil
	}
	elements, fields := make([]string, len(c.fields)), make([]string, len(c.fields))
	for i := range c.fields {
		elements[i], fields[i] = string(c.elementTypes[i].Name), c.fields[i].element
	}
	if err := helper.CheckTupleNames(elements, fields, reflect.TypeFor[T]().String()); err != nil {
		return fmt.Errorf("%s: %w", strings.TrimSpace("tuple "+string(c.columnHeader.Name)), err)
	}
	return nil
}

// FullType returns the type the columns make.
func (c *TupleOf[T]) FullType() string {
	if c.broken == nil {
		return c.Tuple.FullType()
	}
	types := make([]string, len(c.broken.columns))
	for i, col := range c.broken.columns {
		types[i] = "Nothing"
		if !slices.ContainsFunc(columnsIn(col), isNilColumn) {
			types[i] = col.FullType()
		}
	}
	return strings.TrimSpace(string(c.columnHeader.Name) + " Tuple(" + strings.Join(types, ", ") + ")")
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *TupleOf[T]) Reset() {
	c.appendErr = nil
	c.Tuple.Reset()
}

func (c *TupleOf[T]) ValidateInsert() error {
	if err := c.AppendErr(); err != nil {
		return err
	}
	return c.Tuple.ValidateInsert()
}

// AppendErr returns the error of a T that does not fit the columns, which Reset
// does not clear, or of a row that was refused.
func (c *TupleOf[T]) AppendErr() error {
	if c.broken != nil {
		return c.broken.err
	}
	return c.appendErr
}

// Array return a Array type for this column
func (c *TupleOf[T]) Array() *Array[T] {
	return NewArray[T](c)
}

// Elem returns the column in arrayLevel arrays.
func (c *TupleOf[T]) Elem(arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return NewArrayBase(c).elem(arrayLevel - 1)
	}
	return c
}

// noescape hides p from escape analysis, so the value it points to can stay on
// the stack. A fieldAccess does not keep it.
//
// It is NoEscape of internal/abi. The result must be a conversion to
// unsafe.Pointer: only then does the pointer follow a stack that moves.
//
//go:nosplit
//go:nocheckptr
func noescape(p unsafe.Pointer) unsafe.Pointer {
	x := uintptr(p)
	return unsafe.Pointer(x ^ 0) //nolint:staticcheck
}
