package column

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// TupleStruct is the interface for typed tuple columns that map to a Go struct.
type TupleStruct[T any] interface {
	Column[T]
	Array() *Array[T]
}

// Tuple is a column of Tuple(T1,T2,.....,Tn) ClickHouse data type
//
// this is actually a group of columns. it doesn't have any method for read or write data
type Tuple struct {
	column
	// noColumns is the error of a tuple made without columns. It has one that is
	// not used, so that the methods that need the first are safe.
	noColumns error
	isNamed   bool
	isEmpty   bool
	refusal   refusal
	// escapeNames is set when JSON needs one of the names escaped.
	escapeNames bool
	columns     []ColumnCore
	// elementTypes are the element types split from typesOf, a copy of the
	// type they point into, kept so the header of each block of the same
	// type is set without splitting it again.
	elementTypes []helper.ColumnData
	typesOf      []byte
}

// NewTuple create a new tuple of Tuple(T1,T2,.....,Tn) ClickHouse data type
//
// this is actually a group of columns. it doesn't have any method for read or write data
//
// If there are no columns, the tuple keeps that error: AppendAny, AppendErr and
// ValidateInsert return it, and an insert or select fails with it before any data
// is sent or read.
func NewTuple(columns ...ColumnCore) *Tuple {
	if len(columns) < 1 {
		return &Tuple{
			columns:   []ColumnCore{New[uint8]()},
			noColumns: errors.New("column.NewTuple: a tuple must have at least one column"),
		}
	}
	return &Tuple{
		columns: columns,
	}
}

// NumRow return number of row for this block
func (c *Tuple) NumRow() int {
	return c.columns[0].NumRow()
}

// Array return a Array type for this column
func (c *Tuple) Array() *ArrayBase {
	return NewArrayBase(c)
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *Tuple) Reset() {
	for _, col := range c.columns {
		col.Reset()
	}
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *Tuple) SetWriteBufferSize(row int) {
	for _, col := range c.columns {
		col.SetWriteBufferSize(row)
	}
}

// gather replaces the rows by the rows idx names, in order; -1 is the
// default of each element.
func (c *Tuple) gather(idx []int) {
	for _, col := range c.columns {
		col.gather(idx)
	}
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *Tuple) ReadRaw(num int) error {
	if c.noColumns != nil {
		return c.noColumns
	}
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	for i, col := range c.columns {
		err := col.ReadRaw(num)
		if err != nil {
			return fmt.Errorf("tuple: read column index %d: %w", i, err)
		}
		if n := col.NumRow(); n != num {
			return fmt.Errorf("tuple: column index %d has %d rows, want %d: %w", i, n, num, io.ErrUnexpectedEOF)
		}
	}
	return nil
}

// ReadHeader reads header data from reader.
// it uses internally
func (c *Tuple) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	if c.noColumns != nil {
		return c.noColumns
	}
	err := c.column.ReadHeader(r, serverInfo)
	if err != nil {
		return err
	}

	for i, col := range c.columns {
		err := col.ReadHeader(r, serverInfo)
		if err != nil {
			return fmt.Errorf("tuple: read column header index %d: %w", i, err)
		}
	}

	return nil
}

func (c *Tuple) Row(row int) any {
	if c.isEmpty {
		return nil
	}
	ret := make([]any, len(c.columns))
	for i, col := range c.columns {
		ret[i] = col.RowAny(row)
	}
	return ret
}

func (c *Tuple) RowAny(row int) any {
	return c.Row(row)
}

func (c *Tuple) Scan(row int, dest any) error {
	return c.ScanValue(row, reflect.ValueOf(dest))
}

func (c *Tuple) ScanValue(row int, dest reflect.Value) error {
	if c.noColumns != nil {
		return c.noColumns
	}
	if dest.Kind() != reflect.Pointer {
		return fmt.Errorf("scan dest should be a pointer")
	}
	if c.isEmpty {
		if dest.IsNil() {
			return fmt.Errorf("scan dest is a nil %s", dest.Type())
		}
		switch t := dest.Elem().Type(); t.Kind() {
		case reflect.Map:
			dest.Elem().Set(reflect.MakeMap(t))
		case reflect.Slice:
			dest.Elem().Set(reflect.MakeSlice(t, 0, 0))
		case reflect.Interface:
			dest.Elem().SetZero()
		case reflect.Struct:
			if isTupleN(t) && isTypesTuple(t) {
				return fmt.Errorf("tuple: scan: %s has %d fields for 0 elements", t, t.NumField())
			}
		}
		return nil
	}
	switch dest.Elem().Kind() {
	case reflect.Struct:
		return c.scanStruct(row, dest)
	case reflect.Map:
		return c.scanMap(row, dest)
	case reflect.Slice:
		return c.scanSlice(row, dest)
	case reflect.Interface:
		if dest.Elem().NumMethod() == 0 {
			dest.Elem().Set(reflect.ValueOf(c.RowAny(row)))
			return nil
		}
		return fmt.Errorf("tuple: scan: unsupported type %s", dest.Elem().Kind())
	default:
		return fmt.Errorf("tuple: scan: unsupported type %s", dest.Elem().Kind())
	}
}

func (c *Tuple) scanMap(row int, val reflect.Value) error {
	if val.Elem().Type().Key().Kind() != reflect.String {
		return fmt.Errorf("tuple: scan: map key should be string")
	}
	t := val.Elem().Type()
	m := reflect.MakeMapWithSize(t, len(c.columns))
	for i, col := range c.columns {
		colName := string(col.Name())
		if colName == "" {
			colName = strconv.Itoa(i)
		}
		item := reflect.New(t.Elem())
		if err := col.Scan(row, item.Interface()); err != nil {
			return fmt.Errorf("tuple: scan %s: %w", colName, err)
		}
		m.SetMapIndex(reflect.ValueOf(colName).Convert(t.Key()), item.Elem())
	}
	val.Elem().Set(m)
	return nil
}

func (c *Tuple) scanStruct(row int, val reflect.Value) error {
	if t := val.Type().Elem(); isTupleN(t) && row < c.NumRow() && c.scansByOrder(t) {
		return c.scanByOrder(row, val.Elem())
	}
	for i, col := range c.columns {
		colName := string(col.Name())
		if colName == "" {
			colName = strconv.Itoa(i)
		}
		sField, ok := getStructFieldValue(val.Elem(), colName)
		if !ok {
			continue
		}

		err := col.Scan(row, sField.Addr().Interface())
		if err != nil {
			return fmt.Errorf("tuple: scan %s: %w", colName, err)
		}
	}
	return nil
}

// scansByOrder reports whether Scan into t, a struct for which isTupleN is true, goes by
// the order of the elements and not by their names. One of the package types does but for
// hasFieldNames. Another one can have its names from the server, so one name is enough.
func (c *Tuple) scansByOrder(t reflect.Type) bool {
	n := t.NumField()
	inOrder, found := n == len(c.columns), false
	for i, col := range c.columns {
		field := tupleNField(col.Name())
		inOrder, found = inOrder && field == i, found || field >= 0 && field < n
	}
	if inOrder || !found {
		return true // for both
	}
	return isTypesTuple(t) && (n != len(c.columns) || !c.hasFieldNames())
}

// scanByOrder scans the row into a struct for which isTupleN is true.
func (c *Tuple) scanByOrder(row int, dest reflect.Value) error {
	if n := dest.NumField(); n != len(c.columns) {
		return fmt.Errorf("tuple: scan: %s has %d fields for %d elements", dest.Type(), n, len(c.columns))
	}
	for i, col := range c.columns {
		field := dest.Field(i)
		if field.Kind() != reflect.Struct {
			field.SetZero() // Scan of a NULL does not change it
		}
		if col.onlyColumn() != nil {
			col = tuple1ColumnFor(col, field.Type())
		}
		if err := col.Scan(row, field.Addr().Interface()); err != nil {
			return fmt.Errorf("tuple: scan %d: %w", i, err)
		}
	}
	return nil
}

func (c *Tuple) scanSlice(row int, val reflect.Value) error {
	list := reflect.MakeSlice(val.Elem().Type(), len(c.columns), len(c.columns))
	items := itemScanner{t: list.Type().Elem()}
	for i, col := range c.columns {
		item, err := items.scan(col, row)
		if err != nil {
			return fmt.Errorf("tuple: scan %d: %w", i, err)
		}
		list.Index(i).Set(item)
	}
	val.Elem().Set(list)
	return nil
}

func getStructFieldValue(field reflect.Value, name string) (reflect.Value, bool) {
	for sf, v := range field.Fields() {
		if dbTag(&sf) == name {
			return v, true
		}
		if tag := sf.Tag.Get("json"); tag == name {
			return v, true
		}
	}
	sField := field.FieldByName(name)
	return sField, sField.IsValid()
}

// Column returns the all sub columns
func (c *Tuple) Columns() []ColumnCore {
	if c.noColumns != nil {
		return nil
	}
	return c.columns
}

var emptyTypeColumns = []helper.ColumnData{
	{ChType: []byte("Nothing")},
}

func (c *Tuple) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	if c.noColumns != nil {
		return c.noColumns
	}
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if helper.IsPoint(chType) {
		chType = helper.PointMainTypeStr
	}

	if !helper.IsTuple(chType) {
		return &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}

	if c.typesOf == nil || !bytes.Equal(c.typesOf, chType) {
		of := bytes.Clone(chType)
		elements, err := helper.TypesInParentheses(of[helper.LenTupleStr : len(of)-1])
		if err != nil {
			return fmt.Errorf("tuple invalid types %w", err)
		}
		c.elementTypes, c.typesOf = elements, of
		c.escapeNames = slices.ContainsFunc(elements, func(t helper.ColumnData) bool {
			return len(helper.AppendJSONSting(nil, true, t.Name)) != len(t.Name)
		})
	}
	columnsTuple := c.elementTypes
	isEmpty := len(columnsTuple) == 0
	if isEmpty {
		columnsTuple = emptyTypeColumns
	}
	if len(columnsTuple) != len(c.columns) {
		//nolint:err113
		return fmt.Errorf("columns number for %s (%s) is not equal to tuple columns number: %d != %d",
			string(c.columnHeader.Name),
			string(c.Type()),
			len(columnsTuple),
			len(c.columns),
		)
	}

	c.isEmpty = isEmpty
	c.isNamed = false
	otherType, same := false, true // returned after all columns know their type
	for i, col := range c.columns {
		if len(columnsTuple[i].Name) != 0 {
			c.isNamed = true
		}
		header := ColumnHeader{
			ChType: columnsTuple[i].ChType,
			Name:   columnsTuple[i].Name,
		}
		if ch.elements != nil && i < len(*ch.elements) {
			header.IsSparse = (*ch.elements)[i].IsSparse
			header.elements = (*ch.elements)[i].elements
		}
		if err := col.SetColumnHeader(header); err != nil {
			if !isInvalidType(err) {
				return fmt.Errorf("tuple: set column header index %d: %w", i, err)
			}
			otherType, same = true, same && sameLayout(err)
		}
	}
	if otherType {
		return &ErrInvalidType{
			sameLayout: same,
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	return nil
}

// AppendErr returns the error of a tuple made without columns, which Reset does
// not clear, or of a row that was refused.
func (c *Tuple) AppendErr() error {
	if c.noColumns != nil {
		return c.noColumns
	}
	return c.appendErr
}

func (c *Tuple) ValidateInsert() error {
	if c.noColumns != nil {
		return c.noColumns
	}
	for _, col := range c.columns {
		if err := col.ValidateInsert(); err != nil {
			if !isInvalidType(err) {
				return err
			}
			return &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				chconnType: c.chconnType(),
				goToChType: c.structType(),
			}
		}
	}
	return nil
}

func (c *Tuple) structType() string {
	var str strings.Builder
	str.WriteString(helper.TupleStr)
	for _, col := range c.columns {
		str.WriteString(col.structType())
		str.WriteString(",")
	}
	result := str.String()
	return result[:len(result)-1] + ")"
}

func (c *Tuple) chconnType() string {
	var chConn strings.Builder
	chConn.WriteString("column.Tuple(")
	for _, col := range c.columns {
		chConn.WriteString(col.chconnType())
		chConn.WriteString(", ")
	}
	result := chConn.String()
	return result[:len(result)-2] + ")"
}

func (c *Tuple) hidesNull() bool { return slices.ContainsFunc(c.columns, ColumnCore.hidesNull) }

func (c *Tuple) canRefuse() bool {
	return c.refusal != refusesNever && c.findRefusal()
}

func (c *Tuple) findRefusal() bool {
	if c.refusal == refusalUnknown {
		c.refusal = refusalOf(c.columns...)
	}
	return c.refusal == refusesValues ||
		c.refusal == refusalVaries && slices.ContainsFunc(c.columns, ColumnCore.canRefuse)
}

// hasFieldNames reports whether the names of the elements are those of the fields of
// a types.TupleN, Col1 to ColN, each once and in another order. Scan finds the fields
// by name then.
func (c *Tuple) hasFieldNames() bool {
	n := len(c.columns)
	var seen [len(tupleNFields)]bool
	sorted := true
	for at, col := range c.columns {
		i := tupleNField(col.Name())
		if i < 0 || i >= n || seen[i] {
			return false
		}
		seen[i] = true
		sorted = sorted && i == at
	}
	return !sorted
}

var tupleNFields = [...]string{"Col1", "Col2", "Col3", "Col4", "Col5"}

// tupleNField returns the index of name in tupleNFields, or -1.
func tupleNField(name []byte) int {
	if len(name) != 4 || string(name[:3]) != "Col" || name[3] < '1' || name[3] > '5' {
		return -1
	}
	return int(name[3] - '1')
}

// isTupleN reports whether the struct t has the fields of types.Tuple2 to
// types.Tuple5: Col1 to ColN without a tag.
func isTupleN(t reflect.Type) bool {
	n := t.NumField()
	if n < 2 || n > len(tupleNFields) {
		return false
	}
	for i, name := range tupleNFields[:n] {
		if f := t.Field(i); f.Name != name || f.Tag != "" {
			return false
		}
	}
	return true
}

// isTypesTuple reports whether t, for which isTupleN is true, is of the package types.
func isTypesTuple(t reflect.Type) bool {
	return t.PkgPath() == reflect.TypeFor[types.Point]().PkgPath()
}

// scanElement scans the element of a typed tuple into its field. One that can
// hold an any goes by Scan, which converts the values and has their errors.
func scanElement[T any](c *innerColumn[T], row int, dest *T) error {
	if t1, ok := c.col.(*Tuple1[T]); ok {
		return scanElement(&t1.col1, row, dest) // its values are those of its column
	}
	if t := reflect.TypeFor[T](); (t.Kind() == reflect.Struct || holdsInterface(t)) && !c.custom {
		if t.Kind() != reflect.Struct {
			*dest = *new(T) // Scan of a NULL does not change it
		}
		return c.col.Scan(row, dest)
	}
	*dest = c.col.Row(row)
	if c.nulls != nil {
		c.nulls(unsafe.Pointer(dest), row)
	}
	return nil
}

// isCustomColumn reports whether the type of col is not one of this package. Its
// values can have another type than those of the column that it embeds.
func isCustomColumn(col ColumnCore) bool {
	return isCustomType(unwrapTuple1(col))
}

func isCustomType(col ColumnCore) bool {
	t := reflect.TypeOf(col)
	return t != nil && (t.Kind() != reflect.Pointer || t.Elem().PkgPath() != reflect.TypeFor[Tuple]().PkgPath())
}

// holdsCustomColumn reports whether there is one in an Array or Map.
func holdsCustomColumn(col ColumnCore) bool {
	switch c := unwrapTuple1(col).(type) {
	case interface{ Column() ColumnCore }: // an Array
		return isCustomColumn(c.Column()) || holdsCustomColumn(c.Column())
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, value := c.keyAndValue()
		return isCustomColumn(key) || isCustomColumn(value) || holdsCustomColumn(key) || holdsCustomColumn(value)
	}
	return false
}

// elementSizes is fixedStringSize of the elements of a typed tuple: a Dynamic or
// FixedString can refuse the value of its field.
func elementSizes(columns []ColumnCore, values ...any) (size int, ok bool) {
	for i, col := range columns {
		if isCustomColumn(col) {
			continue
		}
		n, ok := fixedStringSize(col, values[i])
		if !ok && !holdsCustomColumn(col) {
			return 0, false
		}
		size = max(size, n)
	}
	return size, true
}

func (c *Tuple) canAppend(value any) bool {
	if c.noColumns != nil {
		return false
	}
	sliceVal := reflect.ValueOf(value)
	if sliceVal.Kind() != reflect.Slice {
		return false
	}

	if sliceVal.Len() != len(c.columns) {
		return false
	}

	for i := 0; i < sliceVal.Len(); i++ {
		item := sliceVal.Index(i).Interface()
		if !c.columns[i].canAppend(item) {
			return false
		}
	}

	return true
}

func (c *Tuple) AppendAny(value any) error {
	if c.noColumns != nil {
		return c.noColumns
	}
	sliceVal := reflect.ValueOf(value)
	if sliceVal.Kind() != reflect.Slice {
		return fmt.Errorf("value is not a slice")
	}

	if sliceVal.Len() != len(c.columns) {
		return fmt.Errorf("value length is not equal to columns length")
	}

	for i := 0; i < sliceVal.Len(); i++ {
		item := sliceVal.Index(i).Interface()
		err := c.columns[i].AppendAny(item)
		if err != nil {
			removeLast(c.columns[:i]...)
			return fmt.Errorf("cannot append %dth item to tuple %T: %w", i, item, err)
		}
	}

	return nil
}

// removeLast removes the last row of the columns: what a tuple that was refused
// left in them.
func removeLast(columns ...ColumnCore) {
	for _, col := range columns {
		col.Remove(col.NumRow() - 1)
	}
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *Tuple) WriteTo(w io.Writer) (int64, error) {
	var n int64
	for i, col := range c.columns {
		nw, err := col.WriteTo(w)
		if err != nil {
			return n, fmt.Errorf("tuple: write column index %d: %w", i, err)
		}
		n += nw
	}
	return n, nil
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *Tuple) HeaderWriter(w *readerwriter.Writer) {
	for _, col := range c.columns {
		col.HeaderWriter(w)
	}
}

func (c *Tuple) Elem(arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return c.Array().elem(arrayLevel - 1)
	}
	return c
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *Tuple) Remove(n int) {
	for _, col := range c.columns {
		col.Remove(n)
	}
}

func (c *Tuple) Delete(start, end int) {
	for _, col := range c.columns {
		col.Delete(start, end)
	}
}

func (c *Tuple) DeleteFunc(del func(row int) bool) {
	n := c.NumRow()
	if n == 0 {
		return
	}
	c.startBatchDelete()
	for i := range n {
		if !del(i) {
			c.batchDeleteKeep(i, i+1)
		}
	}
	c.endBatchDelete()
}

func (c *Tuple) startBatchDelete() {
	for _, col := range c.columns {
		col.startBatchDelete()
	}
}

func (c *Tuple) batchDeleteKeep(start, end int) {
	for _, col := range c.columns {
		col.batchDeleteKeep(start, end)
	}
}

func (c *Tuple) endBatchDelete() {
	for _, col := range c.columns {
		col.endBatchDelete()
	}
}

func (c *Tuple) FullType() string {
	var chType string
	if len(c.columnHeader.Name) == 0 {
		chType = "Tuple("
	} else {
		chType = string(c.columnHeader.Name) + " Tuple("
	}
	if c.noColumns != nil {
		return chType + ")"
	}
	for _, col := range c.columns {
		elem, name := col.FullType(), string(col.Name())
		if name != "" {
			elem = helper.QuoteName(name) + strings.TrimPrefix(elem, name)
		}
		chType += elem + ", "
	}
	return chType[:len(chType)-2] + ")"
}

func (c *Tuple) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if c.isNamed {
		b = append(b, '{')
	} else {
		b = append(b, '[')
	}

	for i, col := range c.columns {
		if c.isNamed {
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			if c.escapeNames {
				b = helper.AppendJSONSting(b, true, col.Name())
			} else {
				b = append(b, col.Name()...)
			}
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			b = append(b, ':')
		}
		b = col.ToJSON(row, ignoreDoubleQuotes, b)
		if i < len(c.columns)-1 {
			b = append(b, ',')
		}
	}

	if c.isNamed {
		b = append(b, '}')
	} else {
		b = append(b, ']')
	}
	return b
}

func (c *Tuple) writeBinaryDataTo(w *readerwriter.Writer) {
	if c.isNamed {
		w.Uint8(uint8(helper.BinaryTypeIndexNamedTuple))
	} else {
		w.Uint8(uint8(helper.BinaryTypeIndexUnnamedTuple))
	}
	w.Uvarint(uint64(len(c.columns)))
	for _, col := range c.columns {
		if c.isNamed {
			w.ByteString(col.Name())
		}
		col.writeBinaryDataTo(w)
	}
}
