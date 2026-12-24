package column

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// ColumnCore is the base interface that all column types implement.
// It provides low-level operations for reading, writing, and manipulating column data
// used by the ClickHouse native protocol.
type ColumnCore interface {
	ReadRaw(num int) error
	ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error
	HeaderWriter(*readerwriter.Writer)
	WriteTo(io.Writer) (int64, error)
	NumRow() int
	Reset()
	SetType(v []byte)
	SetColumnHeader(ColumnHeader) error
	Type() []byte
	SetName(v []byte)
	Name() []byte
	ValidateInsert() error
	structType() string
	chconnType() string
	SetWriteBufferSize(int)
	RowAny(int) any
	Scan(row int, dest any) error
	AppendAny(any) error
	canAppend(any) bool
	canRefuse() bool
	// appendsExactly tells a value of the column's own Go type from one it only
	// converts.
	appendsExactly(value any) bool
	FullType() string
	Remove(n int)
	Delete(start, end int)
	DeleteFunc(del func(row int) bool)
	startBatchDelete()
	batchDeleteKeep(start, end int)
	endBatchDelete()
	ToJSON(row int, stringQuotes bool, b []byte) []byte
	setLocationInParent(locationInParent int)
	getLocationInParent() uint8
	setVariantParent(p *Variant)
	writeBinaryDataTo(w *readerwriter.Writer)
	appendRowBinary(b []byte, row int) ([]byte, error)
	gather(idx []int)
	// fieldAccessFor returns how a TupleOf moves the values of self, which is the
	// column or one that embeds it, to and from fields of type t.
	fieldAccessFor(self ColumnCore, t reflect.Type) fieldAccess
}

// Column is a generic interface for typed ClickHouse columns.
// It extends [ColumnCore] with type-safe data access methods for reading and appending values.
type Column[T any] interface {
	ColumnCore
	// Data returns the rows of the current block. For a column of numbers it is the memory of the
	// column, which the next block overwrites: copy the slice or use Read to keep the values.
	Data() []T
	Read([]T) []T
	Row(int) T
	Append(T)
	AppendMulti(...T)
}

// NullableColumn extends [Column] with nullable value support.
// It wraps values as pointers where nil represents a ClickHouse NULL.
type NullableColumn[T any] interface {
	Column[T]
	DataP() []*T
	ReadP([]*T) []*T
	RowP(int) *T
	AppendP(*T)
	AppendMultiP(...*T)
	RowIsNil(row int) bool
}

type column struct {
	r                *readerwriter.Reader
	columnHeader     ColumnHeader
	LocationInParent uint8
	variantParent    *Variant
	hasVariantParent bool
	appendErr        error
	// kindRows and kindBytes are reused while a column in the Sparse or
	// Replicated serialization is read.
	kindRows  []int
	kindBytes []byte
}

// The serialization kinds of a column, as a column header names them.
const (
	serializationKindDefault            = 0
	serializationKindSparse             = 1
	serializationKindDetached           = 2
	serializationKindDetachedOverSparse = 3
	serializationKindReplicated         = 4
	// serializationKindCombination is followed by the number of kinds in the
	// stack, then each kind of the stack as a kindStack value.
	serializationKindCombination = 5
)

// The kinds of a combination, innermost first; a stack always starts with
// the default one, and Sparse can sit inside Replicated.
const (
	kindStackDefault    = 0
	kindStackSparse     = 1
	kindStackReplicated = 3
)

// ColumnHeader holds the metadata for a column as received from the ClickHouse server.
type ColumnHeader struct {
	ChType   []byte
	Name     []byte
	IsSparse bool
	// isReplicated is set for a column in the Replicated serialization: its
	// distinct rows, then which of them each row repeats.
	isReplicated bool
	// elements holds the serialization of each element of a Tuple column that
	// has a custom one; it is nil otherwise.
	elements *[]ColumnHeader
	// kinds keeps the element headers between blocks, so a header read again
	// for a block of the same Tuple type allocates nothing.
	kinds *tupleKinds
}

// tupleKinds are the headers of the elements of a Tuple, split from of, a copy
// of its type that their types point into.
type tupleKinds struct {
	of       []byte
	elements []ColumnHeader
}

// ClearSerializationKinds sets the serialization of a column that has no
// custom one. It keeps what lets ReadSerializationKinds read the header of the
// next block without allocating.
//
// NOTE: its for internal use only
func (h *ColumnHeader) ClearSerializationKinds() {
	h.IsSparse, h.isReplicated, h.elements = false, false, nil
}

// ReadSerializationKinds reads the serialization of a column that has a custom
// one, after its ChType: one kind and, for a Tuple, the kinds of each element.
//
// NOTE: its for internal use only
func (h *ColumnHeader) ReadSerializationKinds(r *readerwriter.Reader) error {
	return h.readSerializationKinds(r, true)
}

func (h *ColumnHeader) readSerializationKinds(r *readerwriter.Reader, topLevel bool) error {
	kind, err := r.ReadByte()
	if err != nil {
		return fmt.Errorf("read serialization kind: %w", err)
	}
	h.ClearSerializationKinds()
	switch kind {
	case serializationKindDefault:
	case serializationKindSparse:
		h.IsSparse = true
	case serializationKindReplicated:
		h.isReplicated = true
	case serializationKindCombination:
		if err := h.readKindStack(r); err != nil {
			return err
		}
	case serializationKindDetached, serializationKindDetachedOverSparse:
		// Servers detach columns only for one another.
		//nolint:err113
		return fmt.Errorf("unsupported serialization kind %d (detached) of type %s", kind, h.ChType)
	default:
		//nolint:err113
		return fmt.Errorf("unsupported serialization kind %d of type %s", kind, h.ChType)
	}
	// Only a whole column is replicated, never an element of a Tuple.
	if h.isReplicated && !topLevel {
		//nolint:err113
		return fmt.Errorf("replicated serialization of tuple element of type %s", h.ChType)
	}

	chType := helper.FilterSimpleAggregate(h.ChType)
	if helper.IsPoint(chType) {
		chType = helper.PointMainTypeStr
	}
	if !helper.IsTuple(chType) {
		return nil
	}
	// The server reads a Tuple marked Sparse as a full one: its elements are
	// Sparse or not each on its own.
	h.IsSparse = false
	if h.kinds == nil || !bytes.Equal(h.kinds.of, chType) {
		of := bytes.Clone(chType)
		elements, err := helper.TypesInParentheses(of[helper.LenTupleStr : len(of)-1])
		if err != nil {
			return fmt.Errorf("tuple invalid types %w", err)
		}
		headers := make([]ColumnHeader, len(elements))
		for i, e := range elements {
			headers[i].ChType = e.ChType
		}
		h.kinds = &tupleKinds{of: of, elements: headers}
	}
	h.elements = &h.kinds.elements
	headers := h.kinds.elements
	for i := range headers {
		if err := headers[i].readSerializationKinds(r, false); err != nil {
			return fmt.Errorf("tuple element %d: %w", i, err)
		}
	}
	return nil
}

// readKindStack reads the kinds of a combination. They must start with the
// default one and keep the order the server nests them in; the detached kind (2)
// is never sent to a client.
func (h *ColumnHeader) readKindStack(r *readerwriter.Reader) error {
	n, err := r.Uvarint()
	if err != nil {
		return fmt.Errorf("read serialization kind count: %w", err)
	}
	if n == 0 || n > 4 {
		//nolint:err113
		return fmt.Errorf("unsupported serialization kind stack of %d kinds of type %s", n, h.ChType)
	}
	order := []byte{kindStackDefault, kindStackSparse, kindStackReplicated}
	for i := range n {
		kind, err := r.ReadByte()
		if err != nil {
			return fmt.Errorf("read serialization kind: %w", err)
		}
		at := bytes.IndexByte(order, kind)
		if at < 0 || (i == 0) != (kind == kindStackDefault) {
			//nolint:err113
			return fmt.Errorf("unsupported serialization kind %d at %d in the kind stack of type %s", kind, i, h.ChType)
		}
		order = order[at+1:]
		h.IsSparse = h.IsSparse || kind == kindStackSparse
		h.isReplicated = h.isReplicated || kind == kindStackReplicated
	}
	return nil
}

func (c *column) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	c.r = r
	return nil
}

// setReader points the column at the reader for the current query. Header-less
// internal columns (e.g. LowCardinality indices) are cached across blocks and
// reused, so they need their reader refreshed rather than a full ReadHeader.
func (c *column) setReader(r *readerwriter.Reader) {
	c.r = r
}

// Name get name of the column
func (c *column) Name() []byte {
	return c.columnHeader.Name
}

// Type get clickhouse type
func (c *column) Type() []byte {
	return c.columnHeader.ChType
}

// SetName set name of the column
func (c *column) SetName(v []byte) {
	c.columnHeader.Name = v
}

// SetType set clickhouse type
func (c *column) SetType(v []byte) {
	c.columnHeader.ChType = v
}

func (c *column) setVariantParent(p *Variant) {
	c.variantParent = p
	c.hasVariantParent = true
}

func (c *column) setLocationInParent(locationInParent int) {
	c.LocationInParent = uint8(locationInParent)
}

func (c *column) getLocationInParent() uint8 {
	return c.LocationInParent
}

func (c *column) preHookAppend() {
	if c.hasVariantParent {
		c.variantParent.AppendDiscriminators(c.LocationInParent)
	}
}

// TODO: find a more efficient way
func (c *column) preHookAppendMulti(n int) {
	if c.hasVariantParent {
		for range n {
			c.variantParent.AppendDiscriminators(c.LocationInParent)
		}
	}
}

func (c *column) appendsExactly(any) bool {
	return false
}

// canRefuse reports whether the column can refuse a value of its Go type, as one
// of type any. Append keeps the error of that for ValidateInsert.
func (c *column) canRefuse() bool {
	return false
}

// refusal is what canRefuse of a column with other columns in it answers, so that
// it does not ask them for each row.
type refusal uint8

const (
	refusalUnknown refusal = iota
	refusesNever
	refusesValues
	// refusalVaries is for a column of the user in it, which can refuse nothing
	// now and get another column later.
	refusalVaries
)

func refusalOf(columns ...ColumnCore) refusal {
	switch {
	case slices.ContainsFunc(columns, ColumnCore.canRefuse):
		return refusesValues
	case slices.ContainsFunc(columns, hasCustomColumn):
		return refusalVaries
	}
	return refusesNever
}

// hasCustomColumn reports whether col is a column of the user, or has one in it.
func hasCustomColumn(col ColumnCore) bool {
	if isCustomColumn(col) {
		return true
	}
	switch c := col.(type) {
	case interface{ Column() ColumnCore }: // an Array
		return hasCustomColumn(c.Column())
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, value := c.keyAndValue()
		return hasCustomColumn(key) || hasCustomColumn(value)
	case interface{ Columns() []ColumnCore }: // a Tuple
		return slices.ContainsFunc(c.Columns(), hasCustomColumn)
	}
	return false
}

// tryAppender is a column for which canRefuse can be true. tryAppend returns the
// error, and the column is then as it was.
type tryAppender[T any] interface {
	tryAppend(v T) error
}

// innerColumn is a column inside of an Array, Map or Tuple1 to Tuple5 as the Column
// that it is, with what tryAppend looks for in it: all of these take a while to
// find for each row.
type innerColumn[T any] struct {
	col    Column[T]
	custom bool
	// nulls is set when Row of the column can have the value below a NULL.
	nulls bool
	// try is nil for a column that has no tryAppend, or is one of the user.
	try tryAppender[T]
}

func newInnerColumn[T any](col Column[T]) innerColumn[T] {
	c := innerColumn[T]{col: col, custom: isCustomColumn(col), nulls: hidesNull(col)}
	if !c.custom { // that one has the tryAppend of the column that it embeds
		c.try, _ = col.(tryAppender[T])
	}
	return c
}

// scanRow returns the value of the row for Scan: as Row does, but with the zero value
// for a NULL.
func (c *innerColumn[T]) scanRow(row int) T {
	if c.nulls {
		return withoutNulls(c.col, row, c.col.Row(row))
	}
	return c.col.Row(row)
}

// hidesNull reports whether Row of col, in a type that has no NULL, can have a value
// that the server has below a NULL. A column of the user has its own Row.
func hidesNull(col ColumnCore) bool {
	col = unwrapTuple1(col)
	if isNilColumn(col) || isCustomType(col) {
		return false
	}
	switch c := col.(type) {
	case *Variant, *Dynamic: // nil for a NULL
		return false
	case interface{ RowIsNil(row int) bool }:
		return true
	case interface{ Column() ColumnCore }: // an Array
		return hidesNull(c.Column())
	case interface{ base() *MapBase }:
		return hidesNull(c.base().valueColumn)
	case interface{ Columns() []ColumnCore }: // a Tuple
		return slices.ContainsFunc(c.Columns(), hidesNull)
	}
	return false
}

// withoutNulls returns v, the value of the row of col, with the zero value for each NULL.
func withoutNulls[T any](col ColumnCore, row int, v T) T {
	p := &v
	clearNulls(col, row, reflect.ValueOf(p).Elem())
	return *p
}

// clearNulls sets what is a NULL in v, the value of the row of col, to zero.
func clearNulls(col ColumnCore, row int, v reflect.Value) {
	col = unwrapTuple1(col)
	if !hidesNull(col) {
		return
	}
	switch c := col.(type) {
	case interface{ RowIsNil(row int) bool }:
		if c.RowIsNil(row) {
			v.SetZero()
		}
	case interface {
		Column() ColumnCore
		rowStart(row int) int
	}:
		if v.Kind() != reflect.Slice || v.Type().Elem().Kind() == reflect.Interface {
			return // of an ArrayBase, which has nil for a NULL
		}
		start := c.rowStart(row)
		for i := range v.Len() {
			clearNulls(c.Column(), start+i, v.Index(i))
		}
	case interface{ scanRowAny(row int) any }: // a Map
		if m := reflect.ValueOf(c.scanRowAny(row)); m.Type() == v.Type() { // or it has pointers
			v.Set(m)
		}
	case interface{ tupleFields() []tupleField }:
		fields := c.tupleFields()
		for i := range fields {
			f := &fields[i]
			clearNulls(f.col, row, reflect.NewAt(f.typ, unsafe.Add(v.Addr().UnsafePointer(), f.offset)).Elem())
		}
	case interface{ Columns() []ColumnCore }:
		if v.Kind() != reflect.Struct {
			return // of a Tuple, which has nil for a NULL
		}
		for i, col := range c.Columns() {
			clearNulls(col, row, v.Field(i))
		}
	}
}

// tryAppend appends v by tryAppend of the column, or by Append when that is the
// one that can refuse it.
func (c *innerColumn[T]) tryAppend(v T) error {
	if (c.custom || c.try != nil) && c.col.canRefuse() {
		if c.try != nil {
			return c.try.tryAppend(v)
		}
		return tryCustom(c.col, 1, func() error {
			c.col.Append(v)
			return nil
		})
	}
	c.col.Append(v)
	return nil
}

// tryCustom calls add, which appends n values to a column of another package. If
// that refuses one, the rows and the error it keeps are taken out again.
func tryCustom(col ColumnCore, n int, add func() error) error {
	col = unwrapTuple1(col) // a Tuple1 does not have the error of its column
	c, _ := col.(interface {
		AppendErr() error
		clearAppendErr()
	})
	if c != nil {
		if err := c.AppendErr(); err != nil { // not of these values
			return err
		}
	}
	rows := col.NumRow()
	err := add()
	if err == nil && c != nil {
		err = c.AppendErr()
	}
	if added := col.NumRow() - rows; err == nil && added != n {
		err = fmt.Errorf("the column added %d rows", added)
	}
	if err == nil {
		return nil
	}
	col.Remove(rows)
	if c != nil {
		c.clearAppendErr()
	}
	return err
}

func (c *column) AppendErr() error {
	return c.appendErr
}

// keepAppendErr keeps the error of a refused row for ValidateInsert. A method
// would be compiled again for each type that embeds c.
func keepAppendErr(c *column, err error) {
	if err != nil {
		c.appendErr = err
	}
}

func (c *column) clearAppendErr() {
	c.appendErr = nil
}

// hasKinds reports whether the column is read in the Sparse or Replicated
// serialization.
func (c *column) hasKinds() bool {
	return c.columnHeader.IsSparse || c.columnHeader.isReplicated
}

// readKinds reads num rows of the column self, which embeds c, in the Sparse
// or Replicated serialization, or both: Sparse inside Replicated.
//
// Replicated holds the column's distinct rows, and which of them each row
// repeats. Sparse holds the rows that are not the default, and where they
// are. Both read the rows they hold as a full column, then expand them.
func (c *column) readKinds(self ColumnCore, num int) error {
	header := c.columnHeader
	c.columnHeader.IsSparse, c.columnHeader.isReplicated = false, false
	defer func() {
		c.columnHeader.IsSparse, c.columnHeader.isReplicated = header.IsSparse, header.isReplicated
	}()

	rows := num
	var err error
	c.kindRows = c.kindRows[:0]
	if header.isReplicated {
		if rows, err = c.readReplicatedIndexes(num); err != nil {
			return fmt.Errorf("read replicated indexes: %w", err)
		}
	}
	values := rows
	var nonDefault []int
	if header.IsSparse {
		if nonDefault, values, err = c.readSparseOffsets(rows); err != nil {
			return fmt.Errorf("read sparse: %w", err)
		}
	}
	if n, ok := self.(nonNullReader); ok && header.IsSparse {
		err = n.readNonNull(values)
	} else {
		err = self.ReadRaw(values)
	}
	if err != nil {
		return err
	}
	if n := self.NumRow(); n != values {
		return fmt.Errorf("read %d rows, want %d: %w", n, values, io.ErrUnexpectedEOF)
	}

	idx := c.kindRows
	switch {
	case header.isReplicated && header.IsSparse:
		// nonDefault turns a row of the replicated column into a value.
		for i, row := range idx {
			idx[i] = nonDefault[row]
		}
	case header.IsSparse:
		idx = nonDefault
	}
	self.gather(idx)
	return nil
}

// gatherNullMap returns, in out, the null map of the rows idx names; -1 is NULL.
func gatherNullMap(out, nulls []byte, idx []int) []byte {
	out = helper.ResetSlice(out, len(idx), false)
	for i, j := range idx {
		if j < 0 {
			out[i] = 1
		} else {
			out[i] = nulls[j]
		}
	}
	return out
}

// gatherOffsets returns, in out, the offsets of the rows idx names, of a
// column whose rows are ranges of a nested column, as Array and Map are; -1
// is an empty row. It appends to nested the rows of the nested column they
// hold.
func gatherOffsets(out, offsets []uint64, idx, nested []int) (rowOffsets []uint64, nestedRows []int) {
	rowOffsets = helper.ResetSlice(out, len(idx), false)
	var end uint64
	for i, j := range idx {
		if j >= 0 {
			var start uint64
			if j > 0 {
				start = offsets[j-1]
			}
			for k := start; k < offsets[j]; k++ {
				nested = append(nested, int(k))
			}
			end += offsets[j] - start
		}
		rowOffsets[i] = end
	}
	return rowOffsets, nested
}

// readPrefixedStrings runs read with the String values in the layout of before
// revision 54492, each with its length in front, whatever the revision. The
// server keeps that layout in the dictionary of a LowCardinality column, and
// in the shared data of a JSON column and a JSON column sent as strings.
func readPrefixedStrings(r *readerwriter.Reader, read func() error) error {
	revision := r.Revision()
	if revision < helper.DbmsMinRevisionWithStringSizeStream {
		return read()
	}
	r.SetRevision(helper.DbmsMinRevisionWithStringSizeStream - 1)
	defer r.SetRevision(revision)
	return read()
}

// prefixedStringsWriter returns w for writing String values in the layout of
// before revision 54492, as readPrefixedStrings reads them.
func prefixedStringsWriter(w io.Writer) io.Writer {
	if rw, ok := w.(*readerwriter.RevisionWriter); ok {
		return rw.Writer
	}
	return w
}

// nonNullReader is a Nullable column. Its Sparse values are the rows that are
// not NULL, without a null map.
type nonNullReader interface {
	readNonNull(num int) error
}

// readReplicatedIndexes reads, for each of num rows, the row it repeats, into
// kindRows, and returns the number of rows they index.
func (c *column) readReplicatedIndexes(num int) (int, error) {
	n, err := c.r.Uvarint()
	if err != nil {
		return 0, fmt.Errorf("read rows: %w", err)
	}
	if n != uint64(num) {
		//nolint:err113
		return 0, fmt.Errorf("the column holds %d rows, the block %d", n, num)
	}
	width, err := c.r.ReadByte()
	if err != nil {
		return 0, fmt.Errorf("read index width: %w", err)
	}
	if width != 1 && width != 2 && width != 4 && width != 8 {
		//nolint:err113
		return 0, fmt.Errorf("unsupported index width %d", width)
	}
	if err := c.r.CheckLen(num, int(width)); err != nil {
		return 0, err
	}
	if c.kindBytes, err = readValues(c.r, c.kindBytes, num*int(width), 1, false); err != nil {
		return 0, err
	}
	rows, err := c.r.Uvarint()
	if err != nil {
		return 0, fmt.Errorf("read distinct rows: %w", err)
	}
	if rows > math.MaxInt32 {
		return 0, fmt.Errorf("%d distinct rows: %w", rows, io.ErrUnexpectedEOF)
	}
	c.kindRows = helper.ResetSlice(c.kindRows, num, false)
	b := c.kindBytes
	for i := range c.kindRows {
		var v uint64
		switch width {
		case 1:
			v = uint64(b[i])
		case 2:
			v = uint64(binary.LittleEndian.Uint16(b[2*i:]))
		case 4:
			v = uint64(binary.LittleEndian.Uint32(b[4*i:]))
		default:
			v = binary.LittleEndian.Uint64(b[8*i:])
		}
		if v >= rows {
			return 0, fmt.Errorf("row %d repeats row %d of %d: %w", i, v, rows, io.ErrUnexpectedEOF)
		}
		c.kindRows[i] = int(v)
	}
	return int(rows), nil
}

// readSparseOffsets reads where the values of num sparse rows are, and returns
// for each row its value, or -1 for the default, and the number of values.
// The result is reused.
func (c *column) readSparseOffsets(num int) (rows []int, values int, err error) {
	const endOfGranuleFlag uint64 = 1 << 62

	// The rows are appended after the replicated indexes in kindRows, so a
	// corrupt group count allocates no more than the rows of the block.
	start := len(c.kindRows)
	rows = c.kindRows
	for {
		groupSize, err := c.r.Uvarint()
		if err != nil {
			return nil, 0, err
		}
		endOfGranule := groupSize&endOfGranuleFlag != 0
		groupSize &^= endOfGranuleFlag
		// The groups cover the num rows: each of groupSize defaults then a
		// value, the last of groupSize defaults only.
		if groupSize > uint64(num-(len(rows)-start)) {
			return nil, 0, fmt.Errorf("sparse groups cover more than the %d rows: %w", num, io.ErrUnexpectedEOF)
		}
		for range groupSize {
			rows = append(rows, -1)
		}
		if endOfGranule {
			break
		}
		if len(rows)-start == num {
			return nil, 0, fmt.Errorf("sparse groups cover more than the %d rows: %w", num, io.ErrUnexpectedEOF)
		}
		rows = append(rows, values)
		values++
	}
	if len(rows)-start != num {
		return nil, 0, fmt.Errorf("sparse groups cover %d of the %d rows: %w", len(rows)-start, num, io.ErrUnexpectedEOF)
	}
	c.kindRows = rows[:start]
	return rows[start:], values, nil
}

func type2Column(rtype reflect.Type, arrayLevel int, nullable bool) (ColumnCore, error) {
	switch rtype.Kind() {
	case reflect.Bool:
		return elemOfBase(New[bool](), arrayLevel, nullable, false), nil
	case reflect.Int8:
		return elemOfBase(New[int8](), arrayLevel, nullable, false), nil
	case reflect.Int16:
		return elemOfBase(New[int16](), arrayLevel, nullable, false), nil
	case reflect.Int32:
		return elemOfBase(New[int32](), arrayLevel, nullable, false), nil
	case reflect.Int64:
		return elemOfBase(New[int64](), arrayLevel, nullable, false), nil
	case reflect.Uint8:
		return elemOfBase(New[uint8](), arrayLevel, nullable, false), nil
	case reflect.Uint16:
		return elemOfBase(New[uint16](), arrayLevel, nullable, false), nil
	case reflect.Uint32:
		return elemOfBase(New[uint32](), arrayLevel, nullable, false), nil
	case reflect.Uint64:
		return elemOfBase(New[uint64](), arrayLevel, nullable, false), nil
	case reflect.Float32:
		return elemOfBase(New[float32](), arrayLevel, nullable, false), nil
	case reflect.Float64:
		return elemOfBase(New[float64](), arrayLevel, nullable, false), nil
	case reflect.String:
		return NewString().Elem(arrayLevel, nullable, false), nil
	case reflect.Slice:
		if arrayLevel == 3 {
			return nil, fmt.Errorf("max array level is 3")
		}
		return type2Column(rtype.Elem(), arrayLevel+1, false)
	case reflect.Pointer:
		if isPointerCycle(rtype) {
			return nil, fmt.Errorf("unsupported type: %s", rtype)
		}
		return type2Column(rtype.Elem(), arrayLevel, true)
	// TODO: support map and struct types
	default:
		return nil, fmt.Errorf("unsupported type: %s", rtype.Kind())
	}
}

// geoColumn returns a column of Point in so many arrays. A Go type has at most
// three; the ones around these are of any.
func geoColumn(chType []byte, arrays int) ColumnCore {
	var c ColumnCore = NewPoint()
	if arrays > 0 {
		c = elemOfArray(NewPoint().Array(), min(arrays, 3)-1)
	}
	for range arrays - 3 {
		c = NewArrayBase(c)
	}
	c.SetType(chType)
	return c
}

// ColumnByType creates a [ColumnCore] from a ClickHouse type string.
// It handles all built-in types including Array, Nullable, LowCardinality, Map, Tuple, and Variant.
//
//nolint:funlen,gocyclo
func ColumnByType(chType []byte, arrayLevel int, nullable, lc bool, serverTimeZone string) (ColumnCore, error) {
	// The cases below take the parameters of a type as what is between its
	// first '(' and its last byte.
	if bytes.IndexByte(chType, '(') >= 0 && chType[len(chType)-1] != ')' {
		return nil, fmt.Errorf("invalid type: %s", chType)
	}
	switch {
	case string(chType) == "Bool":
		c := elemOfBase(New[bool](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int8" || helper.IsEnum8(chType):
		c := elemOfBase(New[int8](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int16" || helper.IsEnum16(chType):
		c := elemOfBase(New[int16](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int32":
		c := elemOfBase(New[int32](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int64":
		c := elemOfBase(New[int64](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int128":
		c := elemOfBase(New[types.Int128](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Int256":
		c := elemOfBase(New[types.Int256](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt8":
		c := elemOfBase(New[uint8](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt16":
		c := elemOfBase(New[uint16](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt32":
		c := elemOfBase(New[uint32](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt64":
		c := elemOfBase(New[uint64](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt128":
		c := elemOfBase(New[types.Uint128](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "UInt256":
		c := elemOfBase(New[types.Uint256](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Float32":
		c := elemOfBase(New[float32](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Float64":
		c := elemOfBase(New[float64](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "String":
		c := NewString().Elem(arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Nothing":
		if lc {
			return nil, fmt.Errorf("LowCardinality is not allowed in nothing")
		}
		c := NewNothing().Elem(arrayLevel, nullable)
		c.SetType(chType)
		return c, nil
	case helper.IsFixedString(chType):
		strLen, err := strconv.Atoi(string(chType[helper.FixedStringStrLen : len(chType)-1]))
		if err != nil {
			return nil, fmt.Errorf("invalid fixed string length: %s: %w", string(chType), err)
		}
		c, err := getFixedType(strLen, arrayLevel, nullable, lc)
		if err != nil {
			return nil, err
		}
		c.SetType(chType)
		return c, nil
	case string(chType) == "Date":
		c := elemOfDate(NewDate[types.Date](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Date32":
		c := elemOfDate(NewDate[types.Date32](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "DateTime" || helper.IsDateTimeWithParam(chType):
		var params [][]byte
		if bytes.HasPrefix(chType, []byte("DateTime(")) {
			params = bytes.Split(chType[len("DateTime("):len(chType)-1], []byte(", "))
		}
		col := NewDate[types.DateTime]()
		if len(params) > 0 {
			col.typeZone = strings.Trim(string(params[0]), "'")
		}
		col.serverLoc, _ = time.LoadLocation(serverTimeZone)
		col.setTypeZone()
		col.SetType(chType)
		return elemOfDate(col, arrayLevel, nullable, lc), nil
	case helper.IsDateTime64(chType):
		params := bytes.Split(chType[helper.DateTime64StrLen:len(chType)-1], []byte(", "))
		if len(params) == 0 || len(params[0]) == 0 {
			return nil, fmt.Errorf("DateTime64 invalid params: precision is required: %s", string(chType))
		}
		precision, err := strconv.Atoi(string(params[0]))
		if err != nil {
			return nil, fmt.Errorf("DateTime64 invalid precision (%s): %w", string(chType), err)
		}
		col := NewDate[types.DateTime64]()
		if len(params) > 1 {
			col.typeZone = strings.Trim(string(params[1]), "'")
		}
		col.serverLoc, _ = time.LoadLocation(serverTimeZone)
		col.setTypeZone()
		col.setPrecision(precision)
		col.SetType(chType)
		return elemOfDate(col, arrayLevel, nullable, lc), nil

	case helper.IsDecimal(chType):
		params := bytes.Split(chType[helper.DecimalStrLen:len(chType)-1], []byte(", "))
		precision, _ := strconv.Atoi(string(params[0]))

		if precision <= 9 {
			c := elemOfBase(New[types.Decimal32](), arrayLevel, nullable, lc)
			c.SetType(chType)
			return c, nil
		}
		if precision <= 18 {
			c := elemOfBase(New[types.Decimal64](), arrayLevel, nullable, lc)
			c.SetType(chType)
			return c, nil
		}
		if precision <= 38 {
			c := elemOfBase(New[types.Decimal128](), arrayLevel, nullable, lc)
			c.SetType(chType)
			return c, nil
		}
		if precision <= 76 {
			c := elemOfBase(New[types.Decimal256](), arrayLevel, nullable, lc)
			c.SetType(chType)
			return c, nil
		}
		return nil, fmt.Errorf("max precision is 76 but got %d: %s", precision, string(chType))

	case string(chType) == "UUID":
		c := elemOfBase(New[types.UUID](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "IPv4":
		c := elemOfBase(New[types.IPv4](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "IPv6":
		c := elemOfBase(New[types.IPv6](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "BFloat16":
		c := elemOfBase(New[types.BFloat16](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Time":
		c := elemOfBase(New[types.ChTime](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case helper.IsTime64(chType):
		c := elemOfBase(New[types.ChTime64](), arrayLevel, nullable, lc)
		c.SetType(chType)
		return c, nil
	case string(chType) == "Point":
		return geoColumn(chType, arrayLevel), nil
	case helper.IsRing(chType), helper.IsLineString(chType):
		return geoColumn(chType, arrayLevel+1), nil
	case helper.IsPolygon(chType), helper.IsMultiLineString(chType):
		return geoColumn(chType, arrayLevel+2), nil
	case string(chType) == "MultiPolygon":
		return geoColumn(chType, arrayLevel+3), nil

	case helper.IsNullable(chType):
		c, err := ColumnByType(chType[helper.LenNullableStr:len(chType)-1], arrayLevel, true, lc, serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("nullable invalid type: %w", err)
		}
		c.SetType(chType)
		return c, nil
	case bytes.HasPrefix(chType, []byte("SimpleAggregateFunction(")):
		nested := helper.FilterSimpleAggregate(chType)
		if nested == nil {
			return nil, fmt.Errorf("simple aggregate function without a type: %s", chType)
		}
		c, err := ColumnByType(nested, arrayLevel, nullable, lc, serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("simple aggregate function invalid type: %w", err)
		}
		c.SetType(chType)
		return c, nil
	case helper.IsArray(chType):
		if arrayLevel == 3 {
			return nil, fmt.Errorf("max array level is 3")
		}
		if nullable {
			return nil, fmt.Errorf("array is not allowed in nullable")
		}
		if lc {
			return nil, fmt.Errorf("LowCardinality is not allowed in nullable")
		}

		c, err := ColumnByType(chType[helper.LenArrayStr:len(chType)-1], arrayLevel+1, nullable, lc, serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("array invalid type: %w", err)
		}
		c.SetType(chType)
		return c, nil
	case helper.IsLowCardinality(chType):
		c, err := ColumnByType(chType[helper.LenLowCardinalityStr:len(chType)-1], arrayLevel, nullable, true, serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("low cardinality invalid type: %w", err)
		}
		c.SetType(chType)
		return c, nil
	case helper.IsTuple(chType):
		columnsTuple, err := helper.TypesInParentheses(chType[helper.LenTupleStr : len(chType)-1])
		if err != nil {
			return nil, fmt.Errorf("tuple invalid types: %w", err)
		}
		columns := make([]ColumnCore, len(columnsTuple))
		for i, c := range columnsTuple {
			col, err := ColumnByType(c.ChType, 0, false, false, serverTimeZone)
			if err != nil {
				return nil, err
			}
			col.SetType(c.ChType)
			col.SetName(c.Name)
			columns[i] = col
		}

		if len(columns) == 0 {
			// for empty tuple clickhouse is using Nothing type internally
			columns = append(columns, NewNothing())
		}

		c := NewTuple(columns...).Elem(arrayLevel)
		c.SetType(chType)
		return c, nil
	case helper.IsVariant(chType):
		columnsVariant, err := helper.TypesInParentheses(chType[helper.LenVariantStr : len(chType)-1])
		if err != nil {
			return nil, fmt.Errorf("variant invalid types: %w", err)
		}
		if len(columnsVariant) == 0 {
			return nil, fmt.Errorf("variant without types: %s", chType)
		}
		columns, names := make([]ColumnCore, len(columnsVariant)), make([][]byte, len(columnsVariant))
		for i, c := range columnsVariant {
			col, err := ColumnByType(c.ChType, 0, false, false, serverTimeZone)
			if err != nil {
				return nil, err
			}
			col.SetName(c.Name)
			col.SetType(c.ChType)
			columns[i] = col
			if len(c.Name) == 0 { // else the name is a part of the order
				names[i] = helper.ServerType(c.ChType)
			}
		}

		if err := variantMembersErr(columns); err != nil {
			return nil, err
		}
		c := newVariant(columns, names).Elem(arrayLevel)
		c.SetType(chType)
		return c, nil

	case helper.IsDynamic(chType):
		c := NewDynamic().Elem(arrayLevel)
		c.SetType(chType)
		return c, nil
	case helper.IsJSON(chType):
		if nullable {
			return nil, fmt.Errorf("nullable JSON is not supported yet")
		}
		c := NewJSON()
		c.SetType(chType)
		return c.Elem(arrayLevel, false), nil
	case helper.IsMap(chType):
		columnsMap, err := helper.TypesInParentheses(chType[helper.LenMapStr : len(chType)-1])
		if err != nil {
			return nil, fmt.Errorf("map invalid types: %w", err)
		}
		if len(columnsMap) != 2 {
			return nil, fmt.Errorf("map must have 2 columns")
		}
		columns := make([]ColumnCore, len(columnsMap))
		for i, col := range columnsMap {
			c, err := ColumnByType(col.ChType, 0, false, false, serverTimeZone)
			if err != nil {
				return nil, err
			}
			c.SetType(col.ChType)
			columns[i] = c
		}
		c := NewMapBase(columns[0], columns[1])
		c.SetType(chType)
		if arrayLevel > 0 {
			return NewArrayBase(c).elem(arrayLevel - 1), nil
		}
		return c, nil
	case helper.IsNested(chType):
		c, err := ColumnByType(helper.NestedToArrayType(chType), arrayLevel, nullable, lc, serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("nested invalid type: %w", err)
		}
		c.SetType(chType)
		return c, nil
	}
	return nil, fmt.Errorf("unknown type: %s", chType)
}

func getFixedType(fixedLen, arrayLevel int, nullable, lc bool) (ColumnCore, error) {
	if fixedLen < 1 {
		return nil, fmt.Errorf("invalid fixed string length: %d", fixedLen)
	}
	return elemOfFixedString(NewFixedString(fixedLen), arrayLevel, nullable, lc), nil
}

// isNilPointer reports whether value is nil or a nil pointer of any type.
func isNilPointer(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// scanNull scans a NULL into dest: a sql.Scanner gets nil, a pointer to anything
// else the zero value.
func scanNull(dest any) error {
	if dest == nil {
		return nil // skips the value
	}
	if !isNilPointer(dest) {
		if scanner, ok := dest.(sql.Scanner); ok {
			return scanner.Scan(nil)
		}
		if rv := reflect.ValueOf(dest); rv.Kind() == reflect.Pointer {
			rv.Elem().SetZero()
			return nil
		}
	}
	return ErrScanType{destType: fmt.Sprintf("%T", dest), columnType: "NULL"}
}

// scanNullAs is scanNull for a column of a known type. scan scans any value of the
// column: a dest that cannot take one is refused for a NULL, too.
func scanNullAs(dest any, scan func(dest any) error) error {
	if _, ok := dest.(sql.Scanner); !ok && !isNilPointer(dest) {
		if err := scan(dest); err != nil {
			return err
		}
	}
	return scanNull(dest)
}

// scanIntoPointer handles a nullable scan into dest of the form **X: nil for a null row,
// otherwise a new X filled by scan. It returns false if dest has another form.
func scanIntoPointer(dest any, isNil bool, scan func(dest any) error) (bool, error) {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Pointer {
		return false, nil
	}
	p := reflect.New(rv.Elem().Type().Elem())
	if isNil {
		// A type that cannot take a value is refused. A sql.Scanner is not called.
		if _, ok := reflect.TypeAssert[sql.Scanner](p); !ok {
			if err := scan(p.Interface()); err != nil {
				return true, err
			}
		}
		rv.Elem().SetZero()
		return true, nil
	}
	if err := scan(p.Interface()); err != nil {
		return true, err
	}
	rv.Elem().Set(p)
	return true, nil
}
