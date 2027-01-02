package column

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

type stringPos struct {
	start int
	end   int
}

// StringBase is a column of String ClickHouse data type with generic type
type StringBase[T ~string] struct {
	column
	numRow int
	// vals holds the values in the layout the column was last read or written
	// in: bare, the values one after another as from revision 54492, or each
	// with its length in front, as before.
	vals []byte
	// aliased is set while vals is memory of the caller of ReadFromBytes.
	aliased bool
	pos     []stringPos
	bare    bool
	// bareNext is the layout Reset sets, that of the last read or write.
	bareNext             bool
	gatherVals           []byte
	gatherPos            []stringPos
	sizes                []byte
	writeBuf             []byte
	indexRemoveKeepIndex int
	// state is set for the states of an AggregateFunction.
	state *aggregateState
}

// NewString is a column of String ClickHouse data type with generic type
func NewStringBase[T ~string]() *StringBase[T] {
	return &StringBase[T]{}
}

// Data get all the data in current block as a slice.
func (c *StringBase[T]) Data() []T {
	if len(c.pos) == 0 {
		return nil
	}
	val := make([]T, len(c.pos))
	for i, v := range c.pos {
		val[i] = T(c.vals[v.start:v.end])
	}
	return val
}

// Data get all the data in current block as a slice of []byte.
func (c *StringBase[T]) DataBytes() [][]byte {
	return c.ReadBytes(nil)
}

// Read reads all the data in current block and append to the input.
func (c *StringBase[T]) Read(value []T) []T {
	if len(c.pos) == 0 {
		return value
	}
	valueLen := len(value)
	if cap(value)-valueLen >= len(c.pos) {
		value = (value)[:valueLen+len(c.pos)]
	} else {
		value = append(value, make([]T, len(c.pos))...)
	}
	val := value[valueLen:]
	for i, v := range c.pos {
		val[i] = T(c.vals[v.start:v.end])
	}
	return value
}

// Read reads all the data as `[]byte` in current block and append to the input.
//
// data is valid only in the current block.
//
//nolint:dupl
func (c *StringBase[T]) ReadBytes(value [][]byte) [][]byte {
	if len(c.pos) == 0 {
		return value
	}
	valueLen := len(value)

	if cap(value)-valueLen >= len(c.pos) {
		value = (value)[:valueLen+len(c.pos)]
	} else {
		value = append(value, make([][]byte, len(c.pos))...)
	}

	val := (value)[valueLen:]
	for i, v := range c.pos {
		val[i] = make([]byte, v.end-v.start)
		copy(val[i], c.vals[v.start:v.end])
	}

	return value
}

// Row return the value of given row.
//
// NOTE: Row number start from zero
func (c *StringBase[T]) Row(row int) T {
	return T(c.rowBytes(row))
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *StringBase[T]) RowAny(row int) any {
	return c.Row(row)
}

func (c *StringBase[T]) Scan(row int, dest any) error {
	switch d := dest.(type) {
	case *T:
		*d = c.Row(row)
		return nil
	case **T:
		*d = new(T)
		**d = c.Row(row)
		return nil
	case *[]byte:
		*d = append([]byte{}, c.rowBytes(row)...)
		return nil
	case **[]byte:
		b := append([]byte{}, c.rowBytes(row)...)
		*d = &b
		return nil
	case *any:
		*d = c.Row(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.Row(row))
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "*" + reflect.TypeOf(c.Row(row)).String(),
	}
}

func (c *StringBase[T]) ScanValue(row int, value reflect.Value) error {
	if value.Kind() != reflect.Pointer {
		return fmt.Errorf("scan dest should be a pointer")
	}

	val := value.Elem()

	rowVal := reflect.ValueOf(c.Row(row))
	if val.Type().AssignableTo(rowVal.Type()) {
		val.Set(rowVal)
		return nil
	}
	switch val.Kind() {
	case reflect.String:
		val.SetString(string(c.Row(row)))
		return nil
	case reflect.Slice:
		if val.Type().Elem().Kind() == reflect.Uint8 {
			val.SetBytes(append([]byte{}, c.rowBytes(row)...)) // an empty one is not nil
			return nil
		}
	case reflect.Interface:
		if rowVal.Type().AssignableTo(val.Type()) {
			val.Set(rowVal)
			return nil
		}
	}
	return fmt.Errorf("cannot scan text into %s", val.Type().String())
}

// Row return the value of given row.
//
// Data is valid only in the current block.
func (c *StringBase[T]) RowBytes(row int) []byte {
	r := c.rowBytes(row)
	if len(r) == 0 {
		return nil
	}
	val := make([]byte, len(r))
	copy(val, r)
	return val
}

func (c *StringBase[T]) rowBytes(row int) []byte {
	pos := c.pos[row]
	return c.vals[pos.start:pos.end]
}

// Each calls f with every row until it returns false. The bytes are only valid
// until f returns: they are the memory of the column.
func (c *StringBase[T]) Each(f func(i int, b []byte) bool) {
	for i, p := range c.pos {
		if !f(i, c.vals[p.start:p.end]) {
			return
		}
	}
}

func (c *StringBase[T]) appendLen(x int) {
	c.preHookAppend()
	if !c.bare {
		c.vals = binary.AppendUvarint(c.vals, uint64(x))
	}
	c.pos = append(c.pos, stringPos{start: len(c.vals), end: len(c.vals) + x})
}

// Append value for insert
func (c *StringBase[T]) Append(v T) {
	c.appendLen(len(v))
	c.vals = append(c.vals, v...)
	c.numRow++
}

func (c *StringBase[T]) canAppend(value any) bool {
	switch v := value.(type) {
	case string, T, []byte:
		return true
	case *string:
		return v != nil
	case *[]byte:
		return v != nil
	}
	return false
}

func (c *StringBase[T]) AppendAny(value any) error {
	switch v := value.(type) {
	case T:
		c.Append(v)
	//nolint:gocritic // to ignore caseOrder
	case string:
		c.Append(T(v))
	case []byte:
		c.AppendBytes(v)
	case *string:
		if v == nil {
			return fmt.Errorf("cannot append a nil %T to a non-nullable column", value)
		}
		c.Append(T(*v))
	case *[]byte:
		if v == nil {
			return fmt.Errorf("cannot append a nil %T to a non-nullable column", value)
		}
		c.AppendBytes(*v)
	default:
		return fmt.Errorf("cannot convert %T to string", value)
	}
	return nil
}

// AppendMulti value for insert
func (c *StringBase[T]) AppendMulti(v ...T) {
	for _, v := range v {
		c.appendLen(len(v))
		c.vals = append(c.vals, v...)
	}
	c.numRow += len(v)
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *StringBase[T]) Remove(n int) {
	c.unalias()
	if n < 0 {
		n = 0 // Cannot keep negative elements
	}
	if n >= c.numRow {
		return // Keep all or more elements than exist; do nothing
	}

	if n == 0 {
		// Keep zero elements
		c.vals = c.vals[:0]
		c.pos = c.pos[:0]
		c.numRow = 0
		return
	}

	// The first n elements in c.pos are the ones to keep.
	// Find the end byte position of the *data* for the last kept element (n-1).
	// This position marks the end of the valid data in c.vals that corresponds
	// to the elements being kept.
	endBytePos := c.pos[n-1].end

	// Truncate pos slice first.
	c.pos = c.pos[:n]

	// Truncate vals slice right after the data of the last kept element.
	// This ensures vals only contains complete prefixes and data for the
	// elements referenced by the truncated pos slice.
	c.vals = c.vals[:endBytePos]

	// Update the number of rows.
	c.numRow = n
}

func (c *StringBase[T]) Delete(start, end int) {
	c.unalias()
	if start >= c.NumRow() || start >= end {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}

	// Calculate byte range to remove
	startByteRemove := c.pos[start].start
	endByteRemove := c.pos[end-1].end

	// Adjust for the length prefix at start position
	if !c.bare {
		startByteRemove -= helper.NumberByteForUvarint(uint64(c.pos[start].end - c.pos[start].start))
	}

	// Calculate bytes being removed
	bytesRemoved := endByteRemove - startByteRemove

	// Delete from position slice and byte slice
	c.pos = slices.Delete(c.pos, start, end)
	c.vals = slices.Delete(c.vals, startByteRemove, endByteRemove)

	// Adjust remaining positions
	for i := start; i < len(c.pos); i++ {
		c.pos[i].start -= bytesRemoved
		c.pos[i].end -= bytesRemoved
	}

	c.numRow = len(c.pos)
}

func (c *StringBase[T]) DeleteFunc(del func(row int) bool) {
	c.unalias()
	if c.NumRow() == 0 {
		return
	}

	newPos := c.pos[:0]
	newVals := c.vals[:0]

	for i := 0; i < c.numRow; i++ {
		if del(i) {
			continue // Skip this row
		}

		// Get current position
		oldPos := c.pos[i]

		// Calculate string length
		strLen := oldPos.end - oldPos.start

		// Add the length prefix to new values
		if !c.bare {
			newVals = binary.AppendUvarint(newVals, uint64(strLen))
		}

		// Set new position start (after the length prefix)
		var newPos0 stringPos
		newPos0.start = len(newVals)

		// Copy string data
		newVals = append(newVals, c.vals[oldPos.start:oldPos.end]...)
		newPos0.end = len(newVals)

		// Add to position list
		newPos = append(newPos, newPos0)
	}

	// Update the column with the new data
	c.vals = newVals
	c.pos = newPos
	c.numRow = len(newPos)
}

func (c *StringBase[T]) startBatchDelete() {
	c.unalias()
	c.indexRemoveKeepIndex = 0
}

func (c *StringBase[T]) batchDeleteKeep(start, end int) {
	for i := start; i < end; i++ {
		c.pos[c.indexRemoveKeepIndex] = c.pos[i]
		c.indexRemoveKeepIndex++
	}
}

func (c *StringBase[T]) endBatchDelete() {
	keep := c.indexRemoveKeepIndex

	// nothing kept → clear everything
	if keep == 0 {
		c.vals = c.vals[:0]
		c.pos = c.pos[:0]
		c.numRow = 0
		return
	}
	// nothing deleted → no work
	if keep == len(c.pos) {
		return
	}

	// compact in-place
	writeOff := 0
	for i := range keep {
		old := c.pos[i]
		strLen := old.end - old.start
		prefixLen := 0
		if !c.bare {
			prefixLen = helper.NumberByteForUvarint(uint64(strLen))
		}
		segStart := old.start - prefixLen
		segLen := prefixLen + strLen

		// slide the [prefix + data] block down to writeOff
		copy(c.vals[writeOff:writeOff+segLen], c.vals[segStart:segStart+segLen])

		// update position to new locations
		c.pos[i].start = writeOff + prefixLen
		c.pos[i].end = c.pos[i].start + strLen

		writeOff += segLen
	}

	c.vals = c.vals[:writeOff]
	c.pos = c.pos[:keep]
	c.numRow = keep
}

// AppendBytes value of bytes for insert
func (c *StringBase[T]) AppendBytes(v []byte) {
	c.appendLen(len(v))
	c.vals = append(c.vals, v...)
	c.numRow++
}

// AppendBytesMulti value of bytes for insert
func (c *StringBase[T]) AppendBytesMulti(v ...[]byte) {
	for _, v := range v {
		c.appendLen(len(v))
		c.vals = append(c.vals, v...)
	}
	c.numRow += len(v)
}

// NumRow return number of row for this block
func (c *StringBase[T]) NumRow() int {
	return c.numRow
}

// Array return a Array type for this column
func (c *StringBase[T]) Array[R interface{ *Array[T] }]() R {
	return R(NewArray[T](c))
}

// Nullable return a nullable type for this column
func (c *StringBase[T]) Nullable[R interface{ *StringNullable[T] }]() R {
	return R(NewStringNullable(c))
}

// LC return a low cardinality type for this column
func (c *StringBase[T]) LC[R interface{ *LowCardinality[T] }]() R {
	return R(NewLC[T](c))
}

// LowCardinality return a low cardinality type for this column
func (c *StringBase[T]) LowCardinality[R interface{ *LowCardinality[T] }]() R {
	return R(NewLC[T](c))
}

// Reset all status and buffer data
//
// Reading data does not require a reset after each read. The reset will be triggered automatically.
//
// However, writing data requires a reset after each write.
func (c *StringBase[T]) Reset() {
	c.numRow = 0
	if c.aliased {
		// Memory of the caller, which is not to be written to.
		c.vals, c.aliased = nil, false
	}
	c.vals = c.vals[:0]
	c.pos = c.pos[:0]
	// The column is empty: lay the values appended next out as the last
	// read or write, so writing them back needs no conversion.
	c.bare = c.bareNext
}

// unalias copies vals before a change when it is the caller's ReadFromBytes buffer.
func (c *StringBase[T]) unalias() {
	if c.aliased {
		c.vals, c.aliased = slices.Clone(c.vals), false
	}
}

// SetWriteBufferSize set write buffer (number of bytes)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *StringBase[T]) SetWriteBufferSize(b int) {
	if cap(c.vals) < b {
		c.vals = append(make([]byte, 0, b), c.vals...)
	}
}

// ReadRaw read raw data from the reader.
//
// NOTE: its for internal use only
func (c *StringBase[T]) ReadRaw(num int) error {
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	if c.state != nil {
		return c.readStates(num)
	}
	c.bareNext = c.r.Revision() >= helper.DbmsMinRevisionWithStringSizeStream
	c.Reset()
	c.numRow = num
	if c.bare {
		return c.readSizeStream(num)
	}
	// Each value takes at least the byte of its length.
	if err := c.r.CheckLen(c.numRow, 1); err != nil {
		return fmt.Errorf("error read string: %w", err)
	}

	for i := 0; i < c.numRow; {
		// Take every whole value already in the read buffer with one copy.
		// vals keeps the wire bytes, length prefixes included, as Write needs.
		if buf := c.r.Buffered(); len(buf) > 0 {
			base := len(c.vals)
			off := 0
			var p stringPos
			for i < c.numRow {
				l, n := binary.Uvarint(buf[off:])
				// A non-minimal length (last prefix byte 0) goes through
				// readValue, which rewrites it minimally as Delete expects.
				if n <= 0 || (n > 1 && buf[off+n-1] == 0) || l > uint64(len(buf)-off-n) {
					break
				}
				p.start = base + off + n
				off += n + int(l)
				p.end = base + off
				c.pos = append(c.pos, p)
				i++
			}
			if off > 0 {
				c.vals = append(c.vals, buf[:off]...)
				c.r.Discard(off)
				continue
			}
		}
		// The next value is not whole in the buffer: read it on its own.
		if err := c.readValue(); err != nil {
			return err
		}
		i++
	}

	return nil
}

// gather replaces the rows by the rows idx names, in order; -1 is the empty
// string.
func (c *StringBase[T]) gather(idx []int) {
	c.unalias()
	size := 0
	for _, j := range idx {
		if j >= 0 {
			p := c.pos[j]
			size += p.end - p.start
			if !c.bare {
				size += helper.NumberByteForUvarint(uint64(p.end - p.start))
			}
		} else if !c.bare {
			size++
		}
	}
	vals := slices.Grow(c.gatherVals[:0], size)
	pos := slices.Grow(c.gatherPos[:0], len(idx))[:len(idx)]
	for i, j := range idx {
		var v []byte
		if j >= 0 {
			v = c.vals[c.pos[j].start:c.pos[j].end]
		}
		if !c.bare {
			vals = binary.AppendUvarint(vals, uint64(len(v)))
		}
		start := len(vals)
		vals = append(vals, v...)
		pos[i] = stringPos{start: start, end: len(vals)}
	}
	c.gatherVals, c.vals = c.vals, vals
	c.gatherPos, c.pos = c.pos, pos
	c.numRow = len(idx)
}

// maxStringChunk bounds how far vals grows ahead of the bytes read.
const maxStringChunk = 1 << 20

// readSizeStream reads num values laid out as from revision 54492: the end of
// each value, counted from the start of the first, then all of their bytes.
func (c *StringBase[T]) readSizeStream(num int) error {
	if num > math.MaxInt/8 {
		return fmt.Errorf("error read string sizes: invalid row count %d: %w", num, io.ErrUnexpectedEOF)
	}
	if err := c.r.CheckLen(num, 8); err != nil {
		return fmt.Errorf("error read string sizes: %w", err)
	}
	var err error
	if c.sizes, err = c.readGrowing(c.sizes[:0], num*8); err != nil {
		return fmt.Errorf("error read string sizes: %w", err)
	}
	c.pos = slices.Grow(c.pos[:0], num)[:num]
	var start uint64
	for i := range c.pos {
		end := binary.LittleEndian.Uint64(c.sizes[i*8:])
		if end < start || end > math.MaxInt {
			//nolint:err113
			return fmt.Errorf("error read string: row %d ends at %d, before its start %d or past the int range", i, end, start)
		}
		c.pos[i] = stringPos{start: int(start), end: int(end)}
		start = end
	}
	if err := c.r.CheckLen(int(start), 1); err != nil {
		return fmt.Errorf("error read string: %w", err)
	}
	if c.vals, err = c.readGrowing(c.vals, int(start)); err != nil {
		return fmt.Errorf("error read string: %w", err)
	}
	return nil
}

// readGrowing reads n bytes into buf, which is empty. It grows buf as the
// bytes arrive, at most doubling, so a corrupt n can't allocate much more than
// the input holds.
func (c *StringBase[T]) readGrowing(buf []byte, n int) ([]byte, error) {
	for len(buf) < n {
		read := len(buf)
		more := min(n-read, max(read, maxStringChunk))
		buf = slices.Grow(buf, more)[:read+more]
		if _, err := c.r.Read(buf[read:]); err != nil {
			// The column began before: data that ends here is cut short. ==
			// on purpose, as in readValue.
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return buf, err
		}
	}
	return buf, nil
}

// readValue reads one length-prefixed value into vals.
func (c *StringBase[T]) readValue() error {
	l, err := c.r.Uvarint()
	if err != nil {
		return fmt.Errorf("error read string len: %w", err)
	}
	// int(l) would truncate on 32-bit targets.
	if l > math.MaxInt {
		return fmt.Errorf("error read string: invalid length %d: %w", l, io.ErrUnexpectedEOF)
	}
	// append length of string to make sure has the same data for write
	c.vals = binary.AppendUvarint(c.vals, l)
	p := stringPos{start: len(c.vals), end: len(c.vals) + int(l)}
	if l > 0 {
		if err := c.r.CheckLen(int(l), 1); err != nil {
			return fmt.Errorf("error read string: %w", err)
		}
		if p.end < p.start {
			return fmt.Errorf("error read string: invalid length %d: %w", l, io.ErrUnexpectedEOF)
		}
		// Grow as the bytes arrive, so a corrupt length can't allocate
		// more than the input holds.
		for len(c.vals) < p.end {
			start := len(c.vals)
			n := min(p.end-start, maxStringChunk)
			c.vals = slices.Grow(c.vals, n)[:start+n]
			if _, err := c.r.Read(c.vals[start:]); err != nil {
				// == on purpose, as io.ReadFull does: the compress reader wraps EOF, and
				// that must stay an error, not become ErrUnexpectedEOF.
				if err == io.EOF && start > p.start {
					err = io.ErrUnexpectedEOF
				}
				return fmt.Errorf("error read string: %w", err)
			}
		}
	}
	c.pos = append(c.pos, p)
	return nil
}

func (c *StringBase[T]) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	c.state = nil
	if isAggregateFunction(ch.ChType) {
		var err error
		c.state, err = newAggregateState(ch.ChType)
		return err
	}
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if !helper.IsString(chType) {
		return &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	return nil
}

func (c *StringBase[T]) ValidateInsert() error {
	if c.state == nil {
		return nil
	}
	for i := range c.pos {
		if err := c.state.checkInsert(c.rowBytes(i)); err != nil {
			return fmt.Errorf("row %d: %w", i, err)
		}
	}
	return nil
}

func (c *StringBase[T]) chconnType() string {
	return "column.StringBase[" + reflect.TypeFor[T]().String() + "]"
}

func (c *StringBase[T]) structType() string {
	return helper.StringStr
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *StringBase[T]) WriteTo(w io.Writer) (int64, error) {
	if c.state != nil {
		return c.writeStates(w)
	}
	bare := readerwriter.Revision(w) >= helper.DbmsMinRevisionWithStringSizeStream
	c.bareNext = bare
	if !bare {
		if !c.bare {
			nw, err := w.Write(c.vals)
			return int64(nw), err
		}
		buf := c.writeBuf[:0]
		for _, p := range c.pos {
			buf = binary.AppendUvarint(buf, uint64(p.end-p.start))
			buf = append(buf, c.vals[p.start:p.end]...)
		}
		c.writeBuf = buf
		nw, err := w.Write(buf)
		return int64(nw), err
	}
	if len(c.pos) == 0 {
		return 0, nil
	}
	buf := c.writeBuf[:0]
	var end uint64
	for _, p := range c.pos {
		end += uint64(p.end - p.start)
		buf = binary.LittleEndian.AppendUint64(buf, end)
	}
	if !c.bare {
		for _, p := range c.pos {
			buf = append(buf, c.vals[p.start:p.end]...)
		}
	}
	c.writeBuf = buf
	nw, err := w.Write(buf)
	if err != nil || !c.bare {
		return int64(nw), err
	}
	nv, err := w.Write(c.vals[:end])
	return int64(nw + nv), err
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *StringBase[T]) HeaderWriter(w *readerwriter.Writer) {
}

func (c *StringBase[T]) appendEmpty() {
	if !c.bare {
		c.vals = append(c.vals, 0)
	}
	c.pos = append(c.pos, stringPos{start: len(c.vals), end: len(c.vals)})
	c.numRow++
}

func (c *StringBase[T]) FullType() string {
	chType := helper.StringStr
	if c.state != nil {
		chType = string(c.columnHeader.ChType)
	}
	if len(c.columnHeader.Name) == 0 {
		return chType
	}
	return string(c.columnHeader.Name) + " " + chType
}

// ToJSON
func (c *StringBase[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	return helper.AppendJSONSting(b, ignoreDoubleQuotes, c.rowBytes(row))
}

func (c *StringBase[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexString))
}

// ReadFromBytes implements ZeroCopyColumn by aliasing data and indexing each
// value's varint length prefix. The column becomes read-only; data must outlive it.
func (c *StringBase[T]) ReadFromBytes(num int, data []byte) (int, error) {
	if num < 0 {
		return 0, fmt.Errorf("string column %q: ReadFromBytes: num must be >= 0, got %d", c.columnHeader.Name, num)
	}
	// Each value takes at least a byte: that of its length, if it has one.
	if num > len(data) {
		return 0, fmt.Errorf("string column %q: %d rows do not fit %d bytes", c.columnHeader.Name, num, len(data))
	}
	if c.state != nil {
		return c.statesFromBytes(num, data)
	}
	c.bareNext = false
	c.Reset()
	// Preallocate pos to num: avoids the log2(n) append growth + memmove on a
	// fresh column, and reuses existing capacity when the column is reused.
	c.pos = slices.Grow(c.pos[:0], num)[:num]
	off := 0
	for i := range num {
		l, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return 0, fmt.Errorf("string column %q: bad length varint at row %d", c.columnHeader.Name, i)
		}
		off += n
		if l > uint64(len(data)-off) {
			return 0, fmt.Errorf("string column %q: value length %d overflows buffer at row %d", c.columnHeader.Name, l, i)
		}
		end := off + int(l)
		c.pos[i] = stringPos{start: off, end: end}
		off = end
	}
	c.vals = data[:off:off] // cap==len so any later append reallocates (never writes into the alias)
	c.aliased = true
	c.numRow = num
	return off, nil
}
