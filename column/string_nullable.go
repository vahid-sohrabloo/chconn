package column

import (
	"database/sql"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// StringNullable is a column of Nullable(T) ClickHouse data type
type StringNullable[T ~string] struct {
	column
	numRow     int
	dataColumn *StringBase[T]
	values     []byte
	// gatherNullMap is reused by gather.
	gatherNullMap        []byte
	indexRemoveKeepIndex int
}

// NewStringNullable return new StringNullable for StringNullable(T) ClickHouse DataType
func NewStringNullable[T ~string](dataColumn *StringBase[T]) *StringNullable[T] {
	return &StringNullable[T]{
		dataColumn: dataColumn,
	}
}

// Data get all the data in current block as a slice.
func (c *StringNullable[T]) Data() []T {
	return c.dataColumn.Data()
}

// Data get all the nullable  data in current block as a slice of pointer.
//
// As an alternative (for better performance).
// You can use `Data` and one of `RowIsNil` and `ReadNil` and `DataNil`  to detect if value is null or not.
func (c *StringNullable[T]) DataP() []*T {
	val := make([]*T, c.NumRow())
	for i, d := range c.dataColumn.Data() {
		if c.RowIsNil(i) {
			val[i] = nil
		} else {
			// make a copy of the value
			v := d
			val[i] = &v
		}
	}
	return val
}

// Read reads all the data in current block and append to the input.
func (c *StringNullable[T]) Read(value []T) []T {
	return c.dataColumn.Read(value)
}

// ReadP read all value in this block and append to the input slice (for nullable data)
//
// As an alternative (for better performance), You can use `Read` and one of `RowIsNil` and `ReadNil` and `DataNil`
// to detect if value is null or not.
func (c *StringNullable[T]) ReadP(value []*T) []*T {
	for i := 0; i < c.NumRow(); i++ {
		value = append(value, c.RowP(i))
	}
	return value
}

// Row return the value of given row
func (c *StringNullable[T]) Row(i int) T {
	return c.dataColumn.Row(i)
}

// Row return the value of given row as bytes
func (c *StringNullable[T]) RowBytes(i int) []byte {
	return c.dataColumn.RowBytes(i)
}

// RowAny return the value of given row
func (c *StringNullable[T]) RowAny(i int) any {
	return c.RowP(i)
}

func (c *StringNullable[T]) Scan(row int, dest any) error {
	if c.RowIsNil(row) {
		switch d := dest.(type) {
		case *T:
			// The server may have a value below a NULL.
			*d = ""
			return nil
		case **T:
			*d = nil
			return nil
		case *[]byte, **[]byte, *any, sql.Scanner:
			return scanNull(dest)
		}
	}
	switch d := dest.(type) {
	case *T:
		*d = c.Row(row)
		return nil
	case **T:
		*d = c.RowP(row)
		return nil
	case *[]byte, **[]byte:
		return c.dataColumn.Scan(row, dest)
	case *any:
		*d = c.Row(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.Row(row))
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "**" + reflect.TypeOf(c.Row(row)).String() + " or **[]byte",
	}
}

// RowP return the value of given row for nullable data
// NOTE: Row number start from zero
//
// As an alternative (for better performance), you can use `Row()` to get a value and `RowIsNil()` to check if it is null.
func (c *StringNullable[T]) RowP(row int) *T {
	if c.values[row] == 1 {
		return nil
	}
	val := c.dataColumn.Row(row)
	return &val
}

// ReadAll read all nils state in this block and append to the input
func (c *StringNullable[T]) ReadNil(value []bool) []bool {
	return append(value, *(*[]bool)(unsafe.Pointer(&c.values))...)
}

// DataNil get all nil state in this block
//
// NOTE: the next block overwrites the slice.
func (c *StringNullable[T]) DataNil() []bool {
	return *(*[]bool)(unsafe.Pointer(&c.values))
}

func (c *StringNullable[T]) hidesNull() bool { return true }

// RowIsNil return true if the row is null
func (c *StringNullable[T]) RowIsNil(row int) bool {
	return c.values[row] == 1
}

// Append value for insert
func (c *StringNullable[T]) Append(v T) {
	c.preHookAppend()
	c.values = append(c.values, 0)
	c.dataColumn.Append(v)
}

func (c *StringNullable[T]) canAppend(value any) bool {
	switch value.(type) {
	case T:
		return true
	//nolint:gocritic // to ignore caseOrder
	case string:
		return true
	case []byte:
		return true
	case *string:
		return true
	case *[]byte:
		return true
	case nil:
		return true
	}
	return false
}

func (c *StringNullable[T]) AppendAny(value any) error {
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
			c.AppendNil()
			return nil
		}
		var tmp = T(*v)
		c.AppendP(&tmp)
	case *[]byte:
		if v == nil {
			c.AppendNil()
			return nil
		}
		c.AppendBytes(*v)
	case nil:
		c.AppendNil()
	default:
		return fmt.Errorf("cannot convert %T to string", value)
	}
	return nil
}

// Append value for insert
func (c *StringNullable[T]) AppendMulti(v ...T) {
	c.preHookAppendMulti(len(v))
	c.values = append(c.values, make([]uint8, len(v))...)
	c.dataColumn.AppendMulti(v...)
}

// Append value for insert
func (c *StringNullable[T]) AppendBytes(v []byte) {
	c.preHookAppend()
	c.values = append(c.values, 0)
	c.dataColumn.AppendBytes(v)
}

// Append value for insert
func (c *StringNullable[T]) AppendBytesMulti(v ...[]byte) {
	c.preHookAppendMulti(len(v))
	c.values = append(c.values, make([]uint8, len(v))...)
	c.dataColumn.AppendBytesMulti(v...)
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *StringNullable[T]) Remove(n int) {
	if c.NumRow() == 0 || c.NumRow() <= n {
		return
	}
	c.values = c.values[:n]
	c.dataColumn.Remove(n)
}

func (c *StringNullable[T]) Delete(start, end int) {
	if c.NumRow() == 0 || c.NumRow() <= start {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}
	c.values = append(c.values[:start], c.values[end:]...)
	c.dataColumn.Delete(start, end)
}

func (c *StringNullable[T]) DeleteFunc(del func(row int) bool) {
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

func (c *StringNullable[T]) startBatchDelete() {
	c.indexRemoveKeepIndex = 0
	c.dataColumn.startBatchDelete()
}

func (c *StringNullable[T]) batchDeleteKeep(start, end int) {
	for i := start; i < end; i++ {
		c.values[c.indexRemoveKeepIndex] = c.values[i]
		c.indexRemoveKeepIndex++
	}
	c.dataColumn.batchDeleteKeep(start, end)
}

func (c *StringNullable[T]) endBatchDelete() {
	clear(c.values[c.indexRemoveKeepIndex:]) // zero/nil out the obsolete elements, for GC
	c.values = c.values[:c.indexRemoveKeepIndex]
	c.numRow = len(c.values)
	c.dataColumn.endBatchDelete()
}

// AppendP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *StringNullable[T]) AppendP(v *T) {
	if v == nil {
		c.AppendNil()
		return
	}
	c.Append(*v)
}

// AppendMultiP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *StringNullable[T]) AppendMultiP(v ...*T) {
	for _, v := range v {
		if v == nil {
			c.AppendNil()
			continue
		}
		c.Append(*v)
	}
}

// Append nil value for insert
func (c *StringNullable[T]) AppendNil() {
	c.preHookAppend()
	c.values = append(c.values, 1)
	c.dataColumn.appendEmpty()
}

// NumRow return number of row for this block
func (c *StringNullable[T]) NumRow() int {
	return c.dataColumn.NumRow()
}

// Array return a Array type for this column
func (c *StringNullable[T]) Array[R interface{ *ArrayNullable[T] }]() R {
	return R(NewArrayNullable[T](c))
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *StringNullable[T]) Reset() {
	c.numRow = 0
	c.values = c.values[:0]
	c.dataColumn.Reset()
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *StringNullable[T]) SetWriteBufferSize(row int) {
	if cap(c.values) < row {
		c.values = append(make([]byte, 0, row), c.values...)
	}
	c.dataColumn.SetWriteBufferSize(row)
}

// readNonNull reads num values that are not NULL, as a Sparse column holds them.
func (c *StringNullable[T]) readNonNull(num int) error {
	c.Reset()
	c.numRow = num
	c.values = helper.ResetSlice(c.values, num, true)
	return c.dataColumn.ReadRaw(num)
}

// gather replaces the rows by the rows idx names, in order; -1 is NULL.
func (c *StringNullable[T]) gather(idx []int) {
	c.gatherNullMap, c.values = c.values, gatherNullMap(c.gatherNullMap, c.values, idx)
	c.dataColumn.gather(idx)
	c.numRow = len(idx)
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *StringNullable[T]) ReadRaw(num int) error {
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	c.Reset()
	c.numRow = num

	err := c.readBuffer()
	if err != nil {
		return fmt.Errorf("read nullable data: %w", err)
	}
	return c.dataColumn.ReadRaw(num)
}

func (c *StringNullable[T]) readBuffer() error {
	err := c.r.CheckLen(c.numRow, 1)
	if err != nil {
		return err
	}
	if c.values, err = readValues(c.r, c.values, c.numRow, 1, false); err != nil {
		return fmt.Errorf("read nullable data: %w", err)
	}
	return nil
}

// ReadHeader reads header data from reader
// it uses internally
func (c *StringNullable[T]) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	err := c.column.ReadHeader(r, serverInfo)
	if err != nil {
		return err
	}
	return c.dataColumn.ReadHeader(r, serverInfo)
}

func (c *StringNullable[T]) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if !helper.IsNullable(chType) {
		return &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	if err := c.dataColumn.SetColumnHeader(ColumnHeader{
		ChType: chType[helper.LenNullableStr : len(chType)-1],
	}); err != nil {
		if !isInvalidType(err) {
			return err
		}
		return &ErrInvalidType{
			sameLayout: sameLayout(err),
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	return nil
}

func (c *StringNullable[T]) ValidateInsert() error {
	return c.dataColumn.ValidateInsert()
}

func (c *StringNullable[T]) chconnType() string {
	return "StringNullable[" + reflect.TypeFor[T]().String() + "]"
}

func (c *StringNullable[T]) valuesColumn() ColumnCore {
	return c.dataColumn
}

func (c *StringNullable[T]) structType() string {
	return strings.ReplaceAll(helper.NullableTypeStr, "<type>", c.dataColumn.structType())
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *StringNullable[T]) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(c.values)
	if err != nil {
		return int64(n), fmt.Errorf("write nullable data: %w", err)
	}

	nw, err := c.dataColumn.WriteTo(w)
	return nw + int64(n), err
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *StringNullable[T]) HeaderWriter(w *readerwriter.Writer) {
}

func elemOfStringNullable[T ~string](c *StringNullable[T], arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArrayNullable(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *StringNullable[T]) FullType() string {
	if len(c.columnHeader.Name) == 0 {
		return "Nullable(" + c.dataColumn.FullType() + ")"
	}
	return string(c.columnHeader.Name) + " Nullable(" + c.dataColumn.FullType() + ")"
}

func (c *StringNullable[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if c.RowIsNil(row) {
		return append(b, "null"...)
	}
	return c.dataColumn.ToJSON(row, ignoreDoubleQuotes, b)
}

func (c *StringNullable[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexNullable))
	c.dataColumn.writeBinaryDataTo(w)
}
