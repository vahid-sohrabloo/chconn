package column

import (
	"database/sql"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// DateNullable is a column of Nullable(T) ClickHouse data type
type DateNullable[T DateType[T]] struct {
	column
	numRow     int
	dataColumn *Date[T]
	values     []byte
	// gatherNullMap is reused by gather.
	gatherNullMap        []byte
	indexRemoveKeepIndex int
}

// NewDateNullable return new DateNullable for DateNullable(T) ClickHouse DataType
func NewDateNullable[T DateType[T]](dataColumn *Date[T]) *DateNullable[T] {
	return &DateNullable[T]{
		dataColumn: dataColumn,
	}
}

// Data get all the data in current block as a slice.
// A NULL is the zero time.
func (c *DateNullable[T]) Data() []time.Time {
	return c.zeroNulls(c.dataColumn.Data())
}

// zeroNulls clears the times of the NULL rows: the server may have a value below
// a NULL, and 0 is a time as well. The last times are those of the rows.
func (c *DateNullable[T]) zeroNulls(times []time.Time) []time.Time {
	rows := times[len(times)-len(c.values):]
	for i, null := range c.values {
		if null == 1 {
			rows[i] = time.Time{}
		}
	}
	return times
}

// Data get all the nullable  data in current block as a slice of pointer.
//
// As an alternative (for better performance).
// You can use `Data` and one of `RowIsNil` and `ReadNil` and `DataNil`  to detect if value is null or not.
func (c *DateNullable[T]) DataP() []*time.Time {
	val := make([]*time.Time, c.NumRow())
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

// Read reads all the data in current block and append to the input. A NULL is the
// zero time.
func (c *DateNullable[T]) Read(value []time.Time) []time.Time {
	return c.zeroNulls(c.dataColumn.Read(value))
}

// ReadP read all value in this block and append to the input slice (for nullable data)
//
// As an alternative (for better performance), You can use `Read` and one of `RowIsNil` and `ReadNil` and `DataNil`
// to detect if value is null or not.
func (c *DateNullable[T]) ReadP(value []*time.Time) []*time.Time {
	for i := 0; i < c.NumRow(); i++ {
		value = append(value, c.RowP(i))
	}
	return value
}

// Row return the value of given row. A NULL is the zero time.
func (c *DateNullable[T]) Row(i int) time.Time {
	if c.values[i] == 1 {
		return time.Time{}
	}
	return c.dataColumn.Row(i)
}

// RowAny return the value of given row
func (c *DateNullable[T]) RowAny(i int) any {
	return c.RowP(i)
}

func (c *DateNullable[T]) Scan(row int, dest any) error {
	if c.RowIsNil(row) {
		// The server may have a value below a NULL.
		var zero T
		switch dest := dest.(type) {
		case *T:
			*dest = zero
			return nil
		case *time.Time:
			*dest = time.Time{}
			return nil
		case **T:
			if dest == nil {
				return scanNull(dest)
			}
			*dest = nil
			return nil
		case **time.Time:
			if dest == nil {
				return scanNull(dest)
			}
			*dest = nil
			return nil
		case *any, sql.Scanner:
			return scanNull(dest)
		}
	}
	switch dest := dest.(type) {
	case *T:
		*dest = c.dataColumn.Base.Row(row)
		return nil
	case **T:
		val := c.dataColumn.Base.Row(row)
		*dest = &val
		return nil
	case *time.Time:
		*dest = c.Row(row)
		return nil
	case **time.Time:
		*dest = c.RowP(row)
		return nil
	case *any:
		*dest = c.RowP(row)
		return nil
	case sql.Scanner:
		return dest.Scan(c.Row(row))
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "**" + c.dataColumn.rtype.String() + " or **time.Time",
	}
}

// RowP return the value of given row for nullable data
// NOTE: Row number start from zero
//
// As an alternative (for better performance), you can use `Row()` to get a value and `RowIsNil()` to check if it is null.
func (c *DateNullable[T]) RowP(row int) *time.Time {
	if c.values[row] == 1 {
		return nil
	}
	val := c.dataColumn.Row(row)
	return &val
}

// ReadAll read all nils state in this block and append to the input
func (c *DateNullable[T]) ReadNil(value []bool) []bool {
	return append(value, *(*[]bool)(unsafe.Pointer(&c.values))...)
}

// DataNil get all nil state in this block
//
// NOTE: the next block overwrites the slice.
func (c *DateNullable[T]) DataNil() []bool {
	return *(*[]bool)(unsafe.Pointer(&c.values))
}

func (c *DateNullable[T]) hidesNull() bool { return true }

// RowIsNil return true if the row is null
func (c *DateNullable[T]) RowIsNil(row int) bool {
	return c.values[row] == 1
}

// Append value for insert
func (c *DateNullable[T]) Append(v time.Time) {
	c.preHookAppend()
	c.values = append(c.values, 0)
	c.dataColumn.Append(v)
}

func (c *DateNullable[T]) timeScore(times []time.Time) timeScore {
	return timeScoreOf(c.dataColumn, times)
}

func (c *DateNullable[T]) appendRaw(v T) {
	c.preHookAppend()
	c.values = append(c.values, 0)
	c.dataColumn.Base.Append(v)
}

func (c *DateNullable[T]) canAppend(value any) bool {
	switch value.(type) {
	case nil:
		return true
	case T:
		return true
	case *T:
		return true
	case time.Time:
		return true
	case *time.Time:
		return true
	case int64:
		return true
	case *int64:
		return true
	default:
		return false
	}
}

func (c *DateNullable[T]) AppendAny(value any) error {
	switch v := value.(type) {
	case T:
		c.appendRaw(v)

		return nil
	case *T:
		if v == nil {
			c.AppendNil()

			return nil
		}
		c.appendRaw(*v)
	case nil:
		c.AppendNil()

		return nil
	case time.Time:
		c.Append(v)

		return nil
	case *time.Time:
		c.AppendP(v)

		return nil
	case *int64:
		if v == nil {
			c.AppendNil()

			return nil
		}
		c.Append(time.Unix(*v, 0))
	case int64:
		c.Append(time.Unix(v, 0))

		return nil
	default:
		return fmt.Errorf("invalid type %T", value)
	}
	return nil
}

// AppendMulti value for insert
func (c *DateNullable[T]) AppendMulti(v ...time.Time) {
	c.preHookAppend()
	c.values = append(c.values, make([]uint8, len(v))...)
	c.dataColumn.AppendMulti(v...)
}

// AppendP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *DateNullable[T]) AppendP(v *time.Time) {
	if v == nil {
		c.AppendNil()
		return
	}
	c.Append(*v)
}

// AppendMultiP nullable value for insert
//
// as an alternative (for better performance), you can use `Append` and `AppendNil` to insert a value
func (c *DateNullable[T]) AppendMultiP(v ...*time.Time) {
	for _, v := range v {
		if v == nil {
			c.AppendNil()
			continue
		}
		c.Append(*v)
	}
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *DateNullable[T]) Remove(n int) {
	if c.NumRow() == 0 || c.NumRow() <= n {
		return
	}
	c.values = c.values[:n]
	c.dataColumn.Remove(n)
	c.numRow = len(c.values)
}

func (c *DateNullable[T]) Delete(start, end int) {
	if c.NumRow() == 0 || c.NumRow() <= start {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}
	c.values = slices.Delete(c.values, start, end)
	c.dataColumn.Delete(start, end)
	c.numRow = len(c.values)
}

func (c *DateNullable[T]) DeleteFunc(del func(row int) bool) {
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

func (c *DateNullable[T]) startBatchDelete() {
	c.indexRemoveKeepIndex = 0
	c.dataColumn.startBatchDelete()
}

func (c *DateNullable[T]) batchDeleteKeep(start, end int) {
	for i := start; i < end; i++ {
		c.values[c.indexRemoveKeepIndex] = c.values[i]
		c.indexRemoveKeepIndex++
	}
	c.dataColumn.batchDeleteKeep(start, end)
}

func (c *DateNullable[T]) endBatchDelete() {
	clear(c.values[c.indexRemoveKeepIndex:]) // zero/nil out the obsolete elements, for GC
	c.values = c.values[:c.indexRemoveKeepIndex]
	c.numRow = len(c.values)
	c.dataColumn.endBatchDelete()
}

// Append nil value for insert
func (c *DateNullable[T]) AppendNil() {
	c.preHookAppend()
	c.values = append(c.values, 1)
	var emptyValue T
	c.dataColumn.Base.Append(emptyValue)
}

// NumRow return number of row for this block
func (c *DateNullable[T]) NumRow() int {
	return c.dataColumn.NumRow()
}

// Array return a Array type for this column
func (c *DateNullable[T]) Array[R interface{ *ArrayNullable[time.Time] }]() R {
	return R(NewArrayNullable[time.Time](c))
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *DateNullable[T]) Reset() {
	c.numRow = 0
	c.values = c.values[:0]
	c.dataColumn.Reset()
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *DateNullable[T]) SetWriteBufferSize(row int) {
	if cap(c.values) < row {
		c.values = append(make([]byte, 0, row), c.values...)
	}
	c.dataColumn.SetWriteBufferSize(row)
}

// readNonNull reads num values that are not NULL, as a Sparse column holds them.
func (c *DateNullable[T]) readNonNull(num int) error {
	c.Reset()
	c.numRow = num
	c.values = helper.ResetSlice(c.values, num, true)
	return c.dataColumn.ReadRaw(num)
}

// gather replaces the rows by the rows idx names, in order; -1 is NULL.
func (c *DateNullable[T]) gather(idx []int) {
	c.gatherNullMap, c.values = c.values, gatherNullMap(c.gatherNullMap, c.values, idx)
	c.dataColumn.gather(idx)
	c.numRow = len(idx)
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *DateNullable[T]) ReadRaw(num int) error {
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

func (c *DateNullable[T]) readBuffer() error {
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
func (c *DateNullable[T]) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	err := c.column.ReadHeader(r, serverInfo)
	if err != nil {
		return err
	}

	return c.dataColumn.ReadHeader(r, serverInfo)
}

func (c *DateNullable[T]) SetColumnHeader(ch ColumnHeader) error {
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
			goToChType: c.structType(),
			chconnType: c.chconnType(),
		}
	}
	return nil
}

func (c *DateNullable[T]) ValidateInsert() error {
	return c.dataColumn.validate(c.values)
}

func (c *DateNullable[T]) chconnType() string {
	return "DateNullable[" + reflect.TypeFor[T]().String() + "]"
}

func (c *DateNullable[T]) valuesColumn() ColumnCore {
	return c.dataColumn
}

func (c *DateNullable[T]) structType() string {
	return strings.ReplaceAll(helper.NullableTypeStr, "<type>", c.dataColumn.structType())
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *DateNullable[T]) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(c.values)
	if err != nil {
		return int64(n), fmt.Errorf("write nullable data: %w", err)
	}

	nw, err := c.dataColumn.WriteTo(w)
	return nw + int64(n), err
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *DateNullable[T]) HeaderWriter(w *readerwriter.Writer) {
}

func elemOfDateNullable[T DateType[T]](c *DateNullable[T], arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArrayNullable(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *DateNullable[T]) FullType() string {
	if len(c.columnHeader.Name) == 0 {
		return "Nullable(" + c.dataColumn.FullType() + ")"
	}
	return string(c.columnHeader.Name) + " Nullable(" + c.dataColumn.FullType() + ")"
}

func (c DateNullable[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if c.RowIsNil(row) {
		return append(b, "null"...)
	}
	return c.dataColumn.ToJSON(row, ignoreDoubleQuotes, b)
}

func (c *DateNullable[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexNullable))
	c.dataColumn.writeBinaryDataTo(w)
}
