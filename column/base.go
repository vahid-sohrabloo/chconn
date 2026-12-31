package column

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"unsafe"

	"github.com/chconn-drivers/chconn/v4/internal/helper"
	"github.com/chconn-drivers/chconn/v4/internal/readerwriter"
	"github.com/chconn-drivers/chconn/v4/shared"
	"github.com/chconn-drivers/chconn/v4/types"
)

// BaseType is a type constraint for all fixed-size ClickHouse column types.
// It includes Go primitive types and chconn's large numeric types (Int128, Int256, etc.),
// as well as fixed-size byte arrays up to [74]byte for FixedString columns.
type BaseType interface {
	~uint8 | ~uint16 | ~uint32 | ~uint64 | ~int8 | ~int16 | ~int32 | ~int64 | ~float32 | ~float64 | ~bool |
		types.Int128 | types.Int256 | types.Uint128 | types.Uint256 | types.Decimal128 | types.Decimal256 |
		// repeated types [...]byte. go not support array size  in generic type
		// https://github.com/golang/go/issues/44253
		~[1]byte | ~[2]byte | ~[3]byte | ~[4]byte | ~[5]byte | ~[6]byte | ~[7]byte | ~[8]byte | ~[9]byte | ~[10]byte | ~[11]byte |
		~[12]byte | ~[13]byte | ~[14]byte | ~[15]byte | ~[16]byte | ~[17]byte | ~[18]byte | ~[19]byte | ~[20]byte |
		~[21]byte | ~[22]byte | ~[23]byte | ~[24]byte | ~[25]byte | ~[26]byte | ~[27]byte | ~[28]byte | ~[29]byte |
		~[30]byte | ~[31]byte | ~[32]byte | ~[33]byte | ~[34]byte | ~[35]byte | ~[36]byte | ~[37]byte | ~[38]byte |
		~[39]byte | ~[40]byte | ~[41]byte | ~[42]byte | ~[43]byte | ~[44]byte | ~[45]byte | ~[46]byte | ~[47]byte |
		~[48]byte | ~[49]byte | ~[50]byte | ~[51]byte | ~[52]byte | ~[53]byte | ~[54]byte | ~[55]byte | ~[56]byte |
		~[57]byte | ~[58]byte | ~[59]byte | ~[60]byte | ~[61]byte | ~[62]byte | ~[63]byte | ~[64]byte | ~[65]byte |
		~[66]byte | ~[67]byte | ~[68]byte | ~[69]byte | ~[70]byte | ~[71]byte | ~[72]byte | ~[73]byte | ~[74]byte
}

type decimalType int

const (
	decimalTypeNone decimalType = iota
	decimal128Type
	decimal256Type
	decimal32Type // this and the next are those of isShort
	decimal64Type
)

// Column use for most (fixed size) ClickHouse Columns type
type Base[T BaseType] struct {
	column
	size                 int
	strict               bool
	numRow               int
	kind                 reflect.Kind
	rtype                reflect.Type
	values               []T
	aliased              bool // values is memory of the caller of ReadFromBytes
	params               []any
	decimalType          decimalType
	decimalScale         int
	inVariant            bool // see markInVariant
	isEnum8              bool
	isEnum16             bool
	enumStringMap        map[int16]string
	enumOf               []byte // the values enumStringMap is of
	enumHas              []bool // the numbers of enumStringMap by enumIndex, for checkEnum
	enumType             []byte // the type that SetColumnHeader has checked; SetType can give another
	gatherData           []T
	indexRemoveKeepIndex int
}

// New create a new column
func New[T BaseType]() *Base[T] {
	var tmpValue T
	size := int(unsafe.Sizeof(tmpValue))
	return &Base[T]{
		size:   size,
		strict: true,
		kind:   reflect.TypeOf(tmpValue).Kind(),
		rtype:  reflect.TypeOf(tmpValue),
	}
}

// Data get all the data in current block as a slice.
//
// NOTE: the slice is the memory of the column, and the next block OVERWRITES it. To keep the values,
// copy the slice or use Read.
func (c *Base[T]) Data() []T {
	return c.values
}

// Read reads all the data in current block and append to the input.
func (c *Base[T]) Read(value []T) []T {
	return append(value, c.Data()...)
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Base[T]) Row(row int) T {
	return c.values[row]
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
//
// A Decimal of at most 18 digits is a types.Decimal, which has its scale.
func (c *Base[T]) RowAny(row int) any {
	if c.decimalType >= decimal32Type { // isShort, for a function that is small enough to be inlined
		return c.decimalAny(row)
	}
	return c.values[row]
}

// Append value for insert
func (c *Base[T]) Append(v T) {
	c.preHookAppend()
	c.values = append(c.values, v)
	c.numRow++
}

// Set value at given row
//
// NOTE: Row number start from zero
func (c *Base[T]) SetAt(row int, v T) {
	c.unalias()
	c.values[row] = v
}

func (c *Base[T]) canAppend(value any) bool {
	if _, ok := value.(T); ok {
		return true
	}
	if d, ok := value.(types.Decimal); ok {
		_, err := c.fromDecimal(d)
		return err == nil
	}
	v := reflect.ValueOf(value)
	return v.Kind() == c.kind && v.Type().ConvertibleTo(c.rtype) && !c.losesScale(value)
}

// losesScale reports whether value is a Decimal and c a column of integers, which would
// store its digits: 1.23 as 123. The type of a column is not known before it has a
// header: it can be a Decimal, which takes integers.
func (c *Base[T]) losesScale(value any) bool {
	switch value.(type) {
	case types.Decimal32, types.Decimal64, types.Decimal128, types.Decimal256:
	default:
		return false
	}
	chType := c.columnHeader.ChType
	if len(chType) == 0 && c.inVariant {
		chType = []byte(c.getChTypeFromKind()) // a type of the user can say that it is a Decimal
	}
	return len(chType) > 0 && !bytes.Contains(chType, []byte(helper.DecimalStr))
}

func (c *Base[T]) setInVariant() {
	c.inVariant = true
}

func (c *BaseNullable[T]) setInVariant() {
	c.dataColumn.setInVariant()
}

func (c *LowCardinality[T]) setInVariant() {
	markInVariant(c.dictColumn)
}

// markInVariant tells the columns in col, a member of a Variant, that they are of the
// type that their Go type stands for, as the Variant has no header to tell them.
func markInVariant(col ColumnCore) {
	switch c := col.(type) {
	case interface{ setInVariant() }:
		c.setInVariant()
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, value := c.keyAndValue()
		markInVariant(key)
		markInVariant(value)
	case interface{ Column() ColumnCore }: // an Array
		markInVariant(c.Column())
	case interface{ Columns() []ColumnCore }: // a tuple
		for _, item := range c.Columns() {
			markInVariant(item)
		}
	}
}

func (c *Base[T]) appendsExactly(value any) bool {
	if d, ok := value.(types.Decimal); ok {
		return c.isDecimal() && d.Scale == c.getDecimalScale() && c.canAppend(value)
	}
	_, ok := value.(T)
	return ok
}

// AppendAny appends a value of any type to the column, using reflection if needed.
// Returns an error if the value cannot be converted to the column's type.
func (c *Base[T]) AppendAny(value any) error {
	if v, ok := value.(T); ok {
		c.Append(v)
		return nil
	}
	if d, ok := value.(types.Decimal); ok {
		v, err := c.fromDecimal(d)
		if err != nil {
			return err
		}
		c.Append(v)
		return nil
	}

	val := reflect.ValueOf(value)
	if val.Kind() == c.kind && val.Type().ConvertibleTo(c.rtype) {
		if c.losesScale(value) {
			return fmt.Errorf("a %T has no scale in a column of type %s", value, c.FullType())
		}
		c.Append(val.Convert(c.rtype).Interface().(T))
		return nil
	}

	return fmt.Errorf("invalid type: %T, expected type: %s", value, c.rtype)
}

// AppendMulti value for insert
func (c *Base[T]) AppendMulti(v ...T) {
	c.preHookAppendMulti(len(v))
	c.values = append(c.values, v...)
	c.numRow += len(v)
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *Base[T]) Remove(n int) {
	c.unalias()
	if c.NumRow() == 0 || c.NumRow() <= n {
		return
	}
	c.values = c.values[:n]
	c.numRow = len(c.values)
}

// Delete removes rows in the range [start, end) from the column.
func (c *Base[T]) Delete(start, end int) {
	c.unalias()
	if c.NumRow() == 0 || c.NumRow() <= start {
		return
	}

	if end > c.NumRow() {
		end = c.NumRow()
	}

	c.values = slices.Delete(c.values, start, end)
	c.numRow = len(c.values)
}

func (c *Base[T]) startBatchDelete() {
	c.unalias()
	c.indexRemoveKeepIndex = 0
}

func (c *Base[T]) batchDeleteKeep(start, end int) {
	for i := start; i < end; i++ {
		c.values[c.indexRemoveKeepIndex] = c.values[i]
		c.indexRemoveKeepIndex++
	}
}

func (c *Base[T]) endBatchDelete() {
	clear(c.values[c.indexRemoveKeepIndex:]) // zero/nil out the obsolete elements, for GC
	c.values = c.values[:c.indexRemoveKeepIndex]
	c.numRow = len(c.values)
}

// Remove inserted values
func (c *Base[T]) DeleteFunc(del func(row int) bool) {
	c.unalias()
	if c.NumRow() == 0 {
		return
	}
	i := 0
	for j := range c.values {
		if !del(j) {
			c.values[i] = c.values[j]
			i++
		}
	}
	clear(c.values[i:]) // zero/nil out the obsolete elements, for GC
	c.values = c.values[:i]
	c.numRow = len(c.values)
}

// NumRow return number of row for this block
func (c *Base[T]) NumRow() int {
	return c.numRow
}

// Array return a Array type for this column
func (c *Base[T]) Array[R interface{ *Array[T] }]() R {
	return R(NewArray[T](c))
}

// Nullable return a nullable type for this column
func (c *Base[T]) Nullable[R interface{ *BaseNullable[T] }]() R {
	return R(NewBaseNullable(c))
}

// LC return a low cardinality type for this column
func (c *Base[T]) LC[R interface{ *LowCardinality[T] }]() R {
	return R(NewLC[T](c))
}

// LowCardinality return a low cardinality type for this column
func (c *Base[T]) LowCardinality[R interface{ *LowCardinality[T] }]() R {
	return R(NewLowCardinality[T](c))
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *Base[T]) Reset() {
	c.numRow = 0
	if c.aliased {
		// Memory of the caller, which is not to be written to.
		c.values, c.aliased = nil, false
		return
	}
	c.values = c.values[:0]
}

// unalias copies values before a change when it is the caller's ReadFromBytes buffer.
func (c *Base[T]) unalias() {
	if c.aliased {
		c.values, c.aliased = slices.Clone(c.values), false
	}
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *Base[T]) SetWriteBufferSize(row int) {
	if cap(c.values) < row {
		c.values = append(make([]T, 0, row), c.values...)
	}
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *Base[T]) ReadRaw(num int) error {
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	c.Reset()
	c.numRow = num
	if err := c.readBuffer(); err != nil {
		c.Reset() // part of this block over the last one
		return fmt.Errorf("read data: %w", err)
	}
	c.readBufferHook()
	return nil
}

// gather replaces the rows by the rows idx names, in order; -1 is the
// default value.
func (c *Base[T]) gather(idx []int) {
	c.unalias()
	out := helper.ResetSlice(c.gatherData, len(idx), false)
	var zero T
	for i, j := range idx {
		if j < 0 {
			out[i] = zero
		} else {
			out[i] = c.values[j]
		}
	}
	c.gatherData, c.values = c.values, out
	c.numRow = len(idx)
}

func (c *Base[T]) readBuffer() error {
	var err error
	c.values, err = readValues(c.r, c.values, c.numRow, c.size, false)
	c.numRow = len(c.values)
	return err
}

// ReadHeader reads header data from reader
// it uses internally
func (c *Base[T]) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	return c.column.ReadHeader(r, serverInfo)
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *Base[T]) HeaderWriter(w *readerwriter.Writer) {
}

func elemOfBase[T BaseType](c *Base[T], arrayLevel int, nullable, lc bool) ColumnCore {
	if lc {
		return elemOfLowCardinality(c.LowCardinality(), arrayLevel, nullable)
	}
	if nullable {
		return elemOfBaseNullable(c.Nullable(), arrayLevel)
	}
	if arrayLevel > 0 {
		return elemOfArray(c.Array(), arrayLevel-1)
	}
	return c
}

// FullType returns the full ClickHouse type string including the column name if set.
func (c *Base[T]) FullType() string {
	chType := string(c.columnHeader.ChType)
	if chType == "" {
		chType = c.getChTypeFromKind()
	}
	if len(c.columnHeader.Name) == 0 {
		return chType
	}
	return string(c.columnHeader.Name) + " " + chType
}

type getCHType interface {
	GetCHType() string
}

func (c *Base[T]) getChTypeFromKind() string {
	var tmpT T
	if v, ok := any(tmpT).(getCHType); ok {
		return v.GetCHType()
	}
	kind := c.kind

	if kind == reflect.Bool {
		return "Bool"
	} else if kind == reflect.Int8 {
		if c.isEnum8 {
			return "Enum8"
		}
		return "Int8"
	} else if kind == reflect.Int16 {
		if c.isEnum16 {
			return "Enum16"
		}
		return "Int16"
	} else if kind == reflect.Int32 {
		return "Int32"
	} else if kind == reflect.Int64 {
		return "Int64"
	} else if kind == reflect.Uint8 {
		return "UInt8"
	} else if kind == reflect.Uint16 {
		return "UInt16"
	} else if kind == reflect.Uint32 {
		return "UInt32"
	} else if kind == reflect.Uint64 {
		return "UInt64"
	} else if kind == reflect.Float32 {
		return "Float32"
	} else if kind == reflect.Float64 {
		return "Float64"
	} else if kind == reflect.Array && c.rtype.Elem().Kind() == reflect.Uint8 {
		return "FixedString(" + strconv.Itoa(c.rtype.Len()) + ")"
	} else {
		panic(fmt.Sprintf("unsupported type: %s (%s)", c.kind, string(c.Type())))
	}
}

type writeBinaryDataTo interface {
	WriteBinaryDataTo(w *readerwriter.Writer) string
}

func (c *Base[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	var tmpT T
	if v, ok := any(tmpT).(writeBinaryDataTo); ok {
		v.WriteBinaryDataTo(w)
		return
	}
	switch c.kind {
	case reflect.Bool:
		w.Uint8(uint8(helper.BinaryTypeIndexBool))
	case reflect.Int8:
		if c.isEnum8 {
			w.Uint8(uint8(helper.BinaryTypeIndexEnum8))
		} else {
			w.Uint8(uint8(helper.BinaryTypeIndexInt8))
		}
	case reflect.Int16:
		if c.isEnum16 {
			w.Uint8(uint8(helper.BinaryTypeIndexEnum16))
		} else {
			w.Uint8(uint8(helper.BinaryTypeIndexInt16))
		}
	case reflect.Int32:
		w.Uint8(uint8(helper.BinaryTypeIndexInt32))
	case reflect.Int64:
		w.Uint8(uint8(helper.BinaryTypeIndexInt64))
	case reflect.Uint8:
		w.Uint8(uint8(helper.BinaryTypeIndexUInt8))
	case reflect.Uint16:
		w.Uint8(uint8(helper.BinaryTypeIndexUInt16))
	case reflect.Uint32:
		w.Uint8(uint8(helper.BinaryTypeIndexUInt32))
	case reflect.Uint64:
		w.Uint8(uint8(helper.BinaryTypeIndexUInt64))
	case reflect.Float32:
		w.Uint8(uint8(helper.BinaryTypeIndexFloat32))
	case reflect.Float64:
		w.Uint8(uint8(helper.BinaryTypeIndexFloat64))
	default:
		panic(fmt.Sprintf("unsupported type: %s", c.kind))
	}
}

type appender interface {
	Append([]byte) []byte
}

//nolint:funlen,gocyclo
func (c *Base[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	val := c.Row(row)
	switch c.kind {
	case reflect.Bool:
		if *(*bool)(unsafe.Pointer(&val)) {
			return append(b, "true"...)
		} else {
			return append(b, "false"...)
		}
	case reflect.Int8:
		if c.isEnum8 {
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(c.enumStringMap[int16(*(*int8)(unsafe.Pointer(&val)))]))
		}
		return strconv.AppendInt(b, int64(*(*int8)(unsafe.Pointer(&val))), 10)
	case reflect.Int16:
		if c.isEnum16 {
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(c.enumStringMap[*(*int16)(unsafe.Pointer(&val))]))
		}
		return strconv.AppendInt(b, int64(*(*int16)(unsafe.Pointer(&val))), 10)
	case reflect.Int32:
		if c.decimalType == decimal32Type {
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			b = (*types.Decimal32)(unsafe.Pointer(&val)).Append(c.getDecimalScale(), b)
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			return b
		}
		return strconv.AppendInt(b, int64(*(*int32)(unsafe.Pointer(&val))), 10)
	case reflect.Int64:
		if !ignoreDoubleQuotes {
			b = append(b, '"')
		}
		if c.decimalType == decimal64Type {
			b = (*types.Decimal64)(unsafe.Pointer(&val)).Append(c.getDecimalScale(), b)
		} else {
			b = strconv.AppendInt(b, *(*int64)(unsafe.Pointer(&val)), 10)
		}
		if !ignoreDoubleQuotes {
			b = append(b, '"')
		}
		return b
	case reflect.Uint8:
		return strconv.AppendUint(b, uint64(*(*uint8)(unsafe.Pointer(&val))), 10)
	case reflect.Uint16:
		if val, ok := any(val).(types.BFloat16); ok {
			v := float64(val.Float32())
			if math.IsInf(v, 0) || math.IsNaN(v) {
				return append(b, "null"...)
			}
			return strconv.AppendFloat(b, v, 'f', -1, 32)
		}
		return strconv.AppendUint(b, uint64(*(*uint16)(unsafe.Pointer(&val))), 10)
	case reflect.Uint32:
		return strconv.AppendUint(b, uint64(*(*uint32)(unsafe.Pointer(&val))), 10)
	case reflect.Uint64:
		if !ignoreDoubleQuotes {
			b = append(b, '"')
		}
		b = strconv.AppendUint(b, *(*uint64)(unsafe.Pointer(&val)), 10)
		if !ignoreDoubleQuotes {
			b = append(b, '"')
		}
		return b
	case reflect.Float32:
		v := float64(*(*float32)(unsafe.Pointer(&val)))
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return append(b, "null"...)
		}
		return strconv.AppendFloat(b, v, 'f', -1, 32)
	case reflect.Float64:
		v := *(*float64)(unsafe.Pointer(&val))
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return append(b, "null"...)
		}
		return strconv.AppendFloat(b, *(*float64)(unsafe.Pointer(&val)), 'f', -1, 64)
		// TODO: support more types
	default:
		if val, ok := any(val).(appender); ok {
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			b = val.Append(b)
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			return b
		}
		if val, ok := any(val).(fmt.Stringer); ok {
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(val.String()))
		}
		if c.kind == reflect.Array && c.rtype.Elem().Kind() == reflect.Uint8 {
			arrayLength := c.rtype.Len()
			byteSlice := unsafe.Slice((*byte)(unsafe.Pointer(&val)), arrayLength)
			// Marshal the byte slice to JSON.
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, byteSlice)
		}
		if c.decimalType == decimal128Type {
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			b = (*types.Decimal128)(unsafe.Pointer(&val)).Append(c.getDecimalScale(), b)
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			return b
		}
		if c.decimalType == decimal256Type {
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			b = (*types.Decimal256)(unsafe.Pointer(&val)).Append(c.getDecimalScale(), b)
			if !ignoreDoubleQuotes {
				b = append(b, '"')
			}
			return b
		}

		// TODO: support remaining types
		panic("not support")
	}
}
