package column

import (
	"bytes"
	"cmp"
	"database/sql"
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"strconv"
	"time"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// DateType is an interface to handle convert between time.Time and T.

type DateType[T types.Date | types.Date32 | types.DateTime | types.DateTime64] interface {
	types.Date | types.Date32 | types.DateTime | types.DateTime64
	ToTime(val *time.Location, precision int) time.Time
	Append(b []byte, val *time.Location, precision int) []byte
	FromTime(val time.Time, precision int) T
}

// Date is a date column of ClickHouse date type (Date, Date32, DateTime, DateTime64).
// it is a wrapper of time.Time. but if you want to work with the raw data like unix timestamp
// you can directly use `Column` (`New[T]()`)
//
// `types.Date` data types For `Date`.
//
// `types.Date32` data types For `Date32`
//
// `types.DateTime` data types For `DateTime`
//
// `types.DateTime64` data types For `DateTime64`
type Date[T DateType[T]] struct {
	Base[T]
	loc *time.Location
	// ownLoc says that loc is of SetLocation, not of the type.
	ownLoc bool
	// typeZone is the time zone in the type, and serverLoc the one of the server.
	typeZone  string
	serverLoc *time.Location
	precision int
	// ownPrecision is of SetPrecision, if hasOwnPrecision.
	ownPrecision    int
	hasOwnPrecision bool
	// made has a bit for each precision the times of the rows were cut to.
	made uint16
	// precisionBit is the bit of precision in made.
	precisionBit uint16
}

// NewDate create a new date column of ClickHouse date type (Date, Date32, DateTime, DateTime64).
// it is a wrapper of time.Time. but if you want to work with the raw data like unix timestamp
// you can directly use `Column` (`New[T]()``)
//
// `uint16` or `types.Date` or any 16 bits data types For `Date`.
//
// `uint32` or `types.Date32` or any 32 bits data types For `Date32`
//
// `uint32` or `types.DateTime` or any 32 bits data types For `DateTime`
//
// `uint64` or `types.DateTime64` or any 64 bits data types For `DateTime64`
//
// ONLY ON SELECT: timezone set automatically for `DateTime` and `DateTime64` if not set and present in clickhouse datatype)

func NewDate[T DateType[T]]() *Date[T] {
	var tmpValue T
	size := int(unsafe.Sizeof(tmpValue))
	return &Date[T]{
		Base: Base[T]{
			size:   size,
			strict: true,
			kind:   reflect.TypeOf(tmpValue).Kind(),
			rtype:  reflect.TypeOf(tmpValue),
		},
		precisionBit: 1,
	}
}

// SetLocation set the location of the time.Time. Only use for `DateTime` and `DateTime64`
func (c *Date[T]) SetLocation(loc *time.Location) *Date[T] {
	c.loc, c.ownLoc = loc, loc != nil
	if !c.ownLoc {
		c.setTypeZone()
	}
	return c
}

// setTypeZone sets the location of typeZone, or for a type without one that of
// the server.
func (c *Date[T]) setTypeZone() {
	c.loc = c.serverLoc
	if c.typeZone == "" {
		return
	}
	if loc, err := time.LoadLocation(c.typeZone); err == nil {
		c.loc = loc
	}
}

// Location get location
//
// ONLY ON SELECT: set automatically for `DateTime` and `DateTime64` if not set and present in clickhouse datatype)
func (c *Date[T]) Location() *time.Location {
	if c.loc == nil {
		return time.Local
	}
	return c.loc
}

// SetColumnHeader sets the precision of the type too, and its location unless
// there is one.
func (c *Date[T]) SetColumnHeader(ch ColumnHeader) error {
	if err := c.Base.SetColumnHeader(ch); err != nil {
		return err
	}
	if err := c.followPrecision(); err != nil {
		return err
	}
	var zone []byte
	if len(c.params) >= 2 {
		zone, _ = c.params[1].([]byte) // a Decimal has a number there
	}
	if zone = bytes.Trim(zone, "'"); c.typeZone != string(zone) {
		c.typeZone = string(zone)
		if !c.ownLoc {
			c.setTypeZone()
		}
	}
	return nil
}

// typePrecision is the precision of the type, or for one that has none that of
// SetPrecision.
func (c *Date[T]) typePrecision() (int, error) {
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if !helper.IsDateTime64(chType) {
		return c.precision, nil
	}
	digits, _ := typeParams(chType, helper.DateTime64StrLen)
	precision, err := strconv.Atoi(string(digits))
	if err != nil {
		return 0, fmt.Errorf("DateTime64 invalid precision (%s): %w", chType, err)
	}
	if precision < 0 || precision > 9 {
		return 0, fmt.Errorf("DateTime64 invalid precision (%s): it should be between 0 and 9", chType)
	}
	return precision, nil
}

// followPrecision sets the precision to that of the type.
func (c *Date[T]) followPrecision() error {
	precision, err := c.typePrecision()
	if err == nil {
		c.setPrecision(precision)
	}
	return err
}

func (c *Date[T]) setPrecision(precision int) {
	c.precision, c.precisionBit = precision, 1<<uint(precision)
}

// SetPrecision set the precision of the time.Time. Only use for `DateTime64`
//
// Set it before the first Append of an insert. A read, and what is appended to a
// column after a block, use the precision of the ClickHouse type. After Reset it
// is the one set here again.
func (c *Date[T]) SetPrecision(precision int) *Date[T] {
	c.setPrecision(precision)
	c.ownPrecision, c.hasOwnPrecision = precision, true
	return c
}

// ValidateInsert refuses times that were cut to a precision the type does not have.
func (c *Date[T]) ValidateInsert() error {
	return c.validate(nil)
}

// validate is ValidateInsert for the rows that are not NULL: nulls has 1 for one that is.
func (c *Date[T]) validate(nulls []uint8) error {
	if err := c.checkEnum(nulls); err != nil { // of a column that is not strict
		return err
	}
	var zero T
	if _, ok := any(zero).(types.DateTime64); !ok || c.numRow == 0 {
		return nil
	}
	precision, err := c.typePrecision()
	if err != nil {
		return err
	}
	other := c.made &^ (1 << precision)
	if other == 0 {
		return nil
	}
	c.setPrecision(bits.TrailingZeros16(other)) // the rows are still read as they were made
	//nolint:err113
	return fmt.Errorf("the column has times of precision %d, but the type is %s: call SetPrecision(%d) before Append",
		c.precision, cmp.Or(string(c.columnHeader.ChType), fmt.Sprintf("DateTime64(%d)", precision)), precision)
}

// Reset all statuses and buffered data
func (c *Date[T]) Reset() {
	c.Base.Reset()
	c.made = 0
	if c.hasOwnPrecision {
		c.setPrecision(c.ownPrecision)
		return
	}
	_ = c.followPrecision() // SetColumnHeader has returned the error
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *Date[T]) ReadRaw(num int) error {
	if err := c.followPrecision(); err != nil { // a Reset can be after the header
		return err
	}
	if err := c.Base.ReadRaw(num); err != nil {
		c.made |= c.precisionBit // it may have some of the rows
		return err
	}
	c.setMadeOfRead()
	return nil
}

// ReadFromBytes implements ZeroCopyColumn.
func (c *Date[T]) ReadFromBytes(num int, data []byte) (int, error) {
	if err := c.followPrecision(); err != nil {
		return 0, err
	}
	n, err := c.Base.ReadFromBytes(num, data)
	if err != nil {
		return 0, err
	}
	c.setMadeOfRead()
	return n, nil
}

func (c *Date[T]) setMadeOfRead() {
	c.made = 0
	if c.numRow > 0 {
		c.made = c.precisionBit
	}
}

func (c *Date[T]) Scan(row int, dest any) error {
	switch dest := dest.(type) {
	case *T:
		*dest = c.Base.Row(row)
		return nil
	case **T:
		*dest = new(T)
		**dest = c.Base.Row(row)
		return nil
	case *time.Time:
		*dest = c.Row(row)
		return nil
	case **time.Time:
		*dest = new(time.Time)
		**dest = c.Row(row)
		return nil
	case *any:
		*dest = c.Row(row)
		return nil
	case sql.Scanner:
		return dest.Scan(c.Row(row))
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: "*" + c.rtype.String() + " or *time.Time",
	}
}

// Data get all the data in current block as a slice.
func (c *Date[T]) Data() []time.Time {
	values := make([]time.Time, c.numRow)
	for i := 0; i < c.numRow; i++ {
		values[i] = c.Row(i)
	}
	return values
}

// Read reads all the data in current block and append to the input.
func (c *Date[T]) Read(value []time.Time) []time.Time {
	if cap(value)-len(value) >= c.NumRow() {
		value = (value)[:len(value)+c.NumRow()]
	} else {
		value = append(value, make([]time.Time, c.NumRow())...)
	}
	val := (value)[len(value)-c.NumRow():]
	for i := 0; i < c.NumRow(); i++ {
		val[i] = c.Row(i)
	}
	return value
}

// Row return the value of given row
// NOTE: Row number start from zero
func (c *Date[T]) Row(row int) time.Time {
	return c.values[row].ToTime(c.Location(), c.precision)
}

// addMade is for times about to be added. The first of a column starts anew: the
// rows before it were removed.
func (c *Date[T]) addMade() {
	if c.made == c.precisionBit { // the usual case, for the first times too
		return
	}
	if c.numRow == 0 {
		c.made = 0
	}
	c.made |= c.precisionBit
}

// Append value for insert
func (c *Date[T]) Append(v time.Time) {
	c.preHookAppend()
	var val T
	c.values = append(c.values, val.FromTime(v, c.precision))
	c.addMade()
	c.numRow++
}

func (c *Date[T]) canAppend(value any) bool {
	switch value.(type) {
	case T:
		return true
	case time.Time:
		return true
	case int64:
		return true
	}
	return false
}

func (c *Date[T]) timeScore(times []time.Time) timeScore {
	var zero T
	score, cut := timeScore{precision: 1}, time.Duration(0) // a date, compared as one
	switch any(zero).(type) {
	case types.DateTime64:
		// Exactly the digits past the precision.
		score.precision, cut = 4+c.precision, time.Second/time.Duration(math.Pow10(c.precision))
	case types.DateTime:
		score.precision, cut = 3, time.Second
	case types.Date32:
		score.precision = 2
	}
	for _, t := range times {
		// Out of range, a value is the nearest one the type has.
		held := zero.FromTime(t, c.precision).ToTime(time.UTC, c.precision)
		lost := held.Sub(t).Abs()
		clamped := score.precision == 3 && held.After(t) // to 1970, by less than a second
		if lost < cut && !clamped || cut == 0 && sameDate(held, t) {
			score.inRange++
		}
		if lost == 0 {
			score.exact++
		}
	}
	return score
}

func sameDate(a, b time.Time) bool {
	ay, am, ad := a.Date()
	by, bm, bd := b.Date()
	return ay == by && am == bm && ad == bd
}

func (c *Date[T]) appendsExactly(value any) bool {
	_, ok := value.(T)
	return ok
}

func (c *Date[T]) AppendAny(value any) error {
	switch v := value.(type) {
	case T:
		c.Base.Append(v)

		return nil
	case time.Time:
		c.Append(v)

		return nil
	case int64:
		c.Append(time.Unix(v, 0))

		return nil
	default:
		return fmt.Errorf("invalid type %T", value)
	}
}

// AppendMulti value for insert
func (c *Date[T]) AppendMulti(v ...time.Time) {
	if len(v) == 0 {
		return
	}
	c.preHookAppendMulti(len(v))
	var val T
	for _, v := range v {
		c.values = append(c.values, val.FromTime(v, c.precision))
	}
	c.addMade()
	c.numRow += len(v)
}

// Array return a Array type for this column
func (c *Date[T]) Array[R interface{ *Array[time.Time] }]() R {
	return R(NewArray[time.Time](c))
}

// Nullable return a nullable type for this column
func (c *Date[T]) Nullable[R interface{ *DateNullable[T] }]() R {
	return R(NewDateNullable(c))
}

// LC return a low cardinality type for this column
func (c *Date[T]) LC[R interface{ *LowCardinality[time.Time] }]() R {
	return R(NewLC[time.Time](c))
}

// LowCardinality return a low cardinality type for this column
func (c *Date[T]) LowCardinality[R interface{ *LowCardinality[time.Time] }]() R {
	return R(NewLC[time.Time](c))
}

func elemOfDate[T DateType[T]](c *Date[T], arrayLevel int, nullable, lc bool) ColumnCore {
	if lc {
		return elemOfLowCardinality(c.LowCardinality(), arrayLevel, nullable)
	}
	if nullable {
		return elemOfDateNullable(c.Nullable(), arrayLevel)
	}
	if arrayLevel > 0 {
		return elemOfArray(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *Date[T]) FullType() string {
	chType := string(c.columnHeader.ChType)
	if len(c.columnHeader.Name) == 0 {
		return chType
	}
	return string(c.columnHeader.Name) + " " + chType
}

func (c Date[T]) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if !ignoreDoubleQuotes {
		b = append(b, '"')
	}
	b = c.values[row].Append(b, c.Location(), c.precision)
	if !ignoreDoubleQuotes {
		b = append(b, '"')
	}
	return b
}

func (c *Date[T]) writeBinaryDataTo(w *readerwriter.Writer) {
	var t T
	switch any(t).(type) {
	case types.Date:
		w.Uint8(uint8(helper.BinaryTypeIndexDate))
	case types.Date32:
		w.Uint8(uint8(helper.BinaryTypeIndexDate32))
	case types.DateTime:
		w.Uint8(uint8(helper.BinaryTypeIndexDateTimeUTC))
	case types.DateTime64:
		w.Uint8(uint8(helper.BinaryTypeIndexDateTime64UTC))
		w.Uint8(uint8(c.precision))
	default:
		panic(fmt.Sprintf("invalid type %s", c.rtype))
	}
}
