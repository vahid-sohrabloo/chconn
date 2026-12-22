package types

import (
	"math"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// Date represents a ClickHouse Date value as the number of days since 1970-01-01 (unsigned).
// It is stored as two bytes (uint16).
type Date uint16

func (d Date) GetCHType() string {
	return "Date"
}

func (d Date) WriteBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexDate))
}

const (
	minDate32 = int32(-25567) // 1900-01-01 00:00:00 +0000 UTC
	maxDate32 = 120529        // 2299-12-31
)

// Date32 represents a ClickHouse Date32 value as the number of days since 1970-01-01 (signed).
// It supports a wider range than [Date], from 1900-01-01 to 2299-12-31.
type Date32 int32

func (d Date32) GetCHType() string {
	return "Date32"
}

func (d Date32) WriteBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexDate32))
}

// DateTime represents a ClickHouse DateTime value as Unix epoch seconds (uint32).
type DateTime uint32

func (d DateTime) GetCHType() string {
	return "DateTime"
}

func (d DateTime) WriteBinaryDataTo(w *readerwriter.Writer) {
	// TODO: need precision
	w.Uint8(uint8(helper.BinaryTypeIndexDateTimeUTC))
}

const minDateTime64 = int64(-2208988800) // 1900-01-01 00:00:00 +0000 UTC

// DateTime64 represents a ClickHouse DateTime64 value with sub-second precision.
// The value is stored as int64 ticks, where the tick resolution depends on precision (0–9).
type DateTime64 int64

func (d DateTime64) GetCHType() string {
	return "DateTime64"
}

func (d DateTime64) WriteBinaryDataTo(w *readerwriter.Writer) {
	// TODO: need precision
	w.Uint8(uint8(helper.BinaryTypeIndexDateTime64UTC))
}

const daySeconds = 24 * 60 * 60

// TimeToDate converts a [time.Time] to a ClickHouse [Date] value.
// Returns 0 for times before the Unix epoch, and 2149-06-06, the maximum, for later ones.
func TimeToDate(t time.Time) Date {
	if t.Unix() <= 0 {
		return 0
	}
	_, offset := t.Zone()
	return Date(min((t.Unix()+int64(offset))/daySeconds, math.MaxUint16))
}

func (d Date) FromTime(v time.Time, precision int) Date {
	return TimeToDate(v)
}

func (d Date) ToTime(loc *time.Location, precision int) time.Time {
	return time.Unix(d.Unix(), 0).UTC()
}

func (d Date) Append(b []byte, loc *time.Location, precision int) []byte {
	year, month, day := d.ToTime(loc, precision).Date()
	initialSize := len(b)
	b = growSlice(b, len(b)+10)
	dateByte := b[initialSize:]
	_ = dateByte[9]

	dateByte[0] = '0' + byte(year/1000%10)
	dateByte[1] = '0' + byte(year/100%10)
	dateByte[2] = '0' + byte(year/10%10)
	dateByte[3] = '0' + byte(year%10)
	dateByte[4] = '-'
	dateByte[5] = '0' + byte(month/10)
	dateByte[6] = '0' + byte(month%10)
	dateByte[7] = '-'
	dateByte[8] = '0' + byte(day/10)
	dateByte[9] = '0' + byte(day%10)

	return b
}

func (d Date) Unix() int64 {
	return daySeconds * int64(d)
}

func (d Date32) Unix() int64 {
	return daySeconds * int64(d)
}

func (d Date32) FromTime(v time.Time, precision int) Date32 {
	return TimeToDate32(v)
}

func (d Date32) ToTime(loc *time.Location, precision int) time.Time {
	return time.Unix(d.Unix(), 0).UTC()
}

func (d Date32) Append(b []byte, loc *time.Location, precision int) []byte {
	year, month, day := d.ToTime(loc, precision).Date()
	initialSize := len(b)
	b = growSlice(b, len(b)+10)
	dateByte := b[initialSize:]
	_ = dateByte[9]

	dateByte[0] = '0' + byte(year/1000%10)
	dateByte[1] = '0' + byte(year/100%10)
	dateByte[2] = '0' + byte(year/10%10)
	dateByte[3] = '0' + byte(year%10)
	dateByte[4] = '-'
	dateByte[5] = '0' + byte(month/10)
	dateByte[6] = '0' + byte(month%10)
	dateByte[7] = '-'
	dateByte[8] = '0' + byte(day/10)
	dateByte[9] = '0' + byte(day%10)

	return b
}

// TimeToDate32 converts a [time.Time] to a ClickHouse [Date32] value.
// Values before 1900-01-01 are clamped to the minimum Date32, and values after
// 2299-12-31 to the maximum.
func TimeToDate32(t time.Time) Date32 {
	_, offset := t.Zone()
	sec := t.Unix() + int64(offset)
	d := sec / daySeconds
	if sec%daySeconds < 0 {
		d-- // a time of day before 1970 is still in its own day
	}
	return Date32(max(int64(minDate32), min(d, maxDate32)))
}

// TimeToDateTime converts a [time.Time] to a ClickHouse [DateTime] value.
// Returns 0 for times before the Unix epoch, and 2106-02-07 06:28:15 UTC, the maximum,
// for later ones.
func TimeToDateTime(t time.Time) DateTime {
	if t.Unix() <= 0 {
		return 0
	}
	return DateTime(min(t.Unix(), math.MaxUint32))
}

func (d DateTime) FromTime(v time.Time, precision int) DateTime {
	return TimeToDateTime(v)
}

func (d DateTime) ToTime(loc *time.Location, precision int) time.Time {
	return time.Unix(int64(d), 0).In(loc)
}

func (d DateTime) Append(b []byte, loc *time.Location, precision int) []byte {
	// TODO: find optimized way like golang RFC3339
	return d.ToTime(loc, precision).AppendFormat(b, "2006-01-02 15:04:05")
}

var precisionFactor = [...]int64{
	1000000000,
	100000000,
	10000000,
	1000000,
	100000,
	10000,
	1000,
	100,
	10,
	1,
}

// TimeToDateTime64 converts a [time.Time] to a ClickHouse [DateTime64] value with the given precision.
// Values before 1900-01-01 are clamped to the minimum DateTime64, and values past what
// the precision can hold (2262-04-11 for nanoseconds) to the maximum.
func TimeToDateTime64(t time.Time, precision int) DateTime64 {
	// Not by UnixNano, which only holds the years 1678 to 2262.
	perSecond := 1e9 / precisionFactor[precision]
	sec, nsec := t.Unix(), int64(t.Nanosecond())
	if sec < minDateTime64 {
		return DateTime64(minDateTime64 * perSecond)
	}
	digits := nsec / precisionFactor[precision]
	if sec > math.MaxInt64/perSecond || sec == math.MaxInt64/perSecond && digits > math.MaxInt64%perSecond {
		return DateTime64(math.MaxInt64)
	}
	ticks := sec*perSecond + digits
	if ticks < 0 && nsec%precisionFactor[precision] != 0 {
		ticks++ // digits past the precision are cut towards 1970
	}
	return DateTime64(ticks)
}

func (d DateTime64) FromTime(v time.Time, precision int) DateTime64 {
	return TimeToDateTime64(v, precision)
}

func (d DateTime64) ToTime(loc *time.Location, precision int) time.Time {
	if d == 0 {
		return time.Time{}
	}
	perSecond := 1e9 / precisionFactor[precision]
	return time.Unix(int64(d)/perSecond, int64(d)%perSecond*precisionFactor[precision]).In(loc)
}

func (d DateTime64) Append(b []byte, loc *time.Location, precision int) []byte {
	// TODO: find optimized way like golang RFC3339
	return d.ToTime(loc, precision).AppendFormat(b, "2006-01-02 15:04:05.000000000")
}
