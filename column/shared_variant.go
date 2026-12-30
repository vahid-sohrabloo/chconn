package column

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"sync"
	"time"

	"github.com/chconn-drivers/chconn/v4/internal/helper"
	"github.com/chconn-drivers/chconn/v4/internal/readerwriter"
	"github.com/chconn-drivers/chconn/v4/shared"
	"github.com/chconn-drivers/chconn/v4/types"
)

// SharedVariant is a column that is used for dynamic columns
type SharedVariant struct {
	StringBase[string]
	zone serverZone
}

// NewSharedVariant creates a new [SharedVariant] column for use inside [Dynamic] columns.
func NewSharedVariant() *SharedVariant {
	return &SharedVariant{}
}

// ReadHeader reads header data from reader
// it uses internally
func (c *SharedVariant) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	c.zone.set(timezoneOf(serverInfo))
	return c.StringBase.ReadHeader(r, serverInfo)
}

func (c *SharedVariant) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	// implement this
	return nil
}

func (c *SharedVariant) chconnType() string {
	return "column.SharedVariant"
}

func (c *SharedVariant) structType() string {
	return helper.SharedVariantStr
}

func (c *SharedVariant) Scan(row int, dest any) error {
	v, err := c.rowValue(row)
	if err != nil {
		return err
	}
	if v == nil {
		return scanNull(dest)
	}
	switch d := dest.(type) {
	case *any:
		*d = v
		return nil
	case sql.Scanner:
		if decimal, ok := v.(types.Decimal); ok {
			v = decimal.String() // as from a column of a Decimal
		}
		return d.Scan(v)
	}
	if rv := reflect.ValueOf(dest); rv.Kind() == reflect.Pointer && !rv.IsNil() {
		return scanShared(rv.Elem(), c.RowBytes(row), newJSONKeys(1), c.zone.loc)
	}

	return ErrScanType{
		destType:   reflect.TypeOf(dest).String(),
		columnType: fmt.Sprintf("%T", v),
	}
}

func (c *SharedVariant) ScanValue(row int, value reflect.Value) error {
	if value.Kind() != reflect.Pointer {
		return fmt.Errorf("scan dest should be a pointer")
	}

	val := value.Elem()
	rowData, err := c.rowValue(row)
	if err != nil {
		return err
	}
	if rowData == nil {
		val.SetZero()
		return nil
	}
	rowVal := reflect.ValueOf(rowData)
	if rowVal.Type().AssignableTo(val.Type()) {
		val.Set(rowVal)
		return nil
	}
	return fmt.Errorf("cannot scan text into %s", val.Type().String())
}

// Row returns the value of the given row, as RowAny.
func (c *SharedVariant) Row(row int) any {
	return c.RowAny(row)
}

// RowAny returns the value of the given row, or nil when it is NULL or cannot
// be decoded (an unsupported or malformed type). Use Scan to get the decode
// error.
func (c *SharedVariant) RowAny(row int) any {
	v, _ := c.rowValue(row)
	return v
}

func (c *SharedVariant) rowValue(row int) (any, error) {
	data := c.RowBytes(row)
	if len(data) == 0 {
		return nil, nil
	}
	return decodeSharedValue(data, c.zone.loc)
}

const (
	// sharedMaxDepth bounds how deep a shared value's type nests.
	sharedMaxDepth = 32
	// sharedMaxTypedPaths is the server's limit on the typed paths of a JSON.
	sharedMaxTypedPaths = 1000
	// sharedMaxEmptyElements is how many Array and Map elements a shared value
	// may hold beyond one per byte: elements of no bytes (Nothing) are not
	// bounded by its bytes.
	sharedMaxEmptyElements = 1 << 20
	// sharedJSONBytesPerValue bounds a value's JSON: at most this many bytes
	// for each value its budget allows. A number, date or escaped byte takes
	// far fewer; only repeated Enum and Tuple field names come near it.
	sharedJSONBytesPerValue = 64
)

// serverZone is the server's time zone, for the times whose type has none.
type serverZone struct {
	name string
	loc  *time.Location
}

// timezoneOf returns the time zone of the server, "" if it is not known.
func timezoneOf(info *shared.ServerInfo) string {
	if info == nil {
		return ""
	}
	return info.Timezone
}

func (z *serverZone) set(name string) {
	if z.loc != nil && z.name == name {
		return
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		loc = time.UTC
	}
	z.name, z.loc = name, loc
}

// sharedType is a data type in the server's binary type encoding.
type sharedType struct {
	idx helper.BinaryTypeIndex
	// elems is the element of an Array, the inner type of a Nullable or
	// LowCardinality, the key and value of a Map, and the members of a Tuple or Variant.
	elems []sharedType
	// names are the field names of a named Tuple.
	names []string
	// paths are the typed paths of a JSON, by name: an index in elems.
	paths map[string]int
	// empty is set when a value of the type takes no bytes: Nothing, or a
	// Tuple of such types.
	empty bool
	// size is the width of a FixedString.
	size int
	// precision of a DateTime64, Time64 or Decimal; scale of a Decimal.
	precision, scale uint8
	loc              *time.Location
	enums            map[int16]string
	// geo is the Go type of a geo type's values.
	geo reflect.Type
}

// sharedGeoTypes are the types the server sends by their name. They are
// made on first use, as each garbage collection has to go through them.
var sharedGeoTypes = sync.OnceValue(func() map[string]sharedType {
	float := sharedType{idx: helper.BinaryTypeIndexFloat64}
	point := sharedType{
		idx:   helper.BinaryTypeIndexUnnamedTuple,
		elems: []sharedType{float, float},
		geo:   reflect.TypeFor[types.Point](),
	}
	array := func(t sharedType) sharedType {
		return sharedType{idx: helper.BinaryTypeIndexArray, elems: []sharedType{t}, geo: reflect.SliceOf(t.geo)}
	}
	line := array(point)
	lines := array(line)
	return map[string]sharedType{
		"Point": point, "Ring": line, "LineString": line,
		"Polygon": lines, "MultiLineString": lines, "MultiPolygon": array(lines),
	}
})

// sharedReader reads one shared value: a binary-encoded type, then a value of
// that type in its binary (RowBinary) encoding.
type sharedReader struct {
	data []byte
	// size is the length of the whole value.
	size int
	// budget is the values left to decode for the whole value: every value,
	// including Array and Map elements, Tuple fields and NULLs, spends one.
	budget int
	// outMax is the most bytes JSON output may reach: Enum and Tuple field
	// names repeat for every element, so a small value could write a lot.
	outMax int
	// depth is how many Dynamic values the one being read is inside of.
	depth int
	// keys bounds the keys of the JSON objects of the row.
	keys *jsonKeys
	// limitErr is set when the value is past a limit of the reader.
	limitErr error
	// zone is of the times whose type has none, nil for UTC.
	zone *time.Location
	// ticks makes a DateTime64 a sharedDateTime64, and a Decimal a sharedDecimal,
	// for assignShared.
	ticks bool
}

// sharedDateTime64 is a DateTime64 with the ticks it was sent as.
type sharedDateTime64 struct {
	time  time.Time
	ticks types.DateTime64
}

// sharedDecimal is a Decimal of at most 18 digits, and its digits as a Decimal32 or Decimal64.
type sharedDecimal struct {
	types.Decimal
	plain any
}

// valueFor returns the value for a destination of type t.
func (d sharedDecimal) valueFor(t reflect.Type) any {
	switch {
	case t == scaledDecimalType, t.Kind() == reflect.Interface:
		return d.Decimal
	case t == reflect.TypeFor[float64]():
		return d.Value.Float64(d.Scale)
	}
	return d.plain
}

func sharedDecimalOf(v any, t *sharedType) (sharedDecimal, bool) {
	switch d := v.(type) {
	case types.Decimal32:
		return sharedDecimal{types.NewDecimal(types.Decimal64(d), int(t.scale)), v}, true
	case types.Decimal64:
		return sharedDecimal{types.NewDecimal(d, int(t.scale)), v}, true
	}
	return sharedDecimal{}, false
}

func newSharedReader(data []byte, keys *jsonKeys, zone *time.Location) sharedReader {
	if zone == nil {
		zone = time.UTC
	}
	return sharedReader{data: data, size: len(data), budget: sharedMaxEmptyElements + len(data), keys: keys, zone: zone}
}

var errSharedTruncated = fmt.Errorf("shared variant: truncated value: %w", io.ErrUnexpectedEOF)

func (r *sharedReader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.data) {
		return nil, errSharedTruncated
	}
	b := r.data[:n]
	r.data = r.data[n:]
	return b, nil
}

func (r *sharedReader) u8() (uint8, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *sharedReader) uvarint() (uint64, error) {
	v, n := binary.Uvarint(r.data)
	if n <= 0 {
		return 0, errSharedTruncated
	}
	r.data = r.data[n:]
	return v, nil
}

func (r *sharedReader) bytes() ([]byte, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.data)) {
		return nil, fmt.Errorf("shared variant: string of %d bytes, more than the %d bytes left: %w",
			n, len(r.data), io.ErrUnexpectedEOF)
	}
	return r.take(int(n))
}

// items reads a count of items that each take at least one byte.
func (r *sharedReader) items(what string) (int, error) {
	n, err := r.uvarint()
	if err != nil {
		return 0, err
	}
	if n > uint64(len(r.data)) {
		return 0, fmt.Errorf("shared variant: %d %s, more than the %d bytes left: %w", n, what, len(r.data), io.ErrUnexpectedEOF)
	}
	return int(n), nil
}

// count reads an Array or Map element count. Each element takes at least a
// byte unless none of elems takes any, and is at most the budget left: each
// element spends from it as it is read.
func (r *sharedReader) count(elems ...sharedType) (int, error) {
	n, err := r.uvarint()
	if err != nil {
		return 0, err
	}
	noBytes := true
	for i := range elems {
		noBytes = noBytes && elems[i].empty
	}
	if !noBytes && n > uint64(len(r.data)) {
		return 0, fmt.Errorf("shared variant: %d elements, more than the %d bytes left: %w", n, len(r.data), io.ErrUnexpectedEOF)
	}
	if n > uint64(r.budget) {
		return 0, r.errBudget()
	}
	return int(n), nil
}

// spend takes one value from the budget.
func (r *sharedReader) spend() error {
	if r.budget == 0 {
		return r.errBudget()
	}
	r.budget--
	return nil
}

func (r *sharedReader) errBudget() error {
	//nolint:err113
	r.limitErr = fmt.Errorf("shared variant: more values than the %d a value of %d bytes may hold",
		sharedMaxEmptyElements+r.size, r.size)
	return r.limitErr
}

// decodeSharedValue decodes one value of a Dynamic's shared variant.
func decodeSharedValue(data []byte, zone *time.Location) (any, error) {
	return decodeSharedKeys(data, newJSONKeys(1), zone)
}

func decodeSharedKeys(data []byte, keys *jsonKeys, zone *time.Location) (any, error) {
	r := newSharedReader(data, keys, zone)
	return r.decode()
}

func (r *sharedReader) decode() (any, error) {
	t, err := r.readType(1)
	if err != nil {
		return nil, err
	}
	v, err := r.readValue(&t)
	if err != nil {
		return nil, err
	}
	if len(r.data) != 0 {
		//nolint:err113
		return nil, fmt.Errorf("shared variant: %d bytes after the value", len(r.data))
	}
	return v, nil
}

func (r *sharedReader) location() (*time.Location, error) {
	name, err := r.bytes()
	if err != nil {
		return nil, err
	}
	loc, err := time.LoadLocation(string(name))
	if err != nil {
		return nil, fmt.Errorf("shared variant: time zone %q: %w", name, err)
	}
	return loc, nil
}

func (r *sharedReader) precision(maxPrecision uint8) (uint8, error) {
	p, err := r.u8()
	if err != nil {
		return 0, err
	}
	if p > maxPrecision {
		//nolint:err113
		return 0, fmt.Errorf("shared variant: precision %d is more than %d", p, maxPrecision)
	}
	return p, nil
}

// elems reads n types, and their names when named. The slices grow as types
// are read, so nested types that each declare more than they hold cost no
// more than the bytes they take.
func (r *sharedReader) elems(depth, n int, named bool) ([]sharedType, []string, error) {
	var elems []sharedType
	var names []string
	for range n {
		if named {
			name, err := r.bytes()
			if err != nil {
				return nil, nil, err
			}
			names = append(names, string(name))
		}
		e, err := r.readType(depth + 1)
		if err != nil {
			return nil, nil, err
		}
		elems = append(elems, e)
	}
	return elems, names, nil
}

// readType reads one binary-encoded data type.
//
//nolint:gocyclo,funlen
func (r *sharedReader) readType(depth int) (sharedType, error) {
	if depth > sharedMaxDepth {
		//nolint:err113
		r.limitErr = fmt.Errorf("shared variant: type nesting depth is more than %d", sharedMaxDepth)
		return sharedType{}, r.limitErr
	}
	tag, err := r.u8()
	if err != nil {
		return sharedType{}, err
	}
	t := sharedType{idx: helper.BinaryTypeIndex(tag)}
	switch t.idx {
	case helper.BinaryTypeIndexNothing:
		t.empty = true
	case helper.BinaryTypeIndexUInt8, helper.BinaryTypeIndexUInt16, helper.BinaryTypeIndexUInt32,
		helper.BinaryTypeIndexUInt64, helper.BinaryTypeIndexUInt128, helper.BinaryTypeIndexUInt256,
		helper.BinaryTypeIndexInt8, helper.BinaryTypeIndexInt16, helper.BinaryTypeIndexInt32,
		helper.BinaryTypeIndexInt64, helper.BinaryTypeIndexInt128, helper.BinaryTypeIndexInt256,
		helper.BinaryTypeIndexFloat32, helper.BinaryTypeIndexFloat64, helper.BinaryTypeIndexBFloat16,
		helper.BinaryTypeIndexDate, helper.BinaryTypeIndexDate32, helper.BinaryTypeIndexString,
		helper.BinaryTypeIndexUUID, helper.BinaryTypeIndexIPv4, helper.BinaryTypeIndexIPv6,
		helper.BinaryTypeIndexBool, helper.BinaryTypeIndexTime:
	case helper.BinaryTypeIndexDateTimeUTC:
		t.loc = r.zone
	case helper.BinaryTypeIndexDateTimeWithTimezone:
		t.loc, err = r.location()
	case helper.BinaryTypeIndexDateTime64UTC:
		t.loc = r.zone
		t.precision, err = r.precision(9)
	case helper.BinaryTypeIndexDateTime64WithTimezone:
		if t.precision, err = r.precision(9); err == nil {
			t.loc, err = r.location()
		}
	case helper.BinaryTypeIndexTime64:
		t.precision, err = r.precision(9)
	case helper.BinaryTypeIndexFixedString:
		var n uint64
		if n, err = r.uvarint(); err == nil {
			if n == 0 || n > math.MaxInt32 {
				//nolint:err113
				return t, fmt.Errorf("shared variant: FixedString(%d) is not a valid width", n)
			}
			t.size = int(n)
		}
	case helper.BinaryTypeIndexEnum8, helper.BinaryTypeIndexEnum16:
		err = r.readEnum(&t)
	case helper.BinaryTypeIndexDecimal32, helper.BinaryTypeIndexDecimal64,
		helper.BinaryTypeIndexDecimal128, helper.BinaryTypeIndexDecimal256:
		maxPrecision := [...]uint8{9, 18, 38, 76}[t.idx-helper.BinaryTypeIndexDecimal32]
		if t.precision, err = r.precision(maxPrecision); err == nil {
			if t.precision == 0 {
				//nolint:err113
				return t, fmt.Errorf("shared variant: Decimal precision 0")
			}
			if t.scale, err = r.u8(); err == nil && t.scale > t.precision {
				//nolint:err113
				return t, fmt.Errorf("shared variant: Decimal scale %d is more than its precision %d", t.scale, t.precision)
			}
		}
	case helper.BinaryTypeIndexArray, helper.BinaryTypeIndexNullable, helper.BinaryTypeIndexLowCardinality:
		t.elems, _, err = r.elems(depth, 1, false)
		if err == nil && t.idx == helper.BinaryTypeIndexArray && t.elems[0].geo != nil {
			t.geo = reflect.SliceOf(t.elems[0].geo)
		}
	case helper.BinaryTypeIndexMap:
		t.elems, _, err = r.elems(depth, 2, false)
	case helper.BinaryTypeIndexUnnamedTuple, helper.BinaryTypeIndexNamedTuple, helper.BinaryTypeIndexNested:
		err = r.readTuple(&t, depth)
	case helper.BinaryTypeIndexJSON:
		err = r.readJSONType(&t, depth)
	case helper.BinaryTypeIndexDynamic:
		_, err = r.u8() // max_types
	case helper.BinaryTypeIndexVariant:
		var n int
		if n, err = r.items("Variant members"); err == nil {
			if n > 255 {
				//nolint:err113
				return t, fmt.Errorf("shared variant: Variant of %d members, more than 255", n)
			}
			t.elems, _, err = r.elems(depth, n, false)
		}
	case helper.BinaryTypeIndexInterval:
		var kind uint8
		if kind, err = r.u8(); err == nil && kind > 10 {
			//nolint:err113
			return t, fmt.Errorf("shared variant: unknown Interval kind %d", kind)
		}
	case helper.BinaryTypeIndexCustom:
		return r.readGeoType()
	default:
		return t, errSharedType(t.idx)
	}
	return t, err
}

func errSharedType(idx helper.BinaryTypeIndex) error {
	//nolint:err113
	return fmt.Errorf("shared variant: unsupported binary type 0x%02x", uint8(idx))
}

// readGeoType reads the name of a custom type.
func (r *sharedReader) readGeoType() (sharedType, error) {
	name, err := r.bytes()
	if err != nil {
		return sharedType{}, err
	}
	t, ok := sharedGeoTypes()[string(name)]
	if !ok {
		return t, errSharedType(helper.BinaryTypeIndexCustom)
	}
	return t, nil
}

// readTuple reads the fields of a Tuple or Nested type.
func (r *sharedReader) readTuple(t *sharedType, depth int) error {
	n, err := r.items("Tuple elements")
	if err != nil {
		return err
	}
	if t.elems, t.names, err = r.elems(depth, n, t.idx != helper.BinaryTypeIndexUnnamedTuple); err != nil {
		return err
	}
	t.empty = true
	for i := range t.elems {
		t.empty = t.empty && t.elems[i].empty
	}
	if t.idx == helper.BinaryTypeIndexNested {
		// Nested(...) is Array(Tuple(...)).
		tuple := *t
		tuple.idx = helper.BinaryTypeIndexNamedTuple
		*t = sharedType{idx: helper.BinaryTypeIndexArray, elems: []sharedType{tuple}}
	}
	return nil
}

// readJSONType reads the parameters of a JSON type and keeps its typed paths.
func (r *sharedReader) readJSONType(t *sharedType, depth int) error {
	version, err := r.u8()
	if err != nil {
		return err
	}
	if version != 0 {
		//nolint:err113
		return fmt.Errorf("shared variant: unknown JSON type version %d", version)
	}
	if _, err := r.uvarint(); err != nil { // max_dynamic_paths
		return err
	}
	if _, err := r.u8(); err != nil { // max_dynamic_types
		return err
	}
	n, err := r.items("JSON typed paths")
	if err != nil {
		return err
	}
	if n > sharedMaxTypedPaths {
		//nolint:err113
		r.limitErr = fmt.Errorf("shared variant: JSON of %d typed paths, more than %d", n, sharedMaxTypedPaths)
		return r.limitErr
	}
	if t.elems, t.names, err = r.elems(depth, n, true); err != nil {
		return err
	}
	t.paths = make(map[string]int, n)
	for i, name := range t.names {
		t.paths[name] = i
	}
	// The paths to skip, then the regular expressions of paths to skip.
	for range 2 {
		n, err := r.items("JSON paths to skip")
		if err != nil {
			return err
		}
		for range n {
			if _, err := r.bytes(); err != nil {
				return err
			}
		}
	}
	return nil
}

// eachJSONPath reads a value of the JSON type t: a count of paths, then each
// path and its value, which read must consume.
func (r *sharedReader) eachJSONPath(t *sharedType, read func(path string, t *sharedType) error) error {
	n, err := r.items("JSON paths")
	if err != nil {
		return err
	}
	for range n {
		b, err := r.bytes()
		if err != nil {
			return err
		}
		path := string(b)
		if i, ok := t.paths[path]; ok {
			err = read(path, &t.elems[i])
		} else {
			err = read(path, &sharedType{idx: helper.BinaryTypeIndexDynamic})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// dynamicValue reads a Dynamic value: its type, then what read consumes.
func (r *sharedReader) dynamicValue(read func(t *sharedType) error) error {
	r.depth++
	defer func() { r.depth-- }()
	t, err := r.readType(r.depth + 1)
	if err != nil {
		return err
	}
	return read(&t)
}

func (r *sharedReader) readEnum(t *sharedType) error {
	n, err := r.items("Enum values")
	if err != nil {
		return err
	}
	t.enums = make(map[int16]string, n)
	for range n {
		name, err := r.bytes()
		if err != nil {
			return err
		}
		var v int16
		if t.idx == helper.BinaryTypeIndexEnum8 {
			b, err := r.take(1)
			if err != nil {
				return err
			}
			v = int16(int8(b[0]))
		} else {
			b, err := r.take(2)
			if err != nil {
				return err
			}
			v = int16(binary.LittleEndian.Uint16(b))
		}
		t.enums[v] = string(name)
	}
	return nil
}

func le128(b []byte) types.Uint128 {
	return types.Uint128{Lo: binary.LittleEndian.Uint64(b), Hi: binary.LittleEndian.Uint64(b[8:])}
}

func toTime(sec, nsec int64, loc *time.Location) time.Time {
	return time.Unix(sec, nsec).In(loc)
}

// fixedSize is the size of the binary value of a fixed-size type, or 0.
func (t *sharedType) fixedSize() int {
	switch t.idx {
	case helper.BinaryTypeIndexUInt8, helper.BinaryTypeIndexInt8, helper.BinaryTypeIndexBool, helper.BinaryTypeIndexEnum8:
		return 1
	case helper.BinaryTypeIndexUInt16, helper.BinaryTypeIndexInt16, helper.BinaryTypeIndexBFloat16,
		helper.BinaryTypeIndexDate, helper.BinaryTypeIndexEnum16:
		return 2
	case helper.BinaryTypeIndexUInt32, helper.BinaryTypeIndexInt32, helper.BinaryTypeIndexFloat32,
		helper.BinaryTypeIndexDate32, helper.BinaryTypeIndexDateTimeUTC, helper.BinaryTypeIndexDateTimeWithTimezone,
		helper.BinaryTypeIndexIPv4, helper.BinaryTypeIndexTime, helper.BinaryTypeIndexDecimal32:
		return 4
	case helper.BinaryTypeIndexUInt64, helper.BinaryTypeIndexInt64, helper.BinaryTypeIndexFloat64,
		helper.BinaryTypeIndexDateTime64UTC, helper.BinaryTypeIndexDateTime64WithTimezone,
		helper.BinaryTypeIndexTime64, helper.BinaryTypeIndexDecimal64, helper.BinaryTypeIndexInterval:
		return 8
	case helper.BinaryTypeIndexUInt128, helper.BinaryTypeIndexInt128, helper.BinaryTypeIndexDecimal128,
		helper.BinaryTypeIndexUUID, helper.BinaryTypeIndexIPv6:
		return 16
	case helper.BinaryTypeIndexUInt256, helper.BinaryTypeIndexInt256, helper.BinaryTypeIndexDecimal256:
		return 32
	case helper.BinaryTypeIndexFixedString:
		return t.size
	}
	return 0
}

// readValue reads one binary value of type t.
func (r *sharedReader) readValue(t *sharedType) (any, error) {
	if err := r.spend(); err != nil {
		return nil, err
	}
	return r.readUncharged(t)
}

// readUncharged is readValue without spending from the budget.
//
//nolint:gocyclo,funlen
func (r *sharedReader) readUncharged(t *sharedType) (any, error) {
	if n := t.fixedSize(); n > 0 || t.idx == helper.BinaryTypeIndexFixedString {
		d, err := r.take(n)
		if err != nil {
			return nil, err
		}
		v := fixedValue(t, d)
		if r.ticks && (t.idx == helper.BinaryTypeIndexDateTime64UTC || t.idx == helper.BinaryTypeIndexDateTime64WithTimezone) {
			return sharedDateTime64{time: v.(time.Time), ticks: types.DateTime64(binary.LittleEndian.Uint64(d))}, nil
		}
		if d, ok := sharedDecimalOf(v, t); ok {
			if r.ticks {
				return d, nil
			}
			return d.Decimal, nil
		}
		return v, nil
	}
	switch t.idx {
	case helper.BinaryTypeIndexNothing:
		return nil, nil
	case helper.BinaryTypeIndexString:
		b, err := r.bytes()
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case helper.BinaryTypeIndexArray:
		n, err := r.count(t.elems[0])
		if err != nil {
			return nil, err
		}
		if t.geo != nil {
			if n == 0 {
				return reflect.Zero(t.geo).Interface(), nil // as an Array column
			}
			ret := reflect.MakeSlice(t.geo, n, n)
			for i := range n {
				v, err := r.readValue(&t.elems[0])
				if err != nil {
					return nil, err
				}
				ret.Index(i).Set(reflect.ValueOf(v))
			}
			return ret.Interface(), nil
		}
		ret := make([]any, n)
		for i := range ret {
			if ret[i], err = r.readValue(&t.elems[0]); err != nil {
				return nil, err
			}
		}
		return ret, nil
	case helper.BinaryTypeIndexUnnamedTuple, helper.BinaryTypeIndexNamedTuple:
		ret := make([]any, len(t.elems))
		for i := range ret {
			var err error
			if ret[i], err = r.readValue(&t.elems[i]); err != nil {
				return nil, err
			}
		}
		if t.geo != nil {
			return types.Point{Col1: ret[0].(float64), Col2: ret[1].(float64)}, nil
		}
		return ret, nil
	case helper.BinaryTypeIndexMap:
		n, err := r.count(t.elems...)
		if err != nil {
			return nil, err
		}
		ret := make(map[any]any, n)
		for range n {
			k, err := r.readValue(&t.elems[0])
			if err != nil {
				return nil, err
			}
			if k != nil && !reflect.TypeOf(k).Comparable() {
				//nolint:err113
				return nil, fmt.Errorf("shared variant: Map key of type %T is not supported", k)
			}
			v, err := r.readValue(&t.elems[1])
			if err != nil {
				return nil, err
			}
			ret[k] = v
		}
		return ret, nil
	case helper.BinaryTypeIndexNullable:
		isNull, err := r.u8()
		if err != nil {
			return nil, err
		}
		switch isNull {
		case 0:
			return r.readValue(&t.elems[0])
		case 1:
			return nil, nil
		}
		//nolint:err113
		return nil, fmt.Errorf("shared variant: invalid null flag %d", isNull)
	case helper.BinaryTypeIndexLowCardinality:
		return r.readValue(&t.elems[0])
	case helper.BinaryTypeIndexVariant:
		d, err := r.u8()
		if err != nil {
			return nil, err
		}
		if d == 255 {
			return nil, nil
		}
		if int(d) >= len(t.elems) {
			//nolint:err113
			return nil, fmt.Errorf("shared variant: discriminator %d names none of the %d Variant members", d, len(t.elems))
		}
		return r.readValue(&t.elems[d])
	case helper.BinaryTypeIndexJSON:
		var leaves []jsonLeaf
		err := r.eachJSONPath(t, func(path string, t *sharedType) error {
			v, err := r.readValue(t)
			leaves = append(leaves, jsonLeaf{path, r.keys.isOneKey(path), v})
			return err
		})
		return jsonRow(leaves), err
	case helper.BinaryTypeIndexDynamic:
		var ret any
		err := r.dynamicValue(func(t *sharedType) (err error) {
			ret, err = r.readValue(t)
			return err
		})
		return ret, err
	}
	//nolint:err113
	return nil, fmt.Errorf("shared variant: unsupported binary type 0x%02x", uint8(t.idx))
}

// fixedValue decodes d, the binary value of the fixed-size type t.
//
//nolint:gocyclo
func fixedValue(t *sharedType, d []byte) any {
	switch t.idx {
	case helper.BinaryTypeIndexUInt8:
		return d[0]
	case helper.BinaryTypeIndexInt8, helper.BinaryTypeIndexEnum8:
		return int8(d[0])
	case helper.BinaryTypeIndexBool:
		return d[0] != 0
	case helper.BinaryTypeIndexUInt16:
		return binary.LittleEndian.Uint16(d)
	case helper.BinaryTypeIndexInt16, helper.BinaryTypeIndexEnum16:
		return int16(binary.LittleEndian.Uint16(d))
	case helper.BinaryTypeIndexBFloat16:
		return math.Float32frombits(uint32(binary.LittleEndian.Uint16(d)) << 16)
	case helper.BinaryTypeIndexDate:
		return toTime(int64(binary.LittleEndian.Uint16(d))*86400, 0, time.UTC)
	case helper.BinaryTypeIndexUInt32:
		return binary.LittleEndian.Uint32(d)
	case helper.BinaryTypeIndexInt32, helper.BinaryTypeIndexTime:
		return int32(binary.LittleEndian.Uint32(d))
	case helper.BinaryTypeIndexFloat32:
		return math.Float32frombits(binary.LittleEndian.Uint32(d))
	case helper.BinaryTypeIndexDate32:
		return toTime(int64(int32(binary.LittleEndian.Uint32(d)))*86400, 0, time.UTC)
	case helper.BinaryTypeIndexDateTimeUTC, helper.BinaryTypeIndexDateTimeWithTimezone:
		return toTime(int64(binary.LittleEndian.Uint32(d)), 0, t.loc)
	case helper.BinaryTypeIndexIPv4:
		return types.IPv4(d)
	case helper.BinaryTypeIndexDecimal32:
		return types.Decimal32(binary.LittleEndian.Uint32(d))
	case helper.BinaryTypeIndexUInt64:
		return binary.LittleEndian.Uint64(d)
	case helper.BinaryTypeIndexInt64, helper.BinaryTypeIndexTime64, helper.BinaryTypeIndexInterval:
		return int64(binary.LittleEndian.Uint64(d))
	case helper.BinaryTypeIndexFloat64:
		return math.Float64frombits(binary.LittleEndian.Uint64(d))
	case helper.BinaryTypeIndexDateTime64UTC, helper.BinaryTypeIndexDateTime64WithTimezone:
		ticks := int64(binary.LittleEndian.Uint64(d))
		scale := int64(math.Pow10(int(t.precision)))
		return toTime(ticks/scale, ticks%scale*int64(math.Pow10(9-int(t.precision))), t.loc)
	case helper.BinaryTypeIndexDecimal64:
		return types.Decimal64(binary.LittleEndian.Uint64(d))
	case helper.BinaryTypeIndexUInt128:
		return le128(d)
	case helper.BinaryTypeIndexInt128:
		return le128(d).Int128()
	case helper.BinaryTypeIndexDecimal128:
		return types.Decimal128(le128(d).Int128())
	case helper.BinaryTypeIndexUUID:
		return types.UUID(d)
	case helper.BinaryTypeIndexIPv6:
		return types.IPv6(d)
	case helper.BinaryTypeIndexUInt256:
		return types.Uint256{Lo: le128(d), Hi: le128(d[16:])}
	case helper.BinaryTypeIndexInt256:
		return types.Int256{Lo: le128(d), Hi: le128(d[16:]).Int128()}
	case helper.BinaryTypeIndexDecimal256:
		return types.Decimal256(types.Int256{Lo: le128(d), Hi: le128(d[16:]).Int128()})
	case helper.BinaryTypeIndexFixedString:
		return string(d)
	}
	return nil
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *SharedVariant) WriteTo(w io.Writer) (int64, error) {
	// make sure string is working for this type
	return c.StringBase.WriteTo(w)
}

// canAppend is false: the rows are encoded values, not the strings that a
// Dynamic is given.
func (c *SharedVariant) canAppend(value any) bool {
	return false
}

func (c *SharedVariant) appendsExactly(value any) bool {
	return false
}

func (c *SharedVariant) FullType() string {
	if len(c.columnHeader.Name) == 0 {
		return "SharedVariant"
	}
	return string(c.columnHeader.Name) + " SharedVariant"
}

// sharedJSONCap is the most bytes JSON output may reach for a value of size
// bytes written after prefix bytes. It saturates instead of wrapping.
func sharedJSONCap(prefix, size int) int {
	values := sharedMaxEmptyElements + size
	if values < size || values > (math.MaxInt-prefix)/sharedJSONBytesPerValue {
		return math.MaxInt
	}
	return prefix + sharedJSONBytesPerValue*values
}

func (c *SharedVariant) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	return appendSharedJSON(c.RowBytes(row), c.zone.loc, ignoreDoubleQuotes, b)
}

// appendSharedJSON appends a shared value as JSON: null when it cannot be decoded.
func appendSharedJSON(data []byte, zone *time.Location, ignoreDoubleQuotes bool, b []byte) []byte {
	b, _ = appendSharedKeys(data, newJSONKeys(1), zone, ignoreDoubleQuotes, b)
	return b
}

func appendSharedKeys(data []byte, keys *jsonKeys, zone *time.Location, ignoreDoubleQuotes bool, b []byte) ([]byte, error) {
	if len(data) == 0 {
		return append(b, "null"...), nil
	}
	r := newSharedReader(data, keys, zone)
	outMax := sharedJSONCap(len(b), len(data))
	r.outMax = outMax
	t, err := r.readType(1)
	if err != nil {
		return append(b, "null"...), err
	}
	out, err := r.appendJSON(&t, ignoreDoubleQuotes, b)
	switch {
	case err != nil:
	case len(r.data) != 0:
		//nolint:err113
		err = fmt.Errorf("shared variant: %d bytes after the value", len(r.data))
	case len(out) > outMax:
		//nolint:err113
		err = fmt.Errorf("shared variant: JSON of more than %d bytes", outMax)
	default:
		return out, nil
	}
	return append(b, "null"...), err
}

func appendQuoted(b []byte, ignoreDoubleQuotes bool, appendValue func([]byte) []byte) []byte {
	if !ignoreDoubleQuotes {
		b = append(b, '"')
	}
	b = appendValue(b)
	if !ignoreDoubleQuotes {
		b = append(b, '"')
	}
	return b
}

// appendJSON reads one binary value of type t and appends it as JSON, as a
// column of type t writes it.
//
//nolint:gocyclo,funlen
func (r *sharedReader) appendJSON(t *sharedType, ignoreDoubleQuotes bool, b []byte) ([]byte, error) {
	if err := r.spend(); err != nil {
		return b, err
	}
	if len(b) > r.outMax {
		//nolint:err113
		return b, fmt.Errorf("shared variant: JSON of more than %d bytes", r.outMax)
	}
	switch t.idx {
	case helper.BinaryTypeIndexArray:
		n, err := r.count(t.elems[0])
		if err != nil {
			return b, err
		}
		b = append(b, '[')
		for i := range n {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = r.appendJSON(&t.elems[0], ignoreDoubleQuotes, b); err != nil {
				return b, err
			}
		}
		return append(b, ']'), nil
	case helper.BinaryTypeIndexUnnamedTuple, helper.BinaryTypeIndexNamedTuple:
		// As a typed Tuple column writes it: an object when named.
		named := t.idx == helper.BinaryTypeIndexNamedTuple
		if named {
			b = append(b, '{')
		} else {
			b = append(b, '[')
		}
		for i := range t.elems {
			if i > 0 {
				b = append(b, ',')
			}
			if named {
				b = helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(t.names[i]))
				b = append(b, ':')
			}
			var err error
			if b, err = r.appendJSON(&t.elems[i], ignoreDoubleQuotes, b); err != nil {
				return b, err
			}
		}
		if named {
			return append(b, '}'), nil
		}
		return append(b, ']'), nil
	case helper.BinaryTypeIndexMap:
		n, err := r.count(t.elems...)
		if err != nil {
			return b, err
		}
		b = append(b, '{')
		for i := range n {
			if i > 0 {
				b = append(b, ',')
			}
			// JSON object keys are strings.
			b = append(b, '"')
			if b, err = r.appendJSON(&t.elems[0], true, b); err != nil {
				return b, err
			}
			b = append(b, '"', ':')
			if b, err = r.appendJSON(&t.elems[1], ignoreDoubleQuotes, b); err != nil {
				return b, err
			}
		}
		return append(b, '}'), nil
	case helper.BinaryTypeIndexNullable, helper.BinaryTypeIndexVariant:
		// A null flag or a discriminator: NULL is written as null, anything
		// else as the value of its type.
		sel, err := r.u8()
		if err != nil {
			return b, err
		}
		inner := 0
		switch {
		case t.idx == helper.BinaryTypeIndexNullable && sel == 1, t.idx == helper.BinaryTypeIndexVariant && sel == 255:
			return append(b, "null"...), nil
		case t.idx == helper.BinaryTypeIndexNullable && sel == 0:
		case t.idx == helper.BinaryTypeIndexVariant && int(sel) < len(t.elems):
			inner = int(sel)
		default:
			//nolint:err113
			return b, fmt.Errorf("shared variant: invalid null flag or discriminator %d", sel)
		}
		return r.appendJSON(&t.elems[inner], ignoreDoubleQuotes, b)
	case helper.BinaryTypeIndexLowCardinality:
		return r.appendJSON(&t.elems[0], ignoreDoubleQuotes, b)
	case helper.BinaryTypeIndexJSON:
		var root jsonNode
		held := 0
		err := r.eachJSONPath(t, func(path string, t *sharedType) error {
			start := *r
			v, err := r.appendJSON(t, ignoreDoubleQuotes, nil)
			// Held until the whole object is read, so it counts now.
			r.outMax -= len(v)
			held += len(v)
			root.add(r.keys.split(path), func(b []byte, onlyNull bool) ([]byte, bool) {
				if !onlyNull {
					return append(b, v...), false
				}
				if string(v) != "null" {
					return b, false
				}
				val, err := start.readValue(t) // a NaN is null in JSON too
				return b, val == nil || err != nil
			})
			return err
		})
		if err != nil {
			return b, err
		}
		r.outMax += held
		return root.append(ignoreDoubleQuotes, b), nil
	case helper.BinaryTypeIndexDynamic:
		err := r.dynamicValue(func(t *sharedType) (err error) {
			b, err = r.appendJSON(t, ignoreDoubleQuotes, b)
			return err
		})
		return b, err
	}

	v, err := r.readUncharged(t)
	if err != nil {
		return b, err
	}
	switch v := v.(type) {
	case nil:
		return append(b, "null"...), nil
	case bool:
		if v {
			return append(b, "true"...), nil
		}
		return append(b, "false"...), nil
	case string:
		return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(v)), nil
	case uint8:
		return strconv.AppendUint(b, uint64(v), 10), nil
	case uint16:
		return strconv.AppendUint(b, uint64(v), 10), nil
	case uint32:
		return strconv.AppendUint(b, uint64(v), 10), nil
	case int8:
		if t.enums != nil {
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(t.enums[int16(v)])), nil
		}
		return strconv.AppendInt(b, int64(v), 10), nil
	case int16:
		if t.enums != nil {
			return helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(t.enums[v])), nil
		}
		return strconv.AppendInt(b, int64(v), 10), nil
	case int32:
		return strconv.AppendInt(b, int64(v), 10), nil
	case int64:
		// As a typed Int64 column writes it, for Time64 and Interval too.
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return strconv.AppendInt(b, v, 10) }), nil
	case uint64:
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return strconv.AppendUint(b, v, 10) }), nil
	case float32:
		if math.IsInf(float64(v), 0) || math.IsNaN(float64(v)) {
			return append(b, "null"...), nil
		}
		return strconv.AppendFloat(b, float64(v), 'f', -1, 32), nil
	case float64:
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return append(b, "null"...), nil
		}
		return strconv.AppendFloat(b, v, 'f', -1, 64), nil
	case types.Decimal:
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return v.Value.Append(v.Scale, b) }), nil
	case types.Decimal128:
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return v.Append(int(t.scale), b) }), nil
	case types.Decimal256:
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return v.Append(int(t.scale), b) }), nil
	case appender:
		return appendQuoted(b, ignoreDoubleQuotes, v.Append), nil
	case time.Time:
		layout := time.DateTime
		switch t.idx {
		case helper.BinaryTypeIndexDate, helper.BinaryTypeIndexDate32:
			layout = time.DateOnly
		case helper.BinaryTypeIndexDateTime64UTC, helper.BinaryTypeIndexDateTime64WithTimezone:
			layout = "2006-01-02 15:04:05.000000000"
		}
		return appendQuoted(b, ignoreDoubleQuotes, func(b []byte) []byte { return v.AppendFormat(b, layout) }), nil
	}
	return append(b, "null"...), nil
}
