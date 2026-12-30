package column

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// Variant is a column of Variant(T1,T2,.....,Tn) ClickHouse data type
type Variant struct {
	column
	discriminators         *Base[uint8]
	discriminatorsIndexPos []int
	columns                []ColumnCore
	// names has the server's name of each column's type, nil where it gave
	// none; it is empty for columns made by hand.
	names               [][]byte
	totalNils           int
	discriminatorCounts [256]int
	// batchSubRow[i] is the row of parent row i inside its member column, during a batch delete.
	batchSubRow []int
	// membersErr is for members the server does not allow.
	membersErr error
	// notVariant is the error for a header of another type.
	notVariant error
	// refused has the columns that do not take their type in the header. A Native
	// writer goes on after it.
	refused []int
	// oneTime is reused for a value that is a time.Time.
	oneTime [1]time.Time
}

// NewVariant create a new Variant of Variant(T1,T2,.....,Tn) ClickHouse data type
//
// If there are no columns, the Variant keeps that error: AppendAny, AppendErr and
// ValidateInsert return it, and an insert or select fails with it before any data
// is sent or read.
func NewVariant(columns ...ColumnCore) *Variant {
	return newVariant(columns, nil)
}

func newVariant(columns []ColumnCore, names [][]byte) *Variant {
	v := &Variant{
		columns:        slices.Clone(columns), // reorderColumn must not change the caller's
		names:          names,
		discriminators: New[uint8](),
	}
	for _, col := range columns {
		markInVariant(col)
	}
	v.membersErr = variantMembersErr(columns)
	if len(columns) <= maxVariantMembers {
		v.reorderColumn()
	}

	return v
}

// memberName returns the name of a column's type: the server's, or else the
// one the column makes, which differs for some, such as Point.
func (c *Variant) memberName(i int) string {
	if i < len(c.names) && c.names[i] != nil {
		return string(c.names[i])
	}
	return string(helper.ServerType([]byte(c.columns[i].FullType())))
}

// reorderColumn puts the columns in the server's order: by name.
func (c *Variant) reorderColumn() {
	byName, order := make([]string, len(c.columns)), make([]int, len(c.columns))
	for i := range order {
		byName[i], order[i] = c.memberName(i), i
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(byName[a], byName[b]) })
	c.setOrder(order)
}

// setOrder puts the column order[i] at i.
func (c *Variant) setOrder(order []int) {
	columns, names, counts := slices.Clone(c.columns), slices.Clone(c.names), c.discriminatorCounts
	for i, from := range order {
		c.columns[i] = columns[from]
		if len(names) > 0 {
			c.names[i] = names[from]
		}
		c.discriminatorCounts[i] = counts[from]
		c.columns[i].setLocationInParent(i)
		c.columns[i].setVariantParent(c)
	}
}

// moveDiscriminators is for when the columns were oldColumns when the rows
// were added.
func (c *Variant) moveDiscriminators(oldColumns []ColumnCore) {
	for i, disc := range c.discriminators.values {
		if disc != 255 {
			c.discriminators.values[i] = oldColumns[disc].getLocationInParent()
		}
	}
}

// NumRow return number of row for this block
func (c *Variant) NumRow() int {
	return c.discriminators.NumRow()
}

// Array return a Array type for this column
func (c *Variant) Array() *Array[any] {
	return NewArray[any](c)
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *Variant) Reset() {
	c.appendErr = nil
	c.discriminators.Reset()
	c.discriminatorsIndexPos = c.discriminatorsIndexPos[:0]
	clear(c.discriminatorCounts[:])
	c.totalNils = 0
	for _, col := range c.columns {
		col.Reset()
	}
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *Variant) SetWriteBufferSize(row int) {
	c.discriminators.SetWriteBufferSize(row)
	for _, col := range c.columns {
		col.SetWriteBufferSize(row)
	}
}

// gather replaces the rows by the rows idx names, in order; -1 is NULL.
func (c *Variant) gather(idx []int) {
	nested := make([][]int, len(c.columns))
	d := c.discriminators
	out := helper.ResetSlice(d.gatherData, len(idx), false)
	for i, j := range idx {
		out[i] = 255
		if j >= 0 {
			out[i] = d.values[j]
		}
		if out[i] != 255 {
			nested[out[i]] = append(nested[out[i]], c.discriminatorsIndexPos[j])
		}
	}
	d.gatherData, d.values = d.values, out
	d.numRow = len(idx)
	for i, col := range c.columns {
		col.gather(nested[i])
	}
	c.rebuildPositions()
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *Variant) ReadRaw(num int) error {
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	err := c.discriminators.ReadRaw(num)
	if err != nil {
		return fmt.Errorf("Variant: read discriminators column: %w", err)
	}
	c.rebuildPositions()
	// Discriminator 255 is NULL; the others name a column.
	first := min(len(c.columns), 255)
	for d, n := range c.discriminatorCounts[first:255] {
		if n > 0 {
			return fmt.Errorf("Variant: discriminator %d names none of the %d columns: %w", first+d, len(c.columns), io.ErrUnexpectedEOF)
		}
	}
	for i, col := range c.columns {
		err := col.ReadRaw(c.discriminatorCounts[i])
		if err != nil {
			return fmt.Errorf("Variant: read column index %d: %w", i, err)
		}
		if n := col.NumRow(); n != c.discriminatorCounts[i] {
			return fmt.Errorf("Variant: column index %d has %d rows, want %d: %w", i, n, c.discriminatorCounts[i], io.ErrUnexpectedEOF)
		}
	}
	return nil
}

func (c *Variant) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	c.appendErr = nil
	err := c.column.ReadHeader(r, serverInfo)
	if err != nil {
		return err
	}
	c.discriminators.r = r

	// Discriminators serialization mode: 0 is basic (one byte per row), 1 is compact.
	mode, err := c.r.Uint64()
	if err != nil {
		return fmt.Errorf("Variant: read version: %w", err)
	}
	switch mode {
	case 0:
	case 1:
		//nolint:err113
		return fmt.Errorf("Variant: compact discriminators mode is not supported (servers send the basic mode in Native)")
	default:
		//nolint:err113
		return fmt.Errorf("Variant: unknown discriminators mode %d", mode)
	}

	for i, col := range c.columns {
		err := col.ReadHeader(r, serverInfo)
		if err != nil {
			return fmt.Errorf("Variant: read column header index %d: %w", i, err)
		}
	}

	return nil
}

// AppendDiscriminators append discriminators to the column
// you can get use column.LocationInParent to get the index of the column
func (c *Variant) AppendDiscriminators(discriminators uint8) {
	c.discriminatorsIndexPos = append(c.discriminatorsIndexPos, c.discriminatorCounts[discriminators])
	c.discriminatorCounts[discriminators]++
	if discriminators == 255 {
		c.totalNils++
	}
	c.discriminators.Append(discriminators)
}

// AppendDiscriminatorsMulti append multiple discriminators to the column
func (c *Variant) AppendDiscriminatorsMulti(discriminators ...uint8) {
	for _, discriminator := range discriminators {
		c.AppendDiscriminators(discriminator)
	}
}

// AppendNil append nil to the column
func (c *Variant) AppendNil() {
	c.AppendDiscriminators(255)
}

// Append append value to the column
func (c *Variant) Append(v any) {
	err := c.AppendAny(v)
	if err != nil {
		c.appendErr = err
	}
}

func (c *Variant) canRefuse() bool {
	return true
}

func (c *Variant) tryAppend(v any) error {
	return c.AppendAny(v)
}

// memberFor returns the first member that takes a value of this type, or nil.
func (c *Variant) memberFor(value any) ColumnCore {
	// A member of the value's own Go type comes first: Date and Decimal members
	// also accept an int64, which belongs in an Int64 member.
	if col := c.exactMember(value); col != nil {
		return col
	}
	for _, col := range c.columns {
		if col.canAppend(value) {
			return col
		}
	}
	return nil
}

func (c *Variant) canAppend(value any) bool {
	if value == nil {
		return true
	}
	for _, col := range c.columns {
		if col.canAppend(value) {
			return true
		}
	}
	return false
}

// memberForTimes returns the member that keeps the most of times, the times in
// value, or nil if none takes it: the server lists its members by name, a Date
// before a DateTime64.
func (c *Variant) memberForTimes(value any, times []time.Time) ColumnCore {
	for _, takes := range []func(ColumnCore, any) bool{ColumnCore.appendsExactly, ColumnCore.canAppend} {
		var best ColumnCore
		var bestScore timeScore
		for _, col := range c.columns {
			if !takes(col, value) {
				continue
			}
			if s := timeScoreOf(col, times); best == nil || s.better(bestScore) {
				best, bestScore = col, s
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

// timeScorer is a column of dates or times, or an array of them.
type timeScorer interface {
	timeScore(times []time.Time) timeScore
}

func timeScoreOf(col ColumnCore, times []time.Time) timeScore {
	if s, ok := col.(timeScorer); ok {
		return s.timeScore(times)
	}
	return timeScore{inRange: -1} // after every column of times
}

// timeScore is how much a column keeps of some times, the most important first.
type timeScore struct {
	inRange   int // how many are in the range of the column
	exact     int // how many it keeps as they are
	precision int // of the column
}

func (s timeScore) better(o timeScore) bool {
	return cmp.Or(
		cmp.Compare(s.inRange, o.inRange),
		cmp.Compare(s.exact, o.exact),
		cmp.Compare(s.precision, o.precision),
	) > 0
}

func (c *Variant) AppendAny(value any) error {
	if c.membersErr != nil {
		return c.membersErr
	}
	if value == nil {
		c.AppendNil()
		return nil
	}
	if isScalar(value) {
		// As memberFor, without what only lists and structs need.
		for _, col := range c.columns {
			if col.appendsExactly(value) {
				return c.appendTo(col, value)
			}
		}
		for _, col := range c.columns {
			if col.canAppend(value) {
				return c.appendTo(col, value)
			}
		}
	} else if col := c.memberForAny(value); col != nil {
		return c.appendTo(col, value)
	}

	if col, _ := c.fixedStringFor(value); col != nil {
		return c.appendTo(col, value)
	}
	if n, ok := stringLen(value); ok {
		return fmt.Errorf("cannot append a string of %d bytes to Variant column: it has no String, and no FixedString of that size", n)
	}

	return fmt.Errorf("cannot append value of type %T to Variant column. can't find a column that can accept this value", value)
}

// memberForAny returns the member for a value that is no scalar, or nil.
func (c *Variant) memberForAny(value any) ColumnCore {
	var times []time.Time
	switch v := value.(type) {
	case time.Time:
		c.oneTime[0] = v
		times = c.oneTime[:]
	case []time.Time:
		times = v
	default:
		var ok bool
		if times, ok = appendTimes(nil, value, 3); !ok {
			times, _ = appendTimes(nil, value, c.arrayLevels())
		}
	}
	if len(times) > 0 {
		if col := c.memberForTimes(value, times); col != nil {
			return col
		}
	}
	return c.memberFor(value)
}

// isScalar reports whether value is one string or number: it holds no times, and
// is not the own Go type of a column that holdsSizes.
func isScalar(value any) bool {
	switch value.(type) {
	case string, []byte, bool, float32, float64,
		int8, int16, int32, int64, uint8, uint16, uint32, uint64:
		return true
	}
	return false
}

// exactMember returns the member of the value's own Go type, or nil. Of tuples of
// the same struct it is the one with the shortest FixedStrings.
func (c *Variant) exactMember(value any) (best ColumnCore) {
	bestSize := 0
	for _, col := range c.columns {
		if !col.appendsExactly(value) {
			continue
		}
		size := 0
		if holdsSizes(col) {
			var ok bool
			if size, ok = fixedStringSize(col, value); !ok {
				continue
			}
		}
		if size == 0 {
			return col
		}
		if best == nil || size < bestSize {
			best, bestSize = col, size
		}
	}
	return best
}

// arrayLevels returns the levels of Array of the member that has most.
func (c *Variant) arrayLevels() int {
	levels := 0
	for _, col := range c.columns {
		t := col.FullType()
		t = t[max(strings.Index(t, "Array("), 0):] // a name can come first
		n := 0
		for ; strings.HasPrefix(t, "Array("); n++ {
			t = t[len("Array("):]
		}
		levels = max(levels, n)
	}
	return levels
}

// appendTimes appends the times in value: one, or a list of them of that many
// levels. A list below these, as in one that holds itself, ends the search with
// ok false.
func appendTimes(times []time.Time, value any, levels int) (_ []time.Time, ok bool) {
	switch v := value.(type) {
	case time.Time:
		return append(times, v), true
	case *time.Time:
		if v != nil {
			times = append(times, *v)
		}
		return times, true
	case []time.Time:
		return append(times, v...), true
	case []any:
		if levels == 0 {
			return times, false
		}
		for _, item := range v {
			if times, ok = appendTimes(times, item, levels-1); !ok {
				return times, false
			}
		}
		return times, true
	}
	t := reflect.TypeOf(value)
	if t == nil || t.Kind() != reflect.Slice || !holdsTimes(t) {
		return times, true
	}
	if levels == 0 {
		return times, false
	}
	v := reflect.ValueOf(value)
	for i := range v.Len() {
		if times, ok = appendTimes(times, v.Index(i).Interface(), levels-1); !ok {
			return times, false
		}
	}
	return times, true
}

// holdsTimes reports whether a list of type t can hold times or pointers to them.
// A type can be a list of itself.
func holdsTimes(t reflect.Type) bool {
	for range 32 {
		if t.Kind() == reflect.Slice || t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
	}
	return t == reflect.TypeFor[time.Time]() || t.Kind() == reflect.Interface
}

// appendTo appends the value to a member, and a row for it: a Tuple does not
// add its own.
func (c *Variant) appendTo(col ColumnCore, value any) error {
	rows := len(c.discriminators.values)
	if err := col.AppendAny(value); err != nil {
		return err
	}
	if len(c.discriminators.values) == rows {
		c.AppendDiscriminators(col.getLocationInParent())
	}
	return nil
}

// stringLen returns the length of a string that a FixedString can take.
func stringLen(value any) (n int, ok bool) {
	switch v := value.(type) {
	case string:
		return len(v), true
	case []byte:
		return len(v), true
	case *string:
		if v != nil {
			return len(*v), true
		}
	case *[]byte:
		if v != nil {
			return len(*v), true
		}
	}
	return 0, false
}

// rowSizer is a typed tuple, which has a FixedString size for its struct.
type rowSizer interface {
	Columns() []ColumnCore
	fixedStringSize(value any) (size int, ok, isRow bool)
}

// holdsSizes reports whether the column is a typed tuple or a Map, or an array of
// them. For their own Go types only fixedStringSize looks at the strings inside.
func holdsSizes(col ColumnCore) bool {
	for {
		switch c := unwrapTuple1(col).(type) {
		case rowSizer, interface {
			keyAndValue() (key, value ColumnCore)
		}:
			return true
		case interface{ Column() ColumnCore }: // an Array
			col = c.Column()
		default:
			return false
		}
	}
}

// fixedStringFor returns the member with the shortest FixedString that holds
// the strings of value, or nil: no member takes such a value by canAppend.
func (c *Variant) fixedStringFor(value any) (best ColumnCore, size int) {
	for _, col := range c.columns {
		if n, ok := fixedStringSize(col, value); ok && (best == nil || n < size) {
			best, size = col, n
		}
	}
	return best, size
}

// fixedStringSize says if the column can append value with its strings in
// FixedStrings, and returns the size of the longest of these.
func fixedStringSize(col ColumnCore, value any) (size int, ok bool) {
	col = unwrapTuple1(col)
	if size, ok, known := sizeInside(col, value); known {
		return size, ok
	}
	if col.canAppend(value) {
		return 0, true
	}
	switch c := col.(type) {
	case *Variant:
		best, size := c.fixedStringFor(value)
		return size, best != nil
	case *Dynamic:
		if c.withDynamicColumn {
			return 0, false
		}
		return fixedStringSize(c.variant, value)
	case interface{ fixedSize() int }:
		switch value.(type) {
		case *string, *[]byte:
			if isNilPointer(value) {
				return 0, col.canAppend(nil)
			}
		}
		n, ok := stringLen(value)
		return c.fixedSize(), ok && n <= c.fixedSize() && c.fixedSize() > 0
	case interface{ Column() ColumnCore }: // an Array
		return fixedStringSizes(value, -1, func(int) ColumnCore { return c.Column() })
	case *Tuple:
		return fixedStringSizes(value, len(c.columns), func(i int) ColumnCore { return c.columns[i] })
	case interface {
		rowSizer
		appendList(value any) error
	}: // a TupleOf
		columns := c.Columns()
		return fixedStringSizes(value, len(columns), func(i int) ColumnCore { return columns[i] })
	case interface{ Columns() []ColumnCore }: // Tuple1 to Tuple5
		columns := c.Columns()
		if len(columns) == 1 { // a Tuple1 takes the value of its column, not a list of one
			return fixedStringSize(columns[0], value)
		}
		if _, ok := value.([]any); ok {
			return fixedStringSizes(value, len(columns), func(i int) ColumnCore { return columns[i] })
		}
	}
	return 0, false
}

// sizeInside is fixedStringSize for what holdsSizes reports, where canAppend is not
// enough. known is false for another column, or a list for a typed tuple.
func sizeInside(col ColumnCore, value any) (size int, ok, known bool) {
	if !holdsSizes(col) {
		return 0, false, false
	}
	switch c := col.(type) {
	case rowSizer:
		return c.fixedStringSize(value)
	case interface {
		keyAndValue() (key, value ColumnCore)
	}:
		key, val := c.keyAndValue()
		size, ok = fixedStringMapSize(key, val, value)
	case interface{ Column() ColumnCore }: // an Array
		size, ok = fixedStringSizes(value, -1, func(int) ColumnCore { return c.Column() })
		if items := reflect.ValueOf(value); !ok && items.Kind() == reflect.Slice && items.Len() == 0 {
			ok = col.canAppend(value) // it has no struct that could be refused
		}
	}
	return size, ok, true
}

// fixedStringSizes is fixedStringSize of the items of a slice; it must have
// length items, unless that is -1.
func fixedStringSizes(value any, length int, column func(i int) ColumnCore) (size int, ok bool) {
	items := reflect.ValueOf(value)
	if items.Kind() != reflect.Slice || length >= 0 && items.Len() != length {
		return 0, false
	}
	if items.Len() == 0 {
		item := reflect.Zero(items.Type().Elem())
		if item.Kind() == reflect.Pointer {
			item = reflect.New(item.Type().Elem()).Convert(item.Type()) // a nil one is a NULL
		}
		return fixedStringSize(column(0), item.Interface())
	}
	for i := range items.Len() {
		n, ok := fixedStringSize(column(i), items.Index(i).Interface())
		if !ok {
			return 0, false
		}
		size = max(size, n)
	}
	return size, true
}

// fixedStringMapSize is fixedStringSize of the keys and values of a map.
func fixedStringMapSize(keys, values ColumnCore, value any) (size int, ok bool) {
	m := reflect.ValueOf(value)
	if m.Kind() != reflect.Map {
		return 0, false
	}
	if m.Len() == 0 {
		takes := func(c ColumnCore, t reflect.Type) bool {
			_, ok := fixedStringSize(c, reflect.Zero(t).Interface())
			return ok || canAppendZero(c, t)
		}
		return 0, (takes(keys, m.Type().Key()) || canAppendZeroKey(keys, m.Type().Key())) && takes(values, m.Type().Elem())
	}
	for k, v := range m.Seq2() {
		keySize, keyOk := fixedStringSize(keys, fromMapKey(k.Interface()))
		valueSize, valueOk := fixedStringSize(values, v.Interface())
		if !keyOk || !valueOk {
			return 0, false
		}
		size = max(size, keySize, valueSize)
	}
	return size, true
}

// AppendMulti append multiple value to the column
func (c *Variant) AppendMulti(v ...any) {
	for _, val := range v {
		c.Append(val)
	}
}

// Data get all the data in current block as a slice.
func (c *Variant) Data() []any {
	val := make([]any, c.NumRow())
	for i := 0; i < c.NumRow(); i++ {
		val[i] = c.Row(i)
	}
	return val
}

// Read reads all the data in current block and append to the input.
func (c *Variant) Read(value []any) []any {
	value = slices.Grow(value, c.NumRow())
	for i := 0; i < c.NumRow(); i++ {
		value = append(value, c.Row(i))
	}
	return value
}

// Row return the value of given row
func (c *Variant) Row(row int) any {
	return c.RowAny(row)
}

// RowAny return the value of given row as any.
func (c *Variant) RowAny(row int) any {
	index := c.discriminators.Row(row)
	if index == 255 {
		return nil
	}

	return c.columns[index].RowAny(c.discriminatorsIndexPos[row])
}

// RowIsNil returns true if the row is nil
func (c *Variant) RowIsNil(row int) bool {
	return c.discriminators.Row(row) == 255
}

// RowPos returns the column index and row index of the given row
func (c *Variant) RowPos(row int) (columnIndex uint8, columnRow int) {
	index := c.discriminators.Row(row)
	if index == 255 {
		return 0, -1
	}
	return index, c.discriminatorsIndexPos[row]
}

// Scan scan value from column to dest
func (c *Variant) Scan(row int, dest any) error {
	columnIndex, columnRow := c.RowPos(row)
	if columnRow == -1 {
		return scanNull(dest)
	}
	return c.columns[columnIndex].Scan(columnRow, dest)
}

// Column returns the all sub columns
func (c *Variant) Columns() []ColumnCore {
	return c.columns
}

func (c *Variant) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	c.notVariant, c.refused = nil, c.refused[:0]
	if len(c.columns) == 0 {
		return c.membersErr
	}
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if !helper.IsVariant(chType) {
		c.notVariant = &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
		return c.notVariant
	}
	columnsVariant, err := helper.TypesInParentheses(chType[helper.LenVariantStr : len(chType)-1])
	if err != nil {
		return fmt.Errorf("Variant invalid types %w", err)
	}
	if len(columnsVariant) != len(c.columns) {
		//nolint:err113
		return fmt.Errorf("columns number for %s (%s) is not equal to Variant columns number: %d != %d",
			string(c.columnHeader.Name),
			string(c.Type()),
			len(columnsVariant),
			len(c.columns),
		)
	}

	c.followHeader(columnsVariant)
	var otherType error // returned after all columns know their type
	for i, col := range c.columns {
		if err := col.SetColumnHeader(ColumnHeader{
			ChType: columnsVariant[i].ChType,
			Name:   columnsVariant[i].Name,
		}); err != nil {
			err = fmt.Errorf("Variant: set column header index %d: %w", i, err)
			if !isInvalidType(err) {
				return err
			}
			if otherType == nil || sameLayout(otherType) && !sameLayout(err) {
				otherType = err
			}
			c.refused = append(c.refused, i)
		}
	}
	if otherType != nil {
		return otherType
	}
	if len(c.names) == 0 { // made by hand
		return nil
	}
	for i, t := range columnsVariant {
		if name := memberType(t); !bytes.Equal(c.names[i], name) {
			c.names[i] = bytes.Clone(name) // the header's buffer is used again
		}
	}
	return nil
}

// memberType is the type of a member in a header, after its name if it has one.
func memberType(t helper.ColumnData) []byte {
	if len(t.Name) == 0 {
		return t.ChType
	}
	return []byte(helper.QuoteName(string(t.Name)) + " " + string(t.ChType))
}

// followHeader puts the columns in the order of the types of a header, when the
// one of the names they have is of another server version.
func (c *Variant) followHeader(header []helper.ColumnData) {
	if !slices.ContainsFunc(header, func(t helper.ColumnData) bool { return helper.TypeNames(t.ChType) != nil }) {
		return
	}
	oneName := func(chType []byte) string { // the same for all versions
		if names := helper.TypeNames(chType); names != nil {
			return string(names[0])
		}
		return string(helper.ServerType(chType))
	}
	byName := make(map[string][]int, len(c.columns))
	for i := range c.columns {
		name := oneName([]byte(c.memberName(i)))
		byName[name] = append(byName[name], i)
	}
	// What a column makes of its type can be another name: that of an Enum, or
	// none before it has a header. Those left go by name too, and SetColumnHeader
	// checks their types.
	order := make([]int, len(header))
	left := make([]int, len(header))
	names := make([]string, len(header))
	for i, t := range header {
		left[i], names[i] = i, oneName(memberType(t))
	}
	pair := func(i int) bool {
		at := byName[names[i]]
		if len(at) != 1 {
			return false
		}
		order[i] = at[0]
		delete(byName, names[i])
		return true
	}
	left = slices.DeleteFunc(left, pair)
	left = slices.DeleteFunc(left, func(i int) bool {
		if len(byName[names[i]]) == 0 { // the column has no name
			names[i] = oneName(header[i].ChType)
		}
		return pair(i)
	})
	slices.SortStableFunc(left, func(a, b int) int { return strings.Compare(names[a], names[b]) })
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		for _, from := range byName[name] {
			order[left[0]] = from
			left = left[1:]
		}
	}
	if !slices.IsSorted(order) {
		oldColumns := slices.Clone(c.columns)
		c.setOrder(order)
		c.moveDiscriminators(oldColumns)
	}
}

// Validate is validate the column  for insert and select.
// it uses internally
// AppendErr returns the error of members that a Variant cannot have, which Reset
// does not clear, or of a row that was refused.
func (c *Variant) AppendErr() error {
	return cmp.Or(c.appendErr, c.membersErr)
}

func (c *Variant) ValidateInsert() error {
	if err := c.AppendErr(); err != nil {
		return err
	}
	if c.notVariant != nil {
		return c.notVariant
	}
	if len(c.names) == 0 && len(c.columnHeader.ChType) > 0 { // made by hand
		if err := variantOrderErr(c.columns, c.refused); err != nil {
			return err
		}
	}
	var columnsRowNumber int
	for _, col := range c.columns {
		columnsRowNumber += col.NumRow()
	}
	expectedRows := c.NumRow() - c.totalNils

	if expectedRows != columnsRowNumber {
		return fmt.Errorf("Variant: The total number of rows (excluding nils) does not match the sum of rows across all columns."+
			" Expected %d rows (total rows: %d, nils: %d), but found %d rows in columns",
			expectedRows, c.NumRow(), c.totalNils, columnsRowNumber)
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

// maxVariantMembers is the server's limit: discriminator 255 is NULL.
const maxVariantMembers = 255

// variantMembersErr returns an error for members the server does not allow.
func variantMembersErr(columns []ColumnCore) error {
	if len(columns) == 0 {
		return errors.New("column.NewVariant: a Variant must have at least one column")
	}
	if len(columns) > maxVariantMembers {
		return fmt.Errorf("a Variant or Dynamic of %d types: at most %d are allowed", len(columns), maxVariantMembers)
	}
	hasShared := false
	for _, col := range columns {
		switch col.(type) {
		case *SharedVariant:
			if hasShared {
				return errors.New("a Dynamic has one SharedVariant")
			}
			hasShared = true
		case *Variant, *Dynamic:
			return fmt.Errorf("%s is not allowed in a Variant or Dynamic: add its types to it instead", col.chconnType())
		}
	}
	return nil
}

func (c *Variant) chconnType() string {
	var chConn strings.Builder
	chConn.WriteString("column.Variant(")
	for i, col := range c.columns {
		if i > 0 {
			chConn.WriteString(", ")
		}
		chConn.WriteString(col.chconnType())
	}
	chConn.WriteString(")")
	return chConn.String()
}

func (c *Variant) structType() string {
	var str strings.Builder
	str.WriteString(helper.VariantStr)
	for i, col := range c.columns {
		if i > 0 {
			str.WriteString(", ")
		}
		str.WriteString(col.structType())
	}
	str.WriteString(")")
	return str.String()
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *Variant) WriteTo(w io.Writer) (int64, error) {
	n, err := c.discriminators.WriteTo(w)
	if err != nil {
		return n, fmt.Errorf("Variant: write discriminators column: %w", err)
	}
	for i, col := range c.columns {
		nw, err := col.WriteTo(w)
		if err != nil {
			return n, fmt.Errorf("Variant: write column index %d: %w", i, err)
		}
		n += nw
	}
	return n, nil
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *Variant) HeaderWriter(w *readerwriter.Writer) {
	c.writeHeader(w, func(int) bool { return false })
}

func (c *Variant) writeHeader(w *readerwriter.Writer, skipped func(i int) bool) {
	w.Uint64(0)
	for i, col := range c.columns {
		if !skipped(i) {
			col.HeaderWriter(w)
		}
	}
}

func (c *Variant) Elem(arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArray(c.Array(), arrayLevel-1)
	}
	return c
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *Variant) Remove(n int) {
	if c.NumRow() == 0 || c.NumRow() <= n {
		return
	}
	var removes [255]int
	nDelete := 0
	for _, v := range c.discriminators.values[n:] {
		if v == 255 {
			c.totalNils--
			nDelete++
			continue
		}
		removes[v]++
	}
	dd := 0
	for i, col := range c.columns {
		if removes[i] == 0 {
			continue
		}
		col.Remove(col.NumRow() - removes[i])
		dd += removes[i]
	}
	c.discriminators.Remove(n)
	// Removing a suffix leaves the kept rows' positions unchanged.
	c.discriminatorsIndexPos = c.discriminatorsIndexPos[:min(n, len(c.discriminatorsIndexPos))]
	for i, count := range &removes {
		c.discriminatorCounts[i] -= count
	}
	c.discriminatorCounts[255] -= nDelete
}

func (c *Variant) Delete(start, end int) {
	if c.NumRow() == 0 || start >= c.NumRow() {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}
	if start >= end {
		return
	}

	c.deleteRows(func(row int) bool {
		return row >= start && row < end
	})
}

func (c *Variant) DeleteFunc(del func(row int) bool) {
	if c.NumRow() == 0 {
		return
	}
	c.deleteRows(del)
}

// deleteRows removes rows matching the del predicate from discriminators and sub-columns.
func (c *Variant) deleteRows(del func(row int) bool) {
	// Track which sub-column rows to delete
	var subDeletes [256][]bool
	for i := range c.columns {
		subDeletes[i] = make([]bool, c.columns[i].NumRow())
	}

	keepIndex := 0
	var subRowIndex [256]int
	for row := 0; row < c.NumRow(); row++ {
		disc := c.discriminators.values[row]
		if del(row) {
			if disc == 255 {
				c.totalNils--
			} else {
				subDeletes[disc][subRowIndex[disc]] = true
				subRowIndex[disc]++
			}
			continue
		}
		if disc != 255 {
			subRowIndex[disc]++
		}
		c.discriminators.values[keepIndex] = disc
		keepIndex++
	}

	// Trim discriminators
	clear(c.discriminators.values[keepIndex:])
	c.discriminators.values = c.discriminators.values[:keepIndex]
	c.discriminators.numRow = keepIndex

	// Delete rows from each sub-column
	for i, col := range c.columns {
		col.DeleteFunc(func(row int) bool {
			return subDeletes[i][row]
		})
	}

	c.rebuildPositions()
}

func (c *Variant) rebuildPositions() {
	c.discriminatorsIndexPos = slices.Grow(c.discriminatorsIndexPos[:0], c.NumRow())[:c.NumRow()]
	clear(c.discriminatorCounts[:])
	for i, disc := range c.discriminators.values {
		c.discriminatorsIndexPos[i] = c.discriminatorCounts[disc]
		c.discriminatorCounts[disc]++
	}
	c.totalNils = c.discriminatorCounts[255]
}

func (c *Variant) startBatchDelete() {
	c.batchSubRow = helper.ResetSlice(c.batchSubRow, c.discriminators.numRow, false)
	var next [255]int
	for i, d := range c.discriminators.values[:c.discriminators.numRow] {
		if d != 255 {
			c.batchSubRow[i] = next[d]
			next[d]++
		}
	}
	c.discriminators.startBatchDelete()
	for _, col := range c.columns {
		col.startBatchDelete()
	}
}

func (c *Variant) batchDeleteKeep(start, end int) {
	// Read the discriminators before compacting them: keeps only move rows down.
	for i := start; i < end; i++ {
		if d := c.discriminators.values[i]; d != 255 {
			c.columns[d].batchDeleteKeep(c.batchSubRow[i], c.batchSubRow[i]+1)
		}
	}
	c.discriminators.batchDeleteKeep(start, end)
}

func (c *Variant) endBatchDelete() {
	c.discriminators.endBatchDelete()

	c.rebuildPositions()

	for _, col := range c.columns {
		col.endBatchDelete()
	}
}

func (c *Variant) FullType() string {
	var chType string
	if len(c.columnHeader.Name) == 0 {
		chType = "Variant("
	} else {
		chType = string(c.columnHeader.Name) + " Variant("
	}
	for i := range c.columns {
		chType += c.memberName(i) + ", "
	}
	return chType[:len(chType)-2] + ")"
}

func (c *Variant) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	columnIndex, columnRow := c.RowPos(row)
	if columnRow == -1 {
		return append(b, "null"...)
	}
	return c.columns[columnIndex].ToJSON(columnRow, ignoreDoubleQuotes, b)
}

func (c *Variant) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexVariant))
	w.Uvarint(uint64(len(c.columns)))
	for _, col := range c.columns {
		col.writeBinaryDataTo(w)
	}
}
