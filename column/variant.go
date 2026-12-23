package column

import (
	"cmp"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
	"unsafe"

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
	totalNils              int
	discriminatorCounts    [256]int
	// batchSubRow[i] is the row of parent row i inside its member column, during a batch delete.
	batchSubRow []int
	// times is reused for a value that is a time.Time or a slice of them.
	times valueTimes
	// timeSides are the sides of the columns, when there were timeSidesOf.
	timeSides   map[string]bool
	timeSidesOf []ColumnCore
	oneTime     [1]time.Time
}

// NewVariant create a new Variant of Variant(T1,T2,.....,Tn) ClickHouse data type
func NewVariant(columns ...ColumnCore) *Variant {
	if len(columns) < 1 {
		panic("Variant must have at least one column")
	}
	v := &Variant{
		columns:        columns,
		discriminators: New[uint8](),
	}
	v.reorderColumn()

	return v
}

func (c *Variant) reorderColumn() {
	oldColumns := slices.Clone(c.columns)
	oldCounts := c.discriminatorCounts
	sort.Slice(c.columns, func(i, j int) bool { return c.columns[i].FullType() < c.columns[j].FullType() })
	for i, col := range c.columns {
		c.discriminatorCounts[i] = oldCounts[slices.Index(oldColumns, col)]
		col.setLocationInParent(i)
		col.setVariantParent(c)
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

// exactAppender is a column that can tell a value of its own Go type from one
// it only converts.
type exactAppender interface {
	appendsExactly(value any) bool
}

func takesExactly(col ColumnCore, value any) bool {
	e, ok := col.(exactAppender)
	return ok && e.appendsExactly(value)
}

// memberFor returns the first member that takes value, or nil. When value holds
// times, it is the member that keeps the most of them: the server lists its
// members by name, a Date before a DateTime64.
func (c *Variant) memberFor(value any, takes func(col ColumnCore, value any) bool) ColumnCore {
	first := 0
	for ; first < len(c.columns); first++ {
		if takes(c.columns[first], value) {
			break
		}
	}
	if first == len(c.columns) {
		return nil
	}
	best := c.columns[first]
	if first == len(c.columns)-1 || timeRankOf(best, nil, "") == (timeScore{}) {
		return best // no choice, or no column of times: the times in value do not matter
	}
	var times valueTimes
	switch v := value.(type) {
	case time.Time:
		c.oneTime[0] = v
		times = c.timesOf(c.oneTime[:])
	case []time.Time:
		if len(v) == 0 {
			return best
		}
		times = c.timesOf(v)
		defer c.timesOf(nil) // v is the caller's
	default:
		walk := timeWalk{times: make(valueTimes), sides: c.sidesOfTimes(), seen: make(map[timesAt]bool)}
		if !walk.add("", reflect.ValueOf(value)) || walk.endless {
			return best
		}
		times = walk.times
	}
	bestRank := timeRankOf(best, times, "")
	for _, col := range c.columns[first+1:] {
		if r := timeRankOf(col, times, ""); r.better(bestRank) && takes(col, value) {
			best, bestRank = col, r
		}
	}
	return best
}

func (c *Variant) sidesOfTimes() map[string]bool {
	if c.timeSides == nil || !slices.Equal(c.timeSidesOf, c.columns) {
		c.timeSides, c.timeSidesOf = map[string]bool{"": true}, slices.Clone(c.columns)
		for _, col := range c.columns {
			addTimeSides(col, "", c.timeSides)
		}
	}
	return c.timeSides
}

func (c *Variant) timesOf(v []time.Time) valueTimes {
	if c.times == nil {
		c.times = make(valueTimes, 1)
	}
	c.times[""] = v
	return c.times
}

// timeRanker is a column of dates or times, or one that holds such columns.
type timeRanker interface {
	// timeRank tells how much the column keeps of the times at side of a value;
	// zero is no time column. For nil times it only tells whether there is one.
	timeRank(times valueTimes, side string) timeScore
	// timeSides adds the sides that the column has times at, and those on the
	// way to them.
	timeSides(side string, sides map[string]bool)
}

func addTimeSides(col ColumnCore, side string, sides map[string]bool) {
	if r, ok := col.(timeRanker); ok {
		r.timeSides(side, sides)
	}
}

// timeScore is how much a column keeps of some times, the most important first.
type timeScore struct {
	inRange   int // how many are in the range of the column
	misplaced int // columns of times where the value has none: an int64 is no date
	exact     int // how many it keeps as they are
	precision int // of the column
}

func (s timeScore) plus(o timeScore) timeScore {
	return timeScore{s.inRange + o.inRange, s.misplaced + o.misplaced, s.exact + o.exact, s.precision + o.precision}
}

func (s timeScore) better(o timeScore) bool {
	return cmp.Or(
		cmp.Compare(s.inRange, o.inRange),
		cmp.Compare(o.misplaced, s.misplaced),
		cmp.Compare(s.exact, o.exact),
		cmp.Compare(s.precision, o.precision),
	) > 0
}

func timeRankOf(col ColumnCore, times valueTimes, side string) timeScore {
	if r, ok := col.(timeRanker); ok {
		return r.timeRank(times, side)
	}
	return timeScore{}
}

// valueTimes are the times in a value, by the side of the maps they are on: "k"
// for the keys of a map, "vk" for the keys of a map that is a value of a map.
type valueTimes map[string][]time.Time

// timesAt is a pointer, a map or a slice in a value.
type timesAt struct {
	side string // sides differ in whether they are searched
	t    reflect.Type
	p    unsafe.Pointer
	n    int
}

// timeWalk collects the times in a value: a time.Time, or slices, arrays, maps
// and pointers of them.
type timeWalk struct {
	times valueTimes
	// sides are those where a column can take times: others are not walked.
	sides map[string]bool
	// seen is true for what the walk is inside of, and false for a part without
	// times, which is walked only once unless it is small.
	seen map[timesAt]bool
	// parts counts the parts come across.
	parts int
	// endless is set for a slice that contains itself, which no column can hold;
	// with a map on the way, the sides end the walk.
	endless bool
}

// add adds the times in v and reports whether there are any.
func (w *timeWalk) add(side string, v reflect.Value) (found bool) {
	if w.endless || !w.sides[side] {
		return false
	}
	switch v.Kind() {
	case reflect.Struct:
		tm, ok := reflect.TypeAssert[time.Time](v)
		if ok {
			w.times[side] = append(w.times[side], tm)
		}
		return ok
	case reflect.Interface:
		return w.add(side, v.Elem())
	case reflect.Array:
		for i := range v.Len() {
			found = w.add(side, v.Index(i)) || found
		}
		return found
	case reflect.Pointer, reflect.Map, reflect.Slice:
		return !v.IsNil() && w.addShared(side, v)
	default:
		return false
	}
}

// addShared is add for a pointer, a map or a slice, which can come up again.
func (w *timeWalk) addShared(side string, v reflect.Value) (found bool) {
	if v.Kind() == reflect.Slice && !mayHoldTimes(v.Type().Elem()) {
		return false
	}
	at := timesAt{side, v.Type(), v.UnsafePointer(), 0}
	if v.Kind() == reflect.Slice {
		at.n = v.Len()
	}
	w.parts++
	if inside, ok := w.seen[at]; ok {
		w.endless = inside
		return false
	}
	w.seen[at] = true
	parts := w.parts
	switch v.Kind() {
	case reflect.Pointer:
		found = w.add(side, v.Elem())
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			found = w.add(side+"k", it.Key()) || found
			found = w.add(side+"v", it.Value()) || found
		}
	case reflect.Slice:
		for i := range v.Len() {
			found = w.add(side, v.Index(i)) || found
		}
	}
	const small = 8
	if found || w.parts == parts && (v.Kind() == reflect.Pointer || v.Len() <= small) {
		delete(w.seen, at)
	} else {
		w.seen[at] = false
	}
	return found
}

// mayHoldTimes is false for the types of plain values, so that a long slice of
// them is not walked.
func mayHoldTimes(t reflect.Type) bool {
	return t.Kind() > reflect.Complex128 && t.Kind() != reflect.String
}

func (c *Variant) AppendAny(value any) error {
	if value == nil {
		c.AppendNil()
		return nil
	}
	// A member of the value's own Go type comes first: Date and Decimal members
	// also accept an int64, which belongs in an Int64 member.
	col := c.memberFor(value, takesExactly)
	if col == nil {
		col = c.memberFor(value, ColumnCore.canAppend)
	}
	if col != nil {
		return col.AppendAny(value)
	}

	return fmt.Errorf("cannot append value of type %T to Variant column. can't find a column that can accept this value", value)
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
		return nil
	}
	return c.columns[columnIndex].Scan(columnRow, dest)
}

// Column returns the all sub columns
func (c *Variant) Columns() []ColumnCore {
	return c.columns
}

func (c *Variant) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if !helper.IsVariant(chType) {
		return &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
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

	for i, col := range c.columns {
		if err := col.SetColumnHeader(ColumnHeader{
			ChType: columnsVariant[i].ChType,
			Name:   columnsVariant[i].Name,
		}); err != nil {
			return fmt.Errorf("Variant: set column header index %d: %w", i, err)
		}
	}
	return nil
}

// Validate is validate the column  for insert and select.
// it uses internally
func (c *Variant) ValidateInsert() error {
	if c.appendErr != nil {
		return c.appendErr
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
	w.Uint64(0)
	for _, col := range c.columns {
		col.HeaderWriter(w)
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
	for _, col := range c.columns {
		chType += col.FullType() + ", "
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
