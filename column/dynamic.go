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
	"sync"

	"github.com/kelindar/bitmap"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

const (
	// maxDynamicTypeNameLen bounds the length of a type name in a Dynamic header.
	maxDynamicTypeNameLen = 1 << 20
	// maxDynamicTypes is the most types a Dynamic header can name: discriminator
	// 255 is NULL and the shared variant takes one more.
	maxDynamicTypes = 254
)

// Dynamic represents a ClickHouse Dynamic column type that can hold values of different types at runtime.
type Dynamic struct {
	column
	variant           *Variant
	withDynamicColumn bool
	readMode          bool
	columnsAppend     map[reflect.Type]ColumnCore
	// firstAppend has the first types looked up in columnsAppend, at most
	// maxFirstAppend: for these few a search is quicker than the map.
	firstAppend          []typeColumn
	discriminatorsAppend []ColumnCore
	// appendRows is the row in its own column of each row in discriminatorsAppend.
	appendRows  []int
	columnsType [][]byte
	// columnsRead          map[string]ColumnCore
	sharedVariant *SharedVariant
	zone          string // of the server the header was read from
	// headerSet says that HeaderWriter made variant of the appended rows, and that
	// none of these rows were removed since.
	headerSet  bool
	headerRows int // the rows of that variant
	// asShared has the members whose values WriteTo sends as shared ones; it is
	// empty when there are none.
	asShared         []bool
	writeErr         error // found by HeaderWriter
	bitmapDeleteKeep bitmap.Bitmap
	// sent are the members of the last header written for the block read.
	sent []ColumnCore

	// pathRow is, for a path of a JSON column that an appended row added, the
	// number of that row, from 1. It is 0 for another, or when rows moved.
	pathRow int
	// object is, for a path of a JSON column that is appended to, that column.
	object *JSON

	// sameType is the error of a Dynamic made with two columns of one type.
	sameType error
}

const maxFirstAppend = 4

// typeColumn is an entry of Dynamic.columnsAppend.
type typeColumn struct {
	rtype reflect.Type
	col   ColumnCore
}

// NewDynamic creates a new Dynamic column that can hold values of different types at runtime.
//
// If two of the columns have the same type, the Dynamic keeps that error: AppendAny,
// AppendErr and ValidateInsert return it, and an insert or select fails with it before
// any data is sent or read.
func NewDynamic(columns ...ColumnCore) *Dynamic {
	if len(columns) > 0 {
		// Check for duplicate column types
		var sameType error
		seen := make(map[string]struct{}, len(columns))
		for _, col := range columns {
			if _, ok := col.(*SharedVariant); ok {
				continue
			}
			ft := string(helper.ServerType([]byte(col.FullType())))
			if _, exists := seen[ft]; exists && sameType == nil {
				sameType = fmt.Errorf("column.NewDynamic: two columns have the type %s", ft)
			}
			seen[ft] = struct{}{}
		}

		sharedIndex := slices.IndexFunc(columns, func(c ColumnCore) bool {
			_, ok := c.(*SharedVariant)
			return ok
		})
		var sharedVariant *SharedVariant

		if sharedIndex == -1 {
			sharedVariant = NewSharedVariant()
			columns = append(columns, NewSharedVariant())
		} else {
			sharedVariant = columns[sharedIndex].(*SharedVariant)
		}
		variant := NewVariant(columns...)
		variant.membersErr = cmp.Or(sameType, variant.membersErr)
		return &Dynamic{
			variant:       variant,
			sharedVariant: sharedVariant,
			sameType:      sameType,
		}
	}
	sharedVariant := NewSharedVariant()

	return &Dynamic{
		withDynamicColumn: true,
		sharedVariant:     sharedVariant,
		columnsAppend:     make(map[reflect.Type]ColumnCore),
		// columnsRead:       make(map[string]ColumnCore),
	}
}

// NumRow return number of row for this block
func (c *Dynamic) NumRow() int {
	if c.withDynamicColumn && !c.readMode {
		return len(c.discriminatorsAppend)
	}
	return c.variant.NumRow()
}

// Reset all statuses and buffered data
//
// After each reading, the reading data does not need to be reset. It will be automatically reset.
//
// When inserting, buffers are reset only after the operation is successful.
// If an error occurs, you can safely call insert again.
func (c *Dynamic) Reset() {
	c.pathRow = 0
	c.appendErr = nil
	c.headerSet, c.headerRows = false, 0
	if c.withDynamicColumn {
		c.discriminatorsAppend = c.discriminatorsAppend[:0]
		c.appendRows = c.appendRows[:0]
		for _, col := range c.columnsAppend {
			col.Reset()
		}
		c.sharedVariant.Reset()
		for i := range c.columnsType {
			c.columnsType[i] = c.columnsType[i][:0]
		}
	}
	if c.variant != nil {
		c.variant.Reset()
	}
	if c.readMode {
		clear(c.columnsAppend)
		c.firstAppend = nil
		c.readMode = false
	}
}

// SetWriteBufferSize set write buffer (number of rows)
// this buffer only used for writing.
// By setting this buffer, you will avoid allocating the memory several times.
func (c *Dynamic) SetWriteBufferSize(row int) {
	if c.variant != nil {
		c.variant.SetWriteBufferSize(row)
	}
}

// gather replaces the rows by the rows idx names, in order; -1 is NULL.
func (c *Dynamic) gather(idx []int) {
	c.pathRow = 0
	c.variant.gather(idx)
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *Dynamic) ReadRaw(num int) error {
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	err := c.variant.ReadRaw(num)
	if err == nil {
		c.readMode = true
	}
	return err
}

func (c *Dynamic) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	c.appendErr = nil
	c.headerSet = false
	c.readMode = false
	clear(c.sent) // the columns it names may be large
	c.sent = c.sent[:0]
	clear(c.columnsAppend)
	c.firstAppend = nil
	c.discriminatorsAppend = c.discriminatorsAppend[:0]
	c.appendRows = c.appendRows[:0]
	err := c.column.ReadHeader(r, serverInfo)
	if err != nil {
		return err
	}

	if !helper.IsDynamic(c.columnHeader.ChType) {
		//nolint:err113
		return fmt.Errorf("dynamic: %q is not a Dynamic type", c.columnHeader.ChType)
	}
	if err := readDynamicVersion(r); err != nil {
		return err
	}

	totalTypes, err := r.Uvarint()

	if err != nil {
		return fmt.Errorf("dynamic: read total types: %w", err)
	}
	if totalTypes > maxDynamicTypes {
		//nolint:err113
		return fmt.Errorf("dynamic: header names %d types, more than %d", totalTypes, maxDynamicTypes)
	}
	if c.variant == nil {
		c.variant = NewVariant(c.sharedVariant)
	} else {
		for i, col := range c.variant.columns {
			if c.isRead(i) { // another is the caller's, or of a value appended
				dColumnsPool.putColumn(string(col.Type()), c.zone, col)
			}
		}
		c.variant.columns[0] = c.sharedVariant
		c.variant.columns = c.variant.columns[:1]
	}
	c.variant.names = append(c.variant.names[:0], nil)
	c.zone = timezoneOf(serverInfo)

	for i := range totalTypes {
		strLen, err := r.Uvarint()
		if err != nil {
			return fmt.Errorf("dynamic: read variant type len: %w", err)
		}
		if err := r.CheckLen(int(min(strLen, maxDynamicTypeNameLen+1)), 1); err != nil {
			return fmt.Errorf("dynamic: read variant type at index %d: %w", i, err)
		}
		if strLen > maxDynamicTypeNameLen {
			//nolint:err113
			return fmt.Errorf("dynamic: variant type at index %d: type name length %d is more than %d",
				i, strLen, maxDynamicTypeNameLen)
		}
		if len(c.columnsType) <= int(i) {
			c.columnsType = append(c.columnsType, make([]byte, strLen))
		} else {
			c.columnsType[i] = helper.ResetSlice(c.columnsType[i], int(strLen), false)
		}
		_, err = r.Read(c.columnsType[i])
		if err != nil {
			return fmt.Errorf("dynamic: read variant type at index %d: %w", i, err)
		}

		column, err := dColumnsPool.getColumn(string(c.columnsType[i]), c.zone)
		if err != nil {
			return fmt.Errorf("dynamic: read variant type at index %d: %w", i, err)
		}
		// The column goes back to the pool and keeps its type there, while
		// columnsType is read over by the next block.
		chType := column.Type()
		if !bytes.Equal(chType, c.columnsType[i]) {
			chType = bytes.Clone(c.columnsType[i])
		}
		err = column.SetColumnHeader(ColumnHeader{ChType: chType})
		if err != nil {
			return fmt.Errorf("dynamic: set header column for %s: %w", string(c.columnsType[i]), err)
		}
		c.variant.columns = append(c.variant.columns, column)
		c.variant.names = append(c.variant.names, c.columnsType[i])
	}

	c.variant.reorderColumn()
	for i, name := range c.variant.names {
		c.variant.names[i] = helper.QuoteSkips(name)
	}

	err = c.variant.ReadHeader(r, serverInfo)
	if err != nil {
		return fmt.Errorf("dynamic: read variant header: %w", err)
	}

	return nil
}

// readDynamicVersion reads the serialization version and, for V1, max_types.
func readDynamicVersion(r *readerwriter.Reader) error {
	version, err := r.Uint64()
	if err != nil {
		return fmt.Errorf("dynamic: read version: %w", err)
	}
	// Serialization versions: 1 (V1) writes max_types, 2 (V2) does not, 3 is flattened.
	switch version {
	case 1:
		if _, err := r.Uvarint(); err != nil {
			return fmt.Errorf("dynamic: read max number of columns: %w", err)
		}
	case 2:
	case 3:
		//nolint:err113
		return fmt.Errorf("dynamic: the flattened serialization is not supported; " +
			"set output_format_native_use_flattened_dynamic_and_json_serialization=0")
	default:
		//nolint:err113
		return fmt.Errorf("dynamic: unknown serialization version %d", version)
	}
	return nil
}

// Append value to the column
func (c *Dynamic) Append(v any) {
	err := c.AppendAny(v)
	if err != nil {
		c.appendErr = err
	}
}

func (c *Dynamic) canRefuse() bool {
	return true
}

func (c *Dynamic) tryAppend(v any) error {
	return c.AppendAny(v)
}

func (c *Dynamic) canAppend(value any) bool {
	if !c.withDynamicColumn {
		return c.variant.canAppend(value)
	}
	if value == nil {
		return true
	}
	rtype := reflect.TypeOf(value)
	if rtype.Kind() == reflect.Pointer {
		rtype = rtype.Elem()
	}
	if rtype == scaledDecimalType {
		if isNilDecimal(value) {
			return true
		}
		_, _, err := decimalKey(value)
		return err == nil
	}
	if col, ok := c.columnsAppend[rtype]; ok && col.canAppend(value) {
		return true
	}
	col, err := type2Column(rtype, 0, false)
	if err != nil {
		return false
	}
	// canAppend is false for some lists that AppendAny takes, as an empty one.
	return col.canAppend(value) || col.AppendAny(value) == nil
}

func (c *Dynamic) AppendAny(value any) error {
	if !c.withDynamicColumn {
		return c.variant.AppendAny(value)
	}
	if c.readMode {
		return c.appendRead(value)
	}
	if value == nil {
		c.discriminatorsAppend = append(c.discriminatorsAppend, nil)
		c.appendRows = append(c.appendRows, 0)
		return nil
	}
	rtype := reflect.TypeOf(value)
	if rtype.Kind() == reflect.Pointer {
		rtype = rtype.Elem()
	}
	column, ok := c.columnOf(rtype)
	if !ok && rtype == scaledDecimalType { // it is never the key of a column
		if isNilDecimal(value) {
			return c.AppendAny(nil)
		}
		var err error
		if value, rtype, err = decimalKey(value); err != nil {
			return err
		}
		column, ok = c.columnOf(rtype)
	}
	if !ok {
		var err error
		column, err = c.columnFor(rtype)
		if err != nil {
			return err
		}
		// A named Go type has the column of its type.
		members := c.appendMembers()
		if i := slices.IndexFunc(members, func(m ColumnCore) bool { return m.FullType() == column.FullType() }); i >= 0 {
			column = members[i]
		}
	}
	if err := column.AppendAny(value); err != nil {
		return err
	}
	if !ok {
		// Only now, so a value the column rejects adds no member type.
		c.columnsAppend[rtype] = column
	}
	c.discriminatorsAppend = append(c.discriminatorsAppend, column)
	c.appendRows = append(c.appendRows, column.NumRow()-1)
	return nil
}

// columnOf returns the column of columnsAppend for a type.
func (c *Dynamic) columnOf(rtype reflect.Type) (ColumnCore, bool) {
	for i := range c.firstAppend {
		if c.firstAppend[i].rtype == rtype {
			return c.firstAppend[i].col, true
		}
	}
	col, ok := c.columnsAppend[rtype]
	if ok && len(c.firstAppend) < maxFirstAppend {
		c.firstAppend = append(c.firstAppend, typeColumn{rtype, col})
	}
	return col, ok
}

// columnFor returns a new column for the values of a Go type. In a JSON, a list of
// objects has the type that the server gives it.
func (c *Dynamic) columnFor(rtype reflect.Type) (ColumnCore, error) {
	if c.object != nil {
		if levels := objectListLevels(rtype); levels > 0 {
			return c.object.objectListColumn(levels)
		}
	}
	return dynamicMember(rtype)
}

// appendMembers returns the columns of the appended rows. Go types with the same
// column type, such as int64 and a named one, have one column.
func (c *Dynamic) appendMembers() []ColumnCore {
	columns := make([]ColumnCore, 0, len(c.columnsAppend)+1)
	for _, col := range c.columnsAppend {
		if !slices.Contains(columns, col) {
			columns = append(columns, col)
		}
	}
	return columns
}

// appendRead preserves the decoded member columns, including shared values, and
// remaps existing discriminators if a new type changes the member ordering.
func (c *Dynamic) appendRead(value any) error {
	if value == nil {
		c.variant.AppendNil()
		return nil
	}
	rtype := reflect.TypeOf(value)
	if rtype.Kind() == reflect.Pointer {
		rtype = rtype.Elem()
	}
	col, ok := c.columnOf(rtype)
	if !ok && rtype == scaledDecimalType { // it is never the key of a column
		if isNilDecimal(value) {
			return c.AppendAny(nil)
		}
		var err error
		if value, rtype, err = decimalKey(value); err != nil {
			return err
		}
		col, ok = c.columnOf(rtype)
	}
	if !ok {
		var err error
		col, err = c.columnFor(rtype)
		if err != nil {
			return err
		}
		// Discriminator 255 means NULL, so a Variant holds at most 255 members.
		full := len(c.variant.columns) >= 255
		existing := -1
		for i, member := range c.variant.columns {
			name := c.variant.memberName(i)
			if name == col.FullType() {
				existing = i
				break
			}
			// A type with a SimpleAggregateFunction is only for when it is full.
			aggregate := strings.Contains(name, "SimpleAggregateFunction(")
			inner := string(helper.FilterSimpleAggregate([]byte(member.FullType())))
			if existing < 0 && (full || !aggregate) && inner == col.FullType() {
				existing = i
			}
		}
		if existing < 0 {
			if full {
				return fmt.Errorf("dynamic: cannot add type %s: no discriminator left", col.FullType())
			}
			// Append before attaching, so a value the column rejects adds no member type.
			if err := col.AppendAny(value); err != nil {
				return err
			}
			oldColumns := slices.Clone(c.variant.columns)
			c.variant.columns = append(c.variant.columns, col)
			c.variant.names = append(c.variant.names, nil)
			c.variant.reorderColumn()
			c.variant.moveDiscriminators(oldColumns)
			c.variant.rebuildPositions()
			c.variant.AppendDiscriminators(col.getLocationInParent())
			c.columnsAppend[rtype] = col
			return nil
		}
		col = c.variant.columns[existing]
		c.columnsAppend[rtype] = col
	}
	return col.AppendAny(value)
}

// AppendMulti append multiple value to the column
func (c *Dynamic) AppendMulti(v ...any) {
	for _, val := range v {
		c.Append(val)
	}
}

// Data get all the data in current block as a slice.
//
// A value kept in the shared variant that cannot be decoded (an unsupported
// or malformed type) is nil; use Scan to get its error.
func (c *Dynamic) Data() []any {
	if c.withDynamicColumn && !c.readMode {
		return c.Read(make([]any, 0, c.NumRow()))
	}
	return c.variant.Data()
}

// Read reads all the data in current block and append to the input.
//
// A shared variant value that cannot be decoded is nil, as in Data.
func (c *Dynamic) Read(value []any) []any {
	if c.withDynamicColumn && !c.readMode {
		// Rows not sent yet, or none.
		for i := range c.NumRow() {
			value = append(value, c.RowAny(i))
		}
		return value
	}
	return c.variant.Read(value)
}

// Row return the value of given row
//
// A shared variant value that cannot be decoded is nil; use Scan to get its error.
func (c *Dynamic) Row(row int) any {
	return c.RowAny(row)
}

// RowAny return the value of given row as any.
//
// A shared variant value that cannot be decoded is nil; use Scan to get its error.
func (c *Dynamic) RowAny(row int) any {
	if c.withDynamicColumn && !c.readMode {
		col, colRow := c.appendedRow(row)
		if col == nil {
			return nil
		}
		return col.RowAny(colRow)
	}
	return c.variant.RowAny(row)
}

// appendedRow returns the column that holds a row appended and not sent yet, and
// the row in it; nil for a NULL.
func (c *Dynamic) appendedRow(row int) (col ColumnCore, colRow int) {
	return c.discriminatorsAppend[row], c.appendRows[row]
}

// RowIsNil returns true if the row is nil
func (c *Dynamic) RowIsNil(row int) bool {
	if c.withDynamicColumn && !c.readMode {
		return c.discriminatorsAppend[row] == nil
	}
	return c.variant.RowIsNil(row)
}

// RowPos returns the column index and row index of the given row
//
// will return 0, 0 if its for insert with empty column
func (c *Dynamic) RowPos(row int) (columnIndex uint8, columnRow int) {
	if c.withDynamicColumn && !c.readMode {
		return 0, 0
	}
	return c.variant.RowPos(row)
}

// Scan value from column to dest
func (c *Dynamic) Scan(row int, dest any) error {
	if c.withDynamicColumn && !c.readMode {
		col, colRow := c.appendedRow(row)
		if col == nil {
			return scanNull(dest)
		}
		return col.Scan(colRow, dest)
	}
	return c.variant.Scan(row, dest)
}

func (c *Dynamic) SetColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	if c.sameType != nil {
		return c.sameType
	}
	if !helper.IsDynamic(c.columnHeader.ChType) {
		return &ErrInvalidType{
			chType:     string(c.columnHeader.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	return nil
}

// AppendErr returns the error of columns that a Dynamic cannot have, which Reset
// does not clear, or of a row that was refused.
func (c *Dynamic) AppendErr() error {
	if c.appendErr == nil && !c.withDynamicColumn {
		return c.variant.AppendErr()
	}
	return c.appendErr
}

// Validate is validate the column for insert and select.
// it uses internally
func (c *Dynamic) ValidateInsert() error {
	if c.appendErr != nil {
		return c.appendErr
	}
	if !c.withDynamicColumn {
		if err := c.variant.ValidateInsert(); err != nil {
			return err
		}
	}
	return c.checkOrder()
}

// checkOrder returns an error for a member that no server version is known to
// read right. The types of appended values are all plain.
func (c *Dynamic) checkOrder() error {
	if c.withDynamicColumn && !c.readMode {
		return nil
	}
	for i, col := range c.variant.columns {
		if _, ok := col.(*SharedVariant); ok {
			continue
		}
		if name := []byte(c.variant.memberName(i)); !c.isRead(i) && helper.VariantOrderVaries(name) {
			return errVariantOrder(name)
		}
	}
	return nil
}

// isRead reports whether member i is as a server wrote it, in the order of its
// version.
func (c *Dynamic) isRead(i int) bool {
	return i < len(c.variant.names) && c.variant.names[i] != nil
}

func errVariantOrder(chType []byte) error {
	//nolint:err113
	return fmt.Errorf("%s has a Variant whose types the server versions order differently", chType)
}

// checkServerOrder sets which members to send as shared values, which have no
// order, so that the others are in the order of server, or of any version if it
// is nil: those with a name that some versions quote, or else all that can be. A
// Variant in a member that was read has no order as a shared value, and is an
// error if server orders it differently.
func (c *Dynamic) checkServerOrder(server *shared.ServerInfo) error {
	c.asShared = nil
	from, to := helper.NameVersions(server)
	members := c.variant.columns
	names := make([][][]byte, len(members))
	varying := make([]bool, len(members))
	for i := range members {
		name := []byte(c.variant.memberName(i))
		names[i] = helper.TypeNames(name)
		varying[i] = names[i] != nil
		if !varying[i] {
			names[i] = [][]byte{name}
		} else if server != nil && server.MajorVersion != 0 && c.isRead(i) && !helper.VariantOrderIs(name, from, to) {
			//nolint:err113
			return fmt.Errorf("dynamic: server %d.%d orders the types of the Variant in %s differently from the one it was read from",
				server.MajorVersion, server.MinorVersion, name)
		}
	}
	if !slices.Contains(varying, true) {
		return nil
	}

	orders := c.memberOrders(server, names)
	if inOrder(orders, make([]bool, len(members))) {
		return nil
	}
	canShare := make([]bool, len(members))
	for i, col := range members {
		if _, ok := col.(*SharedVariant); !ok {
			_, err := binaryTypeOf(col)
			canShare[i] = err == nil
			varying[i] = varying[i] && canShare[i]
		}
	}
	for _, asShared := range [][]bool{varying, canShare} {
		if inOrder(orders, asShared) {
			c.asShared = asShared
			return nil
		}
	}
	//nolint:err113
	return fmt.Errorf("dynamic: the server versions order the types differently, and they cannot be sent as shared values: %s",
		bytes.Join(orders[0], []byte(", ")))
}

// memberOrders returns the names of the members for each order they must be in:
// that of server, or for a file those of all versions. names has the names that
// the versions give each member, or the one that all do.
func (c *Dynamic) memberOrders(server *shared.ServerInfo, names [][][]byte) (orders [][][]byte) {
	given := make([][]byte, len(names))
	for i := range names {
		given[i] = []byte(c.variant.memberName(i))
	}
	if server == nil {
		orders = append(orders, given) // as NewDynamic reads the file
	}
	from, to := helper.NameVersions(server)
	for version := from; version <= to; version++ {
		order, reads := make([][]byte, len(names)), true
		for i := range names {
			order[i] = names[i][min(version, len(names[i])-1)]
			// A file is right only for the versions that order the Variants in it so.
			reads = reads && (!c.isRead(i) || helper.VariantOrderIs(given[i], version, version))
		}
		if reads {
			orders = append(orders, order)
		}
	}
	return orders
}

// inOrder reports whether the names that are not skipped are sorted in each of
// the orders.
func inOrder(orders [][][]byte, skipped []bool) bool {
	for _, order := range orders {
		var last []byte
		for i, name := range order {
			if skipped[i] {
				continue
			}
			if bytes.Compare(last, name) > 0 {
				return false
			}
			last = name
		}
	}
	return true
}

func (c *Dynamic) chconnType() string {
	return "column.Dynamic()"
}

func (c *Dynamic) structType() string {
	return helper.DynamicStr
}

// WriteTo write data to ClickHouse.
// it uses internally
func (c *Dynamic) WriteTo(w io.Writer) (int64, error) {
	appended := c.withDynamicColumn && !c.readMode
	if appended && len(c.discriminatorsAppend) == 0 {
		return 0, nil
	}
	if appended && !c.headerHasRows() || c.readMode && len(c.sent) > 0 && !slices.Equal(c.sent, c.variant.columns) {
		//nolint:err113
		return 0, errors.New("dynamic: the rows changed after the header was written")
	}
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if len(c.asShared) > 0 {
		return c.writeAsShared(w)
	}
	return c.variant.WriteTo(w)
}

// headerHasRows says if the variant that HeaderWriter made of the appended rows
// has the rows as they are.
func (c *Dynamic) headerHasRows() bool {
	if c.headerSet && len(c.variant.discriminators.values) == len(c.discriminatorsAppend) {
		return true
	}
	return c.variant != nil && len(c.variant.columns) == len(c.appendMembers())+1 &&
		slices.EqualFunc(c.variant.discriminators.values, c.discriminatorsAppend, func(d uint8, col ColumnCore) bool {
			if col == nil {
				return d == 255
			}
			return d == col.getLocationInParent()
		})
}

// writeAsShared writes the rows with the members in asShared as shared values.
func (c *Dynamic) writeAsShared(w io.Writer) (int64, error) {
	columns := make([]ColumnCore, 0, len(c.variant.columns))
	newIndex := make([]uint8, len(c.variant.columns))
	values := NewSharedVariant()
	var toShared uint8
	for i, col := range c.variant.columns {
		if c.asShared[i] {
			continue
		}
		newIndex[i] = uint8(len(columns))
		if _, ok := col.(*SharedVariant); ok {
			toShared, col = newIndex[i], values
		}
		columns = append(columns, col)
	}
	discriminators := New[uint8]()
	discriminators.SetWriteBufferSize(c.NumRow())
	types := make(map[ColumnCore][]byte)
	var buf []byte
	for row, d := range c.variant.discriminators.values {
		switch {
		case d == 255:
		case c.asShared[d] || newIndex[d] == toShared:
			var err error
			if buf, err = c.appendShared(buf[:0], row, types); err != nil {
				return 0, fmt.Errorf("dynamic: %w", err)
			}
			if err := c.checkShared(buf, row, types); err != nil {
				return 0, fmt.Errorf("dynamic: %w", err)
			}
			values.AppendBytes(buf)
			d = toShared
		default:
			d = newIndex[d]
		}
		discriminators.Append(d)
	}
	var n int64
	for _, col := range append([]ColumnCore{discriminators}, columns...) {
		nw, err := col.WriteTo(w)
		n += nw
		if err != nil {
			return n, fmt.Errorf("dynamic: write: %w", err)
		}
	}
	return n, nil
}

// HeaderWriter writes header data to writer
// it uses internally
func (c *Dynamic) HeaderWriter(w *readerwriter.Writer) {
	if c.withDynamicColumn && !c.readMode {
		columns := append(c.appendMembers(), c.sharedVariant)
		c.variant = NewVariant(columns...)
		c.variant.discriminators.SetWriteBufferSize(len(c.discriminatorsAppend))
		c.variant.discriminators.Reset()
		for _, col := range c.discriminatorsAppend {
			if col == nil {
				c.variant.discriminators.Append(255)
				continue
			}
			c.variant.discriminators.Append(col.getLocationInParent())
		}
		c.headerSet = true
		c.headerRows = len(c.discriminatorsAppend)
	}

	clear(c.sent)
	c.sent = c.sent[:0]
	if c.readMode {
		c.sent = append(c.sent, c.variant.columns...)
	}

	c.asShared, c.writeErr = nil, nil
	if !c.withDynamicColumn || c.readMode { // the types of appended values are all plain
		c.writeErr = c.checkServerOrder(w.Server)
	}
	skipped := func(i int) bool { return len(c.asShared) > 0 && c.asShared[i] }

	// -1 because of shared variant
	total := uint64(len(c.variant.columns)) - 1
	for _, shared := range c.asShared {
		if shared {
			total--
		}
	}
	if w.OldDynamic() {
		w.Uint64(1)
		w.Uvarint(total) // max_types: as the server does, the number of types
	} else {
		w.Uint64(2)
	}
	w.Uvarint(total)

	for i, col := range c.variant.columns {
		if _, ok := col.(*SharedVariant); ok || skipped(i) {
			continue
		}
		w.String(c.variant.memberName(i))
	}
	c.variant.writeHeader(w, skipped)
}

// Remove inserted value from index
//
// its equal to data = data[:n]
func (c *Dynamic) Remove(n int) {
	if c.NumRow() == 0 || c.NumRow() <= n {
		return
	}
	c.headerSet = false // WriteTo compares the rows
	if c.withDynamicColumn && !c.readMode {
		// Count how many rows to keep per sub-column (entries before index n)
		keepCount := make(map[ColumnCore]int, len(c.columnsAppend))
		for _, d := range c.discriminatorsAppend[:n] {
			if d != nil {
				keepCount[d]++
			}
		}
		c.discriminatorsAppend = c.discriminatorsAppend[:n]
		c.appendRows = c.appendRows[:n]
		c.firstAppend = nil
		for rtype, col := range c.columnsAppend {
			col.Remove(keepCount[col])
			if keepCount[col] == 0 && !c.inHeader(col) {
				delete(c.columnsAppend, rtype) // the header names the types
			}
		}
		if c.variant != nil && n >= c.headerRows {
			// The members of the header have added the rows after it.
			c.variant.discriminators.Remove(c.headerRows)
		}
		return
	}
	c.variant.Remove(n)
	if c.withDynamicColumn { // of a block read
		c.dropAppendedTypes()
	}
}

// inHeader reports whether the header that was written last names the type of col.
func (c *Dynamic) inHeader(col ColumnCore) bool {
	if c.readMode {
		return slices.Contains(c.sent, col)
	}
	return c.variant != nil && slices.Contains(c.variant.columns, col)
}

// dropAppendedTypes drops the members that appendRead added and that have no
// rows now, but for those the header has.
func (c *Dynamic) dropAppendedTypes() {
	oldColumns := c.variant.columns
	var columns []ColumnCore
	var names [][]byte
	for i, col := range oldColumns {
		if _, ok := col.(*SharedVariant); ok || c.variant.names[i] != nil || col.NumRow() > 0 || c.inHeader(col) {
			columns, names = append(columns, col), append(names, c.variant.names[i])
		}
	}
	if len(columns) == len(oldColumns) {
		return
	}
	c.variant.columns, c.variant.names = columns, names
	c.variant.reorderColumn()
	c.variant.moveDiscriminators(oldColumns)
	c.variant.rebuildPositions()
	c.firstAppend = nil
	maps.DeleteFunc(c.columnsAppend, func(_ reflect.Type, col ColumnCore) bool { return !slices.Contains(columns, col) })
}

func (c *Dynamic) Delete(start, end int) {
	if c.NumRow() == 0 || c.NumRow() <= start {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}
	if start >= end {
		return
	}

	c.pathRow = 0
	if c.withDynamicColumn && !c.readMode {
		c.dynamicDeleteRows(func(row int) bool {
			return row >= start && row < end
		})
		return
	}
	c.variant.Delete(start, end)
}

func (c *Dynamic) DeleteFunc(del func(row int) bool) {
	if c.NumRow() == 0 {
		return
	}
	c.pathRow = 0
	if c.withDynamicColumn && !c.readMode {
		c.dynamicDeleteRows(del)
		return
	}
	c.variant.DeleteFunc(del)
}

// dynamicDeleteRows removes rows matching del from the dynamic column path (withDynamicColumn=true).
func (c *Dynamic) dynamicDeleteRows(del func(row int) bool) {
	c.headerSet = false
	// Track which sub-column rows to delete
	subDeletes := make(map[ColumnCore][]bool, len(c.columnsAppend))
	for _, col := range c.columnsAppend {
		subDeletes[col] = make([]bool, col.NumRow())
	}

	keepIndex := 0
	kept := make(map[ColumnCore]int, len(c.columnsAppend))
	for row := 0; row < len(c.discriminatorsAppend); row++ {
		col := c.discriminatorsAppend[row]
		if del(row) {
			if col != nil {
				subDeletes[col][c.appendRows[row]] = true
			}
			continue
		}
		c.discriminatorsAppend[keepIndex] = col
		c.appendRows[keepIndex] = kept[col]
		kept[col]++
		keepIndex++
	}

	c.discriminatorsAppend = c.discriminatorsAppend[:keepIndex]
	c.appendRows = c.appendRows[:keepIndex]

	// Delete rows from each sub-column
	for col, dels := range subDeletes {
		col.DeleteFunc(func(row int) bool {
			return dels[row]
		})
	}
}

func (c *Dynamic) startBatchDelete() {
	if c.withDynamicColumn && !c.readMode {
		clear(c.bitmapDeleteKeep)
		return
	}
	c.variant.startBatchDelete()
}

func (c *Dynamic) batchDeleteKeep(start, end int) {
	if c.withDynamicColumn && !c.readMode {
		for i := start; i < end; i++ {
			c.bitmapDeleteKeep.Set(uint32(i))
		}
		return
	}
	c.variant.batchDeleteKeep(start, end)
}

func (c *Dynamic) endBatchDelete() {
	c.pathRow = 0
	if c.withDynamicColumn && !c.readMode {
		c.dynamicDeleteRows(func(row int) bool { return !c.bitmapDeleteKeep.Contains(uint32(row)) })
		return
	}
	c.variant.endBatchDelete()
}

func (c *Dynamic) FullType() string {
	if len(c.columnHeader.Name) == 0 {
		return "Dynamic()"
	}
	return string(c.columnHeader.Name) + " Dynamic()"
}

func (c *Dynamic) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if c.withDynamicColumn && !c.readMode {
		col, colRow := c.appendedRow(row)
		if col == nil {
			return append(b, "null"...)
		}
		return col.ToJSON(colRow, ignoreDoubleQuotes, b)
	}
	return c.variant.ToJSON(row, ignoreDoubleQuotes, b)
}

// Array return a Array type for this column
func (c *Dynamic) Array() *Array[any] {
	return NewArray[any](c)
}

func (c *Dynamic) Elem(arrayLevel int) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArray(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *Dynamic) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexDynamic))
	w.Uint8(255)
}

// poolKey has the time zone too: a column keeps the one it was made with.
type poolKey struct{ colType, timezone string }

type dynamicColumnPool struct {
	pools map[poolKey]*sync.Pool
	mu    sync.Mutex
}

func newDynamicColumnPool() *dynamicColumnPool {
	return &dynamicColumnPool{
		pools: make(map[poolKey]*sync.Pool),
	}
}

var dColumnsPool = newDynamicColumnPool()

// getColumn fetches an object from the pool based on type
func (cp *dynamicColumnPool) getColumn(colType, timezone string) (ColumnCore, error) {
	key := poolKey{colType, timezone}
	cp.mu.Lock()
	pool, exists := cp.pools[key]
	if !exists {
		// Create a new pool for this type
		pool = &sync.Pool{}
		cp.pools[key] = pool
	}
	cp.mu.Unlock()

	col := pool.Get()
	if col == nil {
		col, err := ColumnByType([]byte(colType), 0, false, false, timezone)
		return col, err
	}
	return col.(ColumnCore), nil
}

func (cp *dynamicColumnPool) putColumn(colType, timezone string, col ColumnCore) {
	key := poolKey{colType, timezone}
	cp.mu.Lock()
	pool, exists := cp.pools[key]
	if !exists {
		// If a pool for this type does not exist, create one
		pool = &sync.Pool{}
		cp.pools[key] = pool
	}
	cp.mu.Unlock()

	pool.Put(col)
}
