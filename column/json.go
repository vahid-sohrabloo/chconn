package column

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"iter"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

const (
	// ClickHouse JSON serialization versions:
	// V1=0: object mode with max_dynamic_paths prefix
	// STRING=1: string mode
	// V2=2: object mode without max_dynamic_paths
	// FLATTENED=3: flattened mode
	// V3=4: only in the parts of a MergeTree table, not supported
	jsonObjectV1SerializationVersion  = uint64(0)
	jsonStringSerializationVersion    = uint64(1)
	jsonObjectV2SerializationVersion  = uint64(2)
	jsonFlattenedSerializationVersion = uint64(3)
	jsonUnsetSerializationVersion     = ^uint64(0)
)

// JSON represents a ClickHouse JSON column type.
// It supports multiple serialization formats (object, string, flattened)
// with typed paths, dynamic paths, and shared data.
//
// An insert sends at most the type's max_dynamic_paths paths of a block as
// dynamic ones, the first appended. The others go to the shared data of their
// rows, as on the server.
type JSON struct {
	column
	// listDepth is the number of lists of objects that the column is in.
	listDepth int

	typedPaths     []string
	typedPathIndex map[string]int
	typedColumns   []ColumnCore

	dynamicPaths     []string
	dynamicPathIndex map[string]int
	dynamicColumns   []*Dynamic

	jsonStrings     *String
	sharedData      ColumnCore // Map(String, String): paths, and their values as in a SharedVariant
	maxDynamicPaths uint64
	serverTimeZone  string
	zone            serverZone

	serializationVersion uint64
	rows                 int
	rowsKept             int

	// deferred are the typed paths of a type set while the column had rows
	// that were not split by them. They are taken once those rows are gone;
	// until then the rows cannot be inserted.
	deferred *jsonTyped

	// write is what ValidateInsert or HeaderWriter chose to send, for WriteTo.
	write jsonWrite
	// sent are the dynamic paths of the last header written.
	sent []string

	// pathsRead is how many of the dynamic paths came with the shared data.
	pathsRead int

	// pathLimit is the max_dynamic_paths of the type limitOf.
	pathLimit int
	limitOf   []byte
}

// jsonWrite is how the paths of a block are sent.
type jsonWrite struct {
	dynamic []int // the dynamic paths, as indexes in dynamicPaths
	shared  ColumnCore
	err     error
	chosen  bool // for the rows as they are
}

// jsonTyped are the typed paths of a JSON type and their columns.
type jsonTyped struct {
	paths   []string
	columns []ColumnCore
}

// NewJSON creates a new JSON column.
func NewJSON() *JSON {
	return &JSON{
		typedPathIndex:       make(map[string]int),
		typedPaths:           make([]string, 0),
		typedColumns:         make([]ColumnCore, 0),
		dynamicPathIndex:     make(map[string]int),
		dynamicPaths:         make([]string, 0),
		dynamicColumns:       make([]*Dynamic, 0),
		jsonStrings:          NewString(),
		serializationVersion: jsonUnsetSerializationVersion,
	}
}

func (c *JSON) SetColumnHeader(ch ColumnHeader) error {
	c.changed()
	chType := helper.FilterSimpleAggregate(ch.ChType)
	if !helper.IsJSON(chType) {
		return &ErrInvalidType{
			chType:     string(ch.ChType),
			chconnType: c.chconnType(),
			goToChType: c.structType(),
		}
	}
	typed, maxDynamicPaths, err := jsonTypedPaths(chType)
	if err != nil {
		return fmt.Errorf("json: parse typed definitions: %w", err)
	}
	if len(c.typedPaths) == 0 {
		deferred, err := c.typedPathColumns(typed)
		if err != nil {
			return fmt.Errorf("json: parse typed definitions: %w", err)
		}
		c.deferred = deferred
		if c.isStringSerialization() || c.rows == 0 {
			c.takeTypedPaths()
		}
	} else if len(c.columnHeader.ChType) > 0 {
		old, _, err := jsonTypedPaths(helper.FilterSimpleAggregate(c.columnHeader.ChType))
		if err != nil {
			return fmt.Errorf("json: parse typed definitions: %w", err)
		}
		if !sameTypedPaths(old, typed) {
			return fmt.Errorf("json: cannot change type from %s to %s with typed paths", c.columnHeader.ChType, chType)
		}
	}
	if maxDynamicPaths != nil {
		c.maxDynamicPaths = *maxDynamicPaths
	}
	c.columnHeader = ch

	// prepare backing string column for string serialization
	if err := c.jsonStrings.SetColumnHeader(ColumnHeader{ChType: []byte("String")}); err != nil {
		return fmt.Errorf("json: set inner string header: %w", err)
	}
	if c.serializationVersion == jsonUnsetSerializationVersion {
		c.serializationVersion = jsonStringSerializationVersion
	}
	return nil
}

// jsonTypedPaths returns the typed paths of a type such as
// JSON(max_dynamic_paths=8, a String, b.c Int64, SKIP d, SKIP REGEXP 'e'), and
// its max_dynamic_paths, if it sets one.
func jsonTypedPaths(chType []byte) (typed []helper.ColumnData, maxDynamicPaths *uint64, err error) {
	if len(chType) <= helper.LenJSONStr+1 {
		return nil, nil, nil
	}
	entries, err := helper.TypesInParentheses(chType[helper.LenJSONStr+1 : len(chType)-1])
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		entry.ChType = bytes.TrimSpace(entry.ChType)
		// A setting is one word, or has its spaces around the '='. The type of
		// a path can have a '=' too, in an Enum.
		if (len(entry.Name) == 0 && !entry.Quoted) || bytes.HasPrefix(entry.ChType, []byte("=")) {
			key, val, _ := strings.Cut(string(entry.Name)+string(entry.ChType), "=")
			if strings.TrimSpace(key) == "max_dynamic_paths" {
				n, err := strconv.ParseUint(strings.TrimSpace(val), 10, 64)
				if err != nil {
					return nil, nil, fmt.Errorf("invalid max_dynamic_paths value %q: %w", val, err)
				}
				maxDynamicPaths = &n
			}
			continue
		}
		if helper.IsJSONSkip(entry) {
			continue
		}
		typed = append(typed, entry)
	}
	// The order the server sends and expects them in, whatever the type says.
	slices.SortFunc(typed, func(a, b helper.ColumnData) int { return bytes.Compare(a.Name, b.Name) })
	return typed, maxDynamicPaths, nil
}

// sameTypedPaths reports whether a and b, both sorted, are the same paths and types.
func sameTypedPaths(a, b []helper.ColumnData) bool {
	return slices.EqualFunc(a, b, func(a, b helper.ColumnData) bool {
		return bytes.Equal(a.Name, b.Name) && bytes.Equal(a.ChType, b.ChType)
	})
}

// typedPathColumns makes the columns of the typed paths, or returns nil when
// there are none.
func (c *JSON) typedPathColumns(typed []helper.ColumnData) (*jsonTyped, error) {
	if len(typed) == 0 {
		return nil, nil
	}
	t := &jsonTyped{}
	for _, def := range typed {
		col, err := ColumnByType(def.ChType, 0, false, false, c.serverTimeZone)
		if err != nil {
			return nil, fmt.Errorf("create column for typed path %q (%s): %w", def.Name, def.ChType, err)
		}
		if err := col.SetColumnHeader(ColumnHeader{ChType: def.ChType, Name: def.Name}); err != nil {
			return nil, fmt.Errorf("set header for typed path %q: %w", def.Name, err)
		}
		t.paths = append(t.paths, string(def.Name))
		t.columns = append(t.columns, col)
	}
	return t, nil
}

// takeTypedPaths takes the deferred typed paths. The rows of the column are
// gone, or about to be read again, and so are its dynamic paths, one of which
// may be typed now.
func (c *JSON) takeTypedPaths() {
	if c.deferred == nil {
		return
	}
	c.changed()
	c.rows = 0
	c.typedPaths, c.typedColumns = c.deferred.paths, c.deferred.columns
	c.deferred = nil
	for i, path := range c.typedPaths {
		c.typedPathIndex[path] = i
	}
	clear(c.dynamicPathIndex)
	c.dynamicPaths, c.pathsRead = c.dynamicPaths[:0], 0
	c.dynamicColumns = c.dynamicColumns[:0]
}

func (c *JSON) ReadHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	c.changed()
	c.appendErr = nil
	c.takeTypedPaths()
	if err := c.column.ReadHeader(r, serverInfo); err != nil {
		return err
	}
	c.serverTimeZone = timezoneOf(serverInfo)
	c.zone.set(timezoneOf(serverInfo))

	version, err := r.Uint64()
	if err != nil {
		return fmt.Errorf("json: read serialization version: %w", err)
	}

	switch version {
	case jsonStringSerializationVersion:
		c.serializationVersion = version
		return c.jsonStrings.ReadHeader(r, serverInfo)
	case jsonObjectV1SerializationVersion, jsonObjectV2SerializationVersion:
		c.serializationVersion = version
		return c.decodeObjectHeader(r, serverInfo)
	default:
		return fmt.Errorf("json: unsupported serialization version %d", version)
	}
}

// maxJSONDynamicPaths is the server's hard limit on max_dynamic_paths.
const maxJSONDynamicPaths = 10000

func (c *JSON) decodeObjectHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) error {
	// V1 (version 0) has an extra max_dynamic_paths field before the path count
	if c.serializationVersion == jsonObjectV1SerializationVersion {
		maxDynPaths, err := r.Uvarint()
		if err != nil {
			return fmt.Errorf("json: read max_dynamic_paths: %w", err)
		}
		c.maxDynamicPaths = maxDynPaths
	}

	// Read number of dynamic paths
	totalDynamicPaths, err := r.Uvarint()
	if err != nil {
		return fmt.Errorf("json: read dynamic path count: %w", err)
	}
	// Each path takes at least a byte: more than are left is short data.
	if err := r.CheckLen(int(min(totalDynamicPaths, maxJSONDynamicPaths+1)), 1); err != nil {
		return fmt.Errorf("json: read dynamic paths: %w", err)
	}
	if totalDynamicPaths > maxJSONDynamicPaths {
		//nolint:err113
		return fmt.Errorf("json: header names %d dynamic paths, more than %d", totalDynamicPaths, maxJSONDynamicPaths)
	}

	// Clear dynamic state
	for k := range c.dynamicPathIndex {
		delete(c.dynamicPathIndex, k)
	}
	c.dynamicPaths, c.pathsRead = c.dynamicPaths[:0], 0
	for _, col := range c.dynamicColumns {
		col.Reset()
	}
	c.sharedData = nil
	c.dynamicColumns = c.dynamicColumns[:0]

	// Read dynamic path names. They are appended, not allocated up front, so a
	// corrupt count allocates no more than the paths read.
	var dynPathNames []string
	for i := range totalDynamicPaths {
		pathBytes, err := r.ReadBytes(nil)
		if err != nil {
			return fmt.Errorf("json: read dynamic path %d: %w", i, err)
		}
		dynPathNames = append(dynPathNames, string(pathBytes))
	}

	// Read typed column headers (state prefix)
	for i, col := range c.typedColumns {
		if err := col.ReadHeader(r, serverInfo); err != nil {
			return fmt.Errorf("json: read typed header for path %q: %w", c.typedPaths[i], err)
		}
	}

	// Read dynamic column headers
	for i := range totalDynamicPaths {
		path := dynPathNames[i]

		dynamicCol := NewDynamic()
		if err := dynamicCol.SetColumnHeader(ColumnHeader{ChType: []byte("Dynamic")}); err != nil {
			return fmt.Errorf("json: prepare dynamic column for path %q: %w", path, err)
		}
		if err := dynamicCol.ReadHeader(r, serverInfo); err != nil {
			return fmt.Errorf("json: read dynamic header for path %q: %w", path, err)
		}

		c.dynamicPaths = append(c.dynamicPaths, path)
		c.dynamicColumns = append(c.dynamicColumns, dynamicCol)
		c.dynamicPathIndex[path] = len(c.dynamicPaths) - 1
	}

	sharedDataCol, err := ColumnByType([]byte("Map(String, String)"), 0, false, false, c.serverTimeZone)
	if err != nil {
		return fmt.Errorf("json: create shared data column: %w", err)
	}
	if err := sharedDataCol.SetColumnHeader(ColumnHeader{ChType: []byte("Map(String, String)")}); err != nil {
		return fmt.Errorf("json: set shared data header: %w", err)
	}
	if err := sharedDataCol.ReadHeader(r, serverInfo); err != nil {
		return fmt.Errorf("json: read shared data header: %w", err)
	}
	c.sharedData = sharedDataCol
	c.pathsRead = len(c.dynamicPaths)

	return nil
}

// gather replaces the rows by the rows idx names, in order; -1 is an empty
// object.
func (c *JSON) gather(idx []int) {
	c.changed()
	c.rows = len(idx)
	if c.isStringSerialization() {
		c.jsonStrings.gather(idx)
		return
	}
	for _, col := range c.typedColumns {
		col.gather(idx)
	}
	for _, col := range c.dynamicColumns {
		col.gather(idx)
	}
	if c.sharedData != nil {
		c.sharedData.gather(idx)
	}
}

func (c *JSON) ReadRaw(num int) error {
	c.changed()
	if c.hasKinds() {
		return c.readKinds(c, num)
	}
	c.rows = num

	if c.isStringSerialization() {
		return readPrefixedStrings(c.r, func() error { return c.jsonStrings.ReadRaw(num) })
	}
	if c.isObjectSerialization() {
		// Read typed columns first
		for i, col := range c.typedColumns {
			if err := col.ReadRaw(num); err != nil {
				return fmt.Errorf("json: read typed data for path %q: %w", c.typedPaths[i], err)
			}
			if n := col.NumRow(); n != num {
				return fmt.Errorf("json: typed path %q has %d rows, want %d: %w", c.typedPaths[i], n, num, io.ErrUnexpectedEOF)
			}
		}
		// Then dynamic columns
		for i, col := range c.dynamicColumns {
			if err := col.ReadRaw(num); err != nil {
				return fmt.Errorf("json: read dynamic data for path %q: %w", c.dynamicPaths[i], err)
			}
			if n := col.NumRow(); n != num {
				return fmt.Errorf("json: dynamic path %q has %d rows, want %d: %w", c.dynamicPaths[i], n, num, io.ErrUnexpectedEOF)
			}
		}
		if err := readPrefixedStrings(c.r, func() error { return c.sharedData.ReadRaw(num) }); err != nil {
			return fmt.Errorf("json: read shared data column: %w", err)
		}
		if n := c.sharedData.NumRow(); n != num {
			return fmt.Errorf("json: shared data has %d rows, want %d: %w", n, num, io.ErrUnexpectedEOF)
		}
		return nil
	}
	return fmt.Errorf("json: unsupported serialization version %d", c.serializationVersion)
}

func (c *JSON) Reset() {
	c.rows = 0
	c.appendErr = nil
	c.jsonStrings.Reset()
	for _, col := range c.typedColumns {
		col.Reset()
	}
	for _, col := range c.dynamicColumns {
		col.Reset()
	}
	if c.sharedData != nil {
		c.sharedData.Reset()
	}
	c.changed()
	c.takeTypedPaths()
}

// SetType set clickhouse type
func (c *JSON) SetType(v []byte) {
	c.changed()
	c.column.SetType(v)
}

// changed is called for every change of the rows or the type.
func (c *JSON) changed() {
	c.write = jsonWrite{dynamic: c.write.dynamic[:0]}
}

func (c *JSON) SetWriteBufferSize(row int) {
	if c.isStringSerialization() {
		c.jsonStrings.SetWriteBufferSize(row)
	}
	for _, col := range c.typedColumns {
		col.SetWriteBufferSize(row)
	}
	for _, col := range c.dynamicColumns {
		col.SetWriteBufferSize(row)
	}
}

func (c *JSON) Append(v any) {
	if err := c.AppendAny(v); err != nil {
		c.appendErr = err
	}
}

func (c *JSON) AppendAny(v any) error {
	switch val := v.(type) {
	case *JSONValue:
		if val == nil {
			//nolint:err113
			return fmt.Errorf("json: cannot append a nil *JSONValue")
		}
		return c.appendJSONValue(val)
	case JSONValue:
		return c.appendJSONValue(&val)
	case map[string]any:
		return c.appendMap(val)
	default:
		// Check for struct via reflection
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Pointer {
			rv = rv.Elem()
		}
		if rv.Kind() == reflect.Struct {
			if isWideNumber(rv.Type()) {
				return fmt.Errorf("json: a %T is a number, not an object", v)
			}
			if c.rows == 0 {
				c.takeTypedPaths()
			}
			jv, err := c.structToJSONValue(rv)
			if err != nil {
				return err
			}
			return c.appendJSONValue(jv)
		}
		// Fall back to string serialization for string/[]byte values
		if c.serializationVersion == jsonUnsetSerializationVersion || c.rows == 0 {
			if c.isObjectSerialization() {
				c.jsonStrings.Reset()
			}
			c.serializationVersion = jsonStringSerializationVersion
		}
		if c.serializationVersion == jsonStringSerializationVersion {
			if err := c.jsonStrings.AppendAny(v); err != nil {
				return err
			}
			c.preHookAppend()
			return nil
		}
		return fmt.Errorf("json: cannot append value of type %T in object mode", v)
	}
}

// appendJSONValue appends one row, or none when it returns an error.
func (c *JSON) appendJSONValue(jv *JSONValue) error {
	c.changed()
	if err := c.ensureObjectMode(); err != nil {
		return err
	}
	if c.rows == 0 {
		c.takeTypedPaths()
	}
	c.rows++
	if err := c.appendPaths(jv); err != nil {
		c.Remove(c.rows - 1)
		return err
	}
	c.preHookAppend()
	return nil
}

func (c *JSON) appendPaths(jv *JSONValue) error {
	// Route values to typed columns
	typedSeen := make([]bool, len(c.typedPaths))
	for path, val := range jv.valuesByPath {
		if idx, ok := c.typedPathIndex[path]; ok {
			typedSeen[idx] = true
			if err := c.typedColumns[idx].AppendAny(storedValue(val)); err != nil {
				return fmt.Errorf("json: append to typed path %q: %w", path, err)
			}
			continue
		}
		// Route to dynamic columns
		if err := c.appendToDynamic(path, val); err != nil {
			return fmt.Errorf("json: append to dynamic path %q: %w", path, err)
		}
	}

	// Append nil for missing typed paths
	for i, seen := range typedSeen {
		if !seen {
			if err := c.typedColumns[i].AppendAny(nil); err != nil {
				return fmt.Errorf("json: append nil to typed path %q: %w", c.typedPaths[i], err)
			}
		}
	}

	// Backfill nil for dynamic columns that didn't get a value this row
	for i, col := range c.dynamicColumns {
		if col.NumRow() < c.rows {
			col.Append(nil)
			_ = i
		}
	}
	if c.sharedData != nil {
		if err := c.sharedData.AppendAny(map[string]string{}); err != nil {
			return fmt.Errorf("json: append shared data: %w", err)
		}
	}

	return nil
}

func (c *JSON) appendMap(m map[string]any) error {
	if c.rows == 0 {
		c.takeTypedPaths()
	}
	flat := make(map[string]any, len(m))
	if err := c.flattenMap(m, flat); err != nil {
		return err
	}
	jv := &JSONValue{valuesByPath: flat}
	return c.appendJSONValue(jv)
}

func (c *JSON) appendToDynamic(path string, val any) error {
	idx, ok := c.dynamicPathIndex[path]
	if !ok {
		// Create new dynamic column for this path
		dynamicCol := NewDynamic()
		dynamicCol.pathRow = c.rows
		idx = len(c.dynamicPaths)
		c.dynamicPaths = append(c.dynamicPaths, path)
		c.dynamicColumns = append(c.dynamicColumns, dynamicCol)
		c.dynamicPathIndex[path] = idx

		// Backfill nils for all previously inserted rows
		for i := 0; i < c.rows-1; i++ {
			dynamicCol.Append(nil)
		}
	}
	c.dynamicColumns[idx].object = c
	return c.dynamicColumns[idx].AppendAny(dynamicPathValue(val))
}

// objectListLevels returns how many levels of lists t has around an object, or 0
// for another type, or one with more levels than a list can be read with.
func objectListLevels(t reflect.Type) (levels int) {
	for ; t.Kind() == reflect.Slice && levels < 3 && !hasOwnValue(t); levels++ {
		t = t.Elem()
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t != reflect.TypeFor[map[string]any]() && (!isObjectType(t) || !isOnlyObject(t)) || t.Implements(reflect.TypeFor[driver.Valuer]()) {
		return 0
	}
	return levels
}

// objectListColumn returns a column for a list of objects in c. Those have fewer
// dynamic paths and types than c, as the server makes them.
func (c *JSON) objectListColumn(levels int) (ColumnCore, error) {
	paths, err := c.dynamicPathLimit()
	if err != nil {
		return nil, err
	}
	types, err := jsonMaxDynamicTypes(helper.FilterSimpleAggregate(c.columnHeader.ChType))
	if err != nil {
		return nil, err
	}
	if c.listDepth+levels > maxJSONListDepth { // a pointer in a list can lead back to its struct
		return nil, errJSONTooDeep(maxJSONListDepth)
	}
	object := NewJSON()
	object.listDepth = c.listDepth + levels
	chType := fmt.Sprintf("JSON(max_dynamic_types=%d, max_dynamic_paths=%d)", types/2, paths/4)
	if err := object.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}); err != nil {
		return nil, err
	}
	return object.Elem(levels, false), nil
}

// dynamicPathValue returns what to append to a Dynamic column for val: nil for a
// nil pointer, what another pointer points to, and an int or uint as 64 bits.
func dynamicPathValue(val any) any {
	rv := reflect.ValueOf(val)
	for n := 0; rv.Kind() == reflect.Pointer && n < maxJSONPathDepth; n++ { // a pointer can point to itself
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
		val = rv.Interface()
	}
	return storedValue(val)
}

// storedValue returns val, or as an int64, uint64 or string when it is an int, a
// uint, or of a type named after one of the three, or a pointer to such a value.
func storedValue(val any) any {
	switch v := val.(type) {
	case nil, string, int64, float64, bool, []string, *string, *int64: // the most common
		return val
	case int:
		return int64(v)
	case uint:
		return uint64(v)
	}
	t := reflect.TypeOf(val)
	isPointer := t.Kind() == reflect.Pointer
	if isPointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Int, reflect.Uint, reflect.String:
	default:
		return val
	}
	if hasOwnMethods(t) {
		return val
	}
	rv := reflect.ValueOf(val)
	if isPointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	return rv.Convert(storedType(t)).Interface()
}

// ensureObjectMode makes a column with no rows take objects. String mode is
// only the default once the column type is set.
func (c *JSON) ensureObjectMode() error {
	if !c.isStringSerialization() {
		return nil
	}
	if c.jsonStrings.NumRow() > 0 {
		//nolint:err113
		return fmt.Errorf("json: cannot append an object to a column of JSON strings")
	}
	c.serializationVersion = jsonObjectV1SerializationVersion
	c.rows = 0
	// What an object block read before the strings left.
	for _, col := range c.typedColumns {
		col.Reset()
	}
	clear(c.dynamicPathIndex)
	c.dynamicPaths, c.pathsRead = c.dynamicPaths[:0], 0
	c.dynamicColumns = c.dynamicColumns[:0]
	c.sharedData = nil
	return nil
}

func (c *JSON) AppendMulti(v ...any) {
	for _, val := range v {
		c.Append(val)
	}
}

func (c *JSON) NumRow() int {
	if c.isStringSerialization() {
		return c.jsonStrings.NumRow()
	}
	return c.rows
}

// rowObject returns the row as nested maps. A path in the shared data has the
// Go types of a SharedVariant: a date is a time.Time, an array an []any. The error is that of the first
// shared value that cannot be decoded, which is nil in the map.
func (c *JSON) rowObject(row int) (map[string]any, error) {
	return c.rowObjectBelow(row, "")
}

// rowObjectBelow is rowObject for the paths that start with prefix, without it. With
// a prefix it leaves NULLs out.
func (c *JSON) rowObjectBelow(row int, prefix string) (map[string]any, error) {
	pooled := jsonLeaves.Get().(*[]jsonLeaf)
	leaves, err := c.rowLeaves(row, prefix, (*pooled)[:0])
	obj := jsonRow(leaves)
	if cap(leaves) <= 1024 { // one long row is not worth keeping
		clear(leaves)
		*pooled = leaves
		jsonLeaves.Put(pooled)
	}
	return obj, err
}

// rowLeaves appends the values of rowObjectBelow and their paths to leaves.
func (c *JSON) rowLeaves(row int, prefix string, leaves []jsonLeaf) ([]jsonLeaf, error) {
	n := c.sharedPathCount(row)
	start, end := c.typedWith(prefix)
	var firstErr error
	for i := start; i < end; i++ {
		path, val := c.typedPaths[i][len(prefix):], c.typedColumns[i].RowAny(row)
		if prefix != "" && isNilPointer(val) {
			if err := c.typedColumns[i].Scan(row, new(any)); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("json: path %q: %w", prefix+path, err)
			}
			continue
		}
		leaves = append(leaves, jsonLeaf{path, isOneKey(path), val})
	}
	for i, path := range c.dynamicPaths {
		path, ok := strings.CutPrefix(path, prefix)
		if !ok || c.dynamicColumns[i].RowIsNil(row) {
			continue
		}
		leaves = append(leaves, jsonLeaf{path, isOneKey(path), c.dynamicColumns[i].RowAny(row)})
	}
	keys := newJSONKeys(1)
	for path, data := range c.sharedPaths(row) {
		path, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		val, err := decodeSharedKeys(data, newJSONKeys(n), c.zone.loc)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("json: path %q: %w", prefix+path, err)
		}
		if prefix != "" && val == nil {
			continue
		}
		leaves = append(leaves, jsonLeaf{path, keys.isOneKey(path), val})
	}
	return leaves, firstErr
}

// sharedPathCount returns how many paths of the row are in the shared data.
func (c *JSON) sharedPathCount(row int) int {
	n := 0
	for range c.sharedPaths(row) {
		n++
	}
	return n
}

// sharedPaths yields the paths of the row in the shared data and their values,
// encoded as in a SharedVariant.
func (c *JSON) sharedPaths(row int) iter.Seq2[string, []byte] {
	return func(yield func(string, []byte) bool) {
		if c.sharedData == nil {
			return
		}
		m := c.sharedData.(interface{ base() *MapBase }).base()
		keys := m.keyColumn.(interface{ RowBytes(row int) []byte })
		values := m.valueColumn.(interface{ RowBytes(row int) []byte })
		offsets := m.Offsets()
		start := uint64(0)
		if row > 0 {
			start = offsets[row-1]
		}
		for i := int(start); i < int(offsets[row]); i++ {
			if !yield(string(keys.RowBytes(i)), values.RowBytes(i)) {
				return
			}
		}
	}
}

func (c *JSON) Data() []any {
	if c.isStringSerialization() {
		vals := c.jsonStrings.Data()
		data := make([]any, len(vals))
		for i, v := range vals {
			data[i] = v
		}
		return data
	}
	data := make([]any, c.rows)
	for i := 0; i < c.rows; i++ {
		data[i], _ = c.rowObject(i)
	}
	return data
}

func (c *JSON) Read(value []any) []any {
	for i := 0; i < c.NumRow(); i++ {
		value = append(value, c.Row(i))
	}
	return value
}

func (c *JSON) Row(row int) any {
	if c.isStringSerialization() {
		return c.jsonStrings.Row(row)
	}
	obj, _ := c.rowObject(row)
	return obj
}

func (c *JSON) RowAny(row int) any {
	return c.Row(row)
}

func (c *JSON) Scan(row int, dest any) error {
	if isNilPointer(dest) {
		//nolint:err113
		return fmt.Errorf("json: cannot scan into a nil %T", dest)
	}
	if c.isStringSerialization() {
		return c.jsonStrings.Scan(row, dest)
	}
	if c.isObjectSerialization() {
		switch d := dest.(type) {
		case *map[string]any:
			obj, err := c.rowObject(row)
			*d = obj
			return err
		case **map[string]any:
			obj, err := c.rowObject(row)
			*d = &obj
			return err
		case *string:
			b, err := c.objectToJSON(row, false, nil)
			*d = string(b)
			return err
		case *[]byte:
			b, err := c.objectToJSON(row, false, nil)
			*d = b
			return err
		case *any:
			obj, err := c.rowObject(row)
			*d = obj
			return err
		case *JSONValue:
			*d = JSONValue{}
			return c.scanIntoJSONValue(row, d, "")
		default:
			// Try struct scan via reflection
			rv := reflect.ValueOf(dest)
			if rv.Kind() == reflect.Pointer && rv.Elem().Kind() == reflect.Struct {
				return c.scanIntoStruct(row, rv, "", false)
			}
			if rv.Kind() == reflect.Pointer && rv.Elem().Kind() == reflect.Map {
				return c.scanIntoMap(row, rv.Elem(), "", false)
			}
			if isPointerCycle(rv.Type()) {
				return fmt.Errorf("json: unsupported scan destination %T", dest)
			}
			if ok, err := scanIntoPointer(dest, false, func(d any) error { return c.Scan(row, d) }); ok {
				return err
			}
			return fmt.Errorf("json: unsupported scan destination %T", dest)
		}
	}
	return fmt.Errorf("json: unsupported serialization version %d", c.serializationVersion)
}

func (c *JSON) ValidateInsert() error {
	if c.appendErr != nil {
		return c.appendErr
	}
	if c.isStringSerialization() {
		return c.jsonStrings.ValidateInsert()
	}
	if c.rows == 0 {
		c.takeTypedPaths()
	}
	if c.deferred != nil {
		return fmt.Errorf("json: %s has typed paths: call Reset, then SetColumnHeader with this type before appending", c.columnHeader.ChType)
	}
	if len(c.typedPaths) == 0 {
		// SetType keeps the type as text only.
		typed, _, err := jsonTypedPaths(helper.FilterSimpleAggregate(c.columnHeader.ChType))
		if err != nil {
			return fmt.Errorf("json: parse typed definitions: %w", err)
		}
		if len(typed) > 0 {
			return fmt.Errorf("json: %s has typed paths: set it with SetColumnHeader, not SetType, before appending", c.columnHeader.ChType)
		}
	}
	// Object mode: verify all columns have matching row counts
	for i, col := range c.typedColumns {
		if col.NumRow() != c.rows {
			return fmt.Errorf("json: typed path %q has %d rows, expected %d", c.typedPaths[i], col.NumRow(), c.rows)
		}
		if err := col.ValidateInsert(); err != nil {
			return fmt.Errorf("json: typed path %q: %w", c.typedPaths[i], err)
		}
	}
	for i, col := range c.dynamicColumns {
		if col.NumRow() != c.rows {
			return fmt.Errorf("json: dynamic path %q has %d rows, expected %d", c.dynamicPaths[i], col.NumRow(), c.rows)
		}
	}
	return c.chooseWrite()
}

// chooseWrite sets c.write for the rows, once until they change.
func (c *JSON) chooseWrite() error {
	if c.write.chosen {
		return c.write.err
	}
	dynamic, moved, err := c.splitDynamicPaths(c.write.dynamic[:0])
	c.write = jsonWrite{dynamic: dynamic, err: err, chosen: true}
	if err == nil {
		c.write.shared, c.write.err = c.sharedDataWith(moved)
	}
	return c.write.err
}

// dynamicPathLimit returns the most dynamic paths a block of the type may have.
func (c *JSON) dynamicPathLimit() (int, error) {
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)
	if len(chType) <= helper.LenJSONStr {
		return defaultMaxDynamicPaths, nil
	}
	if !bytes.Equal(chType, c.limitOf) {
		_, typeMax, err := jsonTypedPaths(chType)
		if err != nil {
			return 0, fmt.Errorf("json: parse typed definitions: %w", err)
		}
		c.pathLimit = defaultMaxDynamicPaths
		if typeMax != nil {
			c.pathLimit = int(min(*typeMax, maxJSONDynamicPaths))
		}
		c.limitOf = append(c.limitOf[:0], chType...)
	}
	return c.pathLimit, nil
}

// splitDynamicPaths returns which dynamic paths are sent as such, and which are
// moved to the shared data of their rows. A block has at most the type's
// max_dynamic_paths: the first ones to have a value. A path that some rows
// already have in the shared data stays there, as the server looks for a path
// in one of the two only.
//
// dynamic is appended to buf.
func (c *JSON) splitDynamicPaths(buf []int) (dynamic, moved []int, err error) {
	limit, err := c.dynamicPathLimit()
	if err != nil {
		return nil, nil, err
	}
	// The paths read with the shared data are not in it.
	var inShared map[int]bool
	if c.sharedData != nil && len(c.dynamicPaths) > c.pathsRead {
		keys := c.sharedData.(interface{ base() *MapBase }).base().keyColumn
		rowBytes := keys.(interface{ RowBytes(row int) []byte }).RowBytes
		for k := range keys.NumRow() {
			if i, ok := c.dynamicPathIndex[string(rowBytes(k))]; ok {
				if inShared == nil {
					inShared = make(map[int]bool)
				}
				inShared[i] = true
			}
		}
	}
	dynamic = buf
	for i := range c.dynamicPaths {
		dynamic = append(dynamic, i)
	}
	if len(dynamic) <= limit && len(inShared) == 0 {
		return dynamic, nil, nil
	}

	first := make([]int, len(dynamic))
	for i, col := range c.dynamicColumns {
		for first[i] < c.rows && col.RowIsNil(first[i]) {
			first[i]++
		}
	}
	slices.SortStableFunc(dynamic, func(a, b int) int { return first[a] - first[b] })
	n := 0
	for _, i := range dynamic {
		switch {
		case n < limit && !inShared[i]:
			dynamic[n] = i
			n++
		case first[i] < c.rows:
			moved = append(moved, i)
		}
	}
	return dynamic[:n], moved, nil
}

// sharedDataWith returns the shared data to send when the dynamic paths moved
// are in it too. The rows of the column stay as they are.
func (c *JSON) sharedDataWith(moved []int) (ColumnCore, error) {
	if len(moved) == 0 {
		return c.sharedData, nil
	}
	type entry struct {
		path  string
		value []byte
	}
	keys, values := NewString(), NewString()
	data := NewMapBase(keys, values)
	types := make(map[ColumnCore][]byte)
	var entries []entry
	var buf []byte
	for row := range c.rows {
		entries, buf = entries[:0], buf[:0]
		for path, value := range c.sharedPaths(row) {
			entries = append(entries, entry{path, value})
		}
		for _, i := range moved {
			start := len(buf)
			var err error
			if buf, err = c.dynamicColumns[i].appendShared(buf, row, types); err != nil {
				return nil, fmt.Errorf("json: path %q is past max_dynamic_paths: %w", c.dynamicPaths[i], err)
			}
			if len(buf) > start {
				if err := c.dynamicColumns[i].checkShared(buf[start:], row, types); err != nil {
					return nil, fmt.Errorf("json: path %q is past max_dynamic_paths: %w", c.dynamicPaths[i], err)
				}
				entries = append(entries, entry{c.dynamicPaths[i], buf[start:]})
			}
		}
		// The server looks a path up in a sorted row.
		slices.SortFunc(entries, func(a, b entry) int { return strings.Compare(a.path, b.path) })
		for i, e := range entries {
			if i > 0 && e.path == entries[i-1].path {
				return nil, fmt.Errorf("json: path %q is given twice in row %d", e.path, row)
			}
			keys.Append(e.path)
			values.AppendBytes(e.value)
		}
		data.AppendLen(len(entries))
	}
	return data, nil
}

func (c *JSON) chconnType() string {
	return "column.JSON()"
}

func (c *JSON) structType() string {
	return helper.JSONStr
}

func (c *JSON) WriteTo(w io.Writer) (int64, error) {
	if c.serializationVersion == jsonUnsetSerializationVersion {
		c.serializationVersion = jsonStringSerializationVersion
	}
	if c.serializationVersion == jsonStringSerializationVersion {
		return c.jsonStrings.WriteTo(prefixedStringsWriter(w))
	}
	if err := c.chooseWrite(); err != nil {
		return 0, err
	}
	if !slices.EqualFunc(c.sent, c.write.dynamic, func(path string, i int) bool { return path == c.dynamicPaths[i] }) {
		//nolint:err113
		return 0, errors.New("json: the dynamic paths changed after the header was written")
	}
	// Object mode: write typed columns then dynamic columns
	var n int64
	for i, col := range c.typedColumns {
		nw, err := col.WriteTo(w)
		if err != nil {
			return n, fmt.Errorf("json: write typed path %q: %w", c.typedPaths[i], err)
		}
		n += nw
	}
	for _, i := range c.write.dynamic {
		nw, err := c.dynamicColumns[i].WriteTo(w)
		if err != nil {
			return n, fmt.Errorf("json: write dynamic path %q: %w", c.dynamicPaths[i], err)
		}
		n += nw
	}
	if c.write.shared != nil {
		nw, err := c.write.shared.WriteTo(prefixedStringsWriter(w))
		n += nw
		if err != nil {
			return n, fmt.Errorf("json: write shared data: %w", err)
		}
	} else if c.rows > 0 {
		// No shared data: the end offset of every row is 0.
		nw, err := w.Write(make([]byte, 8*c.rows))
		if err != nil {
			return n, fmt.Errorf("json: write shared data: %w", err)
		}
		n += int64(nw)
	}
	return n, nil
}

func (c *JSON) HeaderWriter(w *readerwriter.Writer) {
	if c.isObjectSerialization() {
		_ = c.chooseWrite() // WriteTo returns the error
		c.sent = c.sent[:0]
		version, maxPaths := c.serializationVersion, c.maxDynamicPaths
		if w.OldDynamic() { // it refuses more paths than the maximum
			version, maxPaths = jsonObjectV1SerializationVersion, uint64(len(c.write.dynamic))
		}
		w.Uint64(version)
		if version == jsonObjectV1SerializationVersion {
			w.Uvarint(maxPaths)
		}
		w.Uvarint(uint64(len(c.write.dynamic)))
		for _, i := range c.write.dynamic {
			w.String(c.dynamicPaths[i])
			c.sent = append(c.sent, c.dynamicPaths[i])
		}
		for _, col := range c.typedColumns {
			col.HeaderWriter(w)
		}
		for _, i := range c.write.dynamic {
			c.dynamicColumns[i].HeaderWriter(w)
		}
		if c.write.shared != nil {
			c.write.shared.HeaderWriter(w)
		}
		return
	}
	switch c.serializationVersion {
	case jsonStringSerializationVersion, jsonUnsetSerializationVersion:
		c.serializationVersion = jsonStringSerializationVersion
		w.Uint64(jsonStringSerializationVersion)
		c.jsonStrings.HeaderWriter(w)
	default:
		w.Uint64(c.serializationVersion)
	}
}

func (c *JSON) Remove(n int) {
	c.changed()
	if c.isStringSerialization() {
		c.jsonStrings.Remove(n)
		return
	}
	// The paths that only rows removed have.
	paths := len(c.dynamicPaths)
	for paths > 0 && c.dynamicColumns[paths-1].pathRow > n {
		paths--
		delete(c.dynamicPathIndex, c.dynamicPaths[paths])
	}
	c.dynamicPaths, c.dynamicColumns = c.dynamicPaths[:paths], c.dynamicColumns[:paths]
	for _, col := range c.typedColumns {
		col.Remove(n)
	}
	for _, col := range c.dynamicColumns {
		col.Remove(n)
	}
	if c.sharedData != nil {
		c.sharedData.Remove(n)
	}
	if n < c.rows {
		c.rows = n
	}
}

func (c *JSON) Delete(start, end int) {
	if c.NumRow() == 0 || start >= c.NumRow() || start >= end {
		return
	}
	if end > c.NumRow() {
		end = c.NumRow()
	}
	c.changed()
	if c.isStringSerialization() {
		c.jsonStrings.Delete(start, end)
		return
	}
	for _, col := range c.typedColumns {
		col.Delete(start, end)
	}
	for _, col := range c.dynamicColumns {
		col.Delete(start, end)
	}
	if c.sharedData != nil {
		c.sharedData.Delete(start, end)
	}
	c.rows -= end - start
}

func (c *JSON) DeleteFunc(del func(row int) bool) {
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

func (c *JSON) startBatchDelete() {
	c.changed()
	if c.isStringSerialization() {
		c.jsonStrings.startBatchDelete()
		return
	}
	c.rowsKept = 0
	for _, col := range c.typedColumns {
		col.startBatchDelete()
	}
	for _, col := range c.dynamicColumns {
		col.startBatchDelete()
	}
	if c.sharedData != nil {
		c.sharedData.startBatchDelete()
	}
}

func (c *JSON) batchDeleteKeep(start, end int) {
	if c.isStringSerialization() {
		c.jsonStrings.batchDeleteKeep(start, end)
		return
	}
	c.rowsKept += end - start
	for _, col := range c.typedColumns {
		col.batchDeleteKeep(start, end)
	}
	for _, col := range c.dynamicColumns {
		col.batchDeleteKeep(start, end)
	}
	if c.sharedData != nil {
		c.sharedData.batchDeleteKeep(start, end)
	}
}

func (c *JSON) endBatchDelete() {
	c.changed() // the function that chooses the rows may have validated them
	if c.isStringSerialization() {
		c.jsonStrings.endBatchDelete()
		return
	}
	for _, col := range c.typedColumns {
		col.endBatchDelete()
	}
	for _, col := range c.dynamicColumns {
		col.endBatchDelete()
	}
	if c.sharedData != nil {
		c.sharedData.endBatchDelete()
	}
	c.rows = c.rowsKept
}

// objectToJSON appends the row as JSON. The error is that of the first shared
// value that cannot be decoded, which is null in it.
func (c *JSON) objectToJSON(row int, ignoreDoubleQuotes bool, b []byte) ([]byte, error) {
	var root jsonNode
	var firstErr error
	n := c.sharedPathCount(row)
	keys := newJSONKeys(1)
	for i, path := range c.typedPaths {
		root.add(splitJSONPath(path), func(b []byte, onlyNull bool) ([]byte, bool) {
			if onlyNull {
				return b, isNilPointer(c.typedColumns[i].RowAny(row))
			}
			return c.typedColumns[i].ToJSON(row, ignoreDoubleQuotes, b), false
		})
	}
	for i, path := range c.dynamicPaths {
		if !c.dynamicColumns[i].RowIsNil(row) {
			root.add(splitJSONPath(path), func(b []byte, onlyNull bool) ([]byte, bool) {
				if onlyNull {
					return b, false
				}
				return c.dynamicColumns[i].ToJSON(row, ignoreDoubleQuotes, b), false
			})
		}
	}
	for path, data := range c.sharedPaths(row) {
		root.add(keys.split(path), func(b []byte, onlyNull bool) ([]byte, bool) {
			var v any
			var err error
			if onlyNull {
				v, err = decodeSharedKeys(data, newJSONKeys(n), c.zone.loc)
			} else {
				b, err = appendSharedKeys(data, newJSONKeys(n), c.zone.loc, ignoreDoubleQuotes, b)
			}
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("json: path %q: %w", path, err)
			}
			return b, v == nil || err != nil
		})
	}
	b = root.append(ignoreDoubleQuotes, b)
	return b, firstErr
}

// jsonWriter appends a value as JSON, or, for onlyNull, tells whether it is
// NULL, which matters when there are paths below it.
type jsonWriter func(b []byte, onlyNull bool) (out []byte, null bool)

// jsonNode is an object being written from its dot-separated paths, or a
// value in it when write is set. With both, as for a and a.b, see jsonRow.
type jsonNode struct {
	write    jsonWriter
	children map[string]*jsonNode
	keys     []string // in the order added
}

func (n *jsonNode) add(path []string, write jsonWriter) {
	for _, part := range path {
		child, ok := n.children[part]
		if !ok {
			child = &jsonNode{}
			if n.children == nil {
				n.children = make(map[string]*jsonNode)
			}
			n.children[part] = child
			n.keys = append(n.keys, part)
		}
		n = child
	}
	n.write = write
}

func (n *jsonNode) append(ignoreDoubleQuotes bool, b []byte) []byte {
	if n.write != nil && len(n.keys) == 0 {
		b, _ = n.write(b, false)
		return b
	}
	b = append(b, '{')
	start := len(b)
	field := func(key string) {
		if len(b) > start {
			b = append(b, ',')
		}
		b = helper.AppendJSONSting(b, ignoreDoubleQuotes, []byte(key))
		b = append(b, ':')
	}
	// below writes the paths under a value as dotted keys next to it.
	var below func(n *jsonNode, path string)
	below = func(n *jsonNode, path string) {
		for _, key := range n.keys {
			child, path := n.children[key], path+"."+key
			if child.write != nil {
				field(path)
				b, _ = child.write(b, false)
			}
			below(child, path)
		}
	}
	for _, key := range n.keys {
		child := n.children[key]
		if child.write != nil && len(child.keys) > 0 {
			if _, null := child.write(nil, true); !null {
				field(key)
				b, _ = child.write(b, false)
				below(child, key)
				continue
			}
		}
		field(key)
		b = child.append(ignoreDoubleQuotes, b)
	}
	return append(b, '}')
}

func (c *JSON) ToJSON(row int, ignoreDoubleQuotes bool, b []byte) []byte {
	if c.isStringSerialization() {
		// In string mode, the stored value is already raw JSON — output as-is
		return append(b, c.jsonStrings.Row(row)...)
	}
	if c.isObjectSerialization() {
		b, _ = c.objectToJSON(row, ignoreDoubleQuotes, b)
		return b
	}
	return append(b, 'n', 'u', 'l', 'l')
}

func (c *JSON) FullType() string {
	// With its typed paths: in a Dynamic, the type tells how to read the data.
	chType := string(helper.FilterSimpleAggregate(c.columnHeader.ChType))
	if chType == "" {
		chType = helper.JSONStr
	}
	if len(c.columnHeader.Name) == 0 {
		return chType
	}
	return string(c.columnHeader.Name) + " " + chType
}

func (c *JSON) Array() *Array[any] {
	return NewArray[any](c)
}

func (c *JSON) Elem(arrayLevel int, nullable bool) ColumnCore {
	if arrayLevel > 0 {
		return elemOfArray(c.Array(), arrayLevel-1)
	}
	return c
}

func (c *JSON) writeBinaryDataTo(w *readerwriter.Writer) {
	w.Uint8(uint8(helper.BinaryTypeIndexJSON))
}

func (c *JSON) canRefuse() bool {
	return true
}

func (c *JSON) tryAppend(v any) error {
	return c.AppendAny(v)
}

// isJSONObject reports whether value is one that a JSON takes as an object.
func isJSONObject(value any) bool {
	switch value.(type) {
	case *JSONValue, JSONValue, map[string]any:
		return true
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Pointer {
		rv = rv.Elem()
	}
	return rv.Kind() == reflect.Struct && !isWideNumber(rv.Type())
}

func (c *JSON) canAppend(value any) bool {
	if isJSONObject(value) {
		return !c.isStringSerialization() || c.jsonStrings.NumRow() == 0 // see ensureObjectMode
	}

	if c.serializationVersion == jsonUnsetSerializationVersion || c.rows == 0 ||
		c.serializationVersion == jsonStringSerializationVersion {
		return c.jsonStrings.canAppend(value)
	}
	return false
}

func (c *JSON) isStringSerialization() bool {
	return c.serializationVersion == jsonStringSerializationVersion || c.serializationVersion == jsonUnsetSerializationVersion
}

func (c *JSON) isObjectSerialization() bool {
	switch c.serializationVersion {
	case jsonObjectV1SerializationVersion, jsonObjectV2SerializationVersion:
		return true
	}
	return false
}
