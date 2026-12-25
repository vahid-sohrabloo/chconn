package column

import (
	"fmt"
	"reflect"
)

// Map is a column of Map(K,V) ClickHouse data type
// Map in clickhouse actually is a array of pair(K,V)
type Map[K comparable, V any] struct {
	MapBase
	// keys and vals are keyColumn and valueColumn.
	keys innerColumn[K]
	vals innerColumn[V]
}

// NewMap create a new map column of Map(K,V) ClickHouse data type
func NewMap[K comparable, V any](
	keyColumn Column[K],
	valueColumn Column[V],
) *Map[K, V] {
	a := &Map[K, V]{
		keys: newInnerColumn(keyColumn),
		vals: newInnerColumn(valueColumn),
		MapBase: MapBase{
			keyColumn:     keyColumn,
			valueColumn:   valueColumn,
			offsetColumn:  New[uint64](),
			mapChconnType: "column.Map[" + reflect.TypeFor[K]().String() + ", " + reflect.TypeFor[V]().String() + "]",
		},
	}
	return a
}

// Data get all the data in current block as a slice.
func (c *Map[K, V]) Data() []map[K]V {
	values := make([]map[K]V, c.offsetColumn.numRow)
	offsets := c.Offsets()
	if len(offsets) == 0 {
		return values
	}
	keyColumnData := c.keys.col.Data()
	valueColumnData := c.vals.col.Data()
	var lastOffset uint64
	for i, offset := range offsets {
		val := make(map[K]V)
		for ki, key := range keyColumnData[lastOffset:offset] {
			val[hashable(key)] = valueColumnData[lastOffset:offset][ki]
		}
		values[i] = val
		lastOffset = offset
	}
	return values
}

func (c *Map[K, V]) Scan(row int, dest any) error {
	switch v := dest.(type) {
	case *map[K]V:
		*v = c.scanRow(row)
		return nil
	case *any:
		*v = c.scanRow(row)
		return nil
	default:
		return c.MapBase.Scan(row, dest)
	}
}

// scanRow is Row, with the zero value for a NULL.
func (c *Map[K, V]) scanRow(row int) map[K]V {
	if c.keys.nulls == nil && c.vals.nulls == nil || c.rowLen(row) == 0 {
		return c.Row(row)
	}
	val := make(map[K]V)
	start := c.rowStart(row)
	keyAt, valueAt := newScratch[K](c.keys.nulls), newScratch[V](c.vals.nulls)
	for i := start; i < start+c.rowLen(row); i++ {
		key := withoutNulls(c.keys.nulls, i, c.keys.col.Row(i), keyAt)
		val[hashable(key)] = withoutNulls(c.vals.nulls, i, c.vals.col.Row(i), valueAt)
	}
	return val
}

func (c *Map[K, V]) scanRowAny(row int) any {
	return c.scanRow(row)
}

// Read reads all the data in current block and append to the input.
func (c *Map[K, V]) Read(value []map[K]V) []map[K]V {
	return append(value, c.Data()...)
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *Map[K, V]) Row(row int) map[K]V {
	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	keyColumn := c.keys.col
	valueColumn := c.vals.col

	val := make(map[K]V)
	offset := c.offsetColumn.Row(row)
	for i := lastOffset; i < offset; i++ {
		val[hashable(keyColumn.Row(int(i)))] = valueColumn.Row(int(i))
	}
	return val
}

// RowAny return the value of given row.
// NOTE: Row number start from zero
func (c *Map[K, V]) RowAny(row int) any {
	return c.Row(row)
}

// hashable is mapKey when K is any or a struct with an any.
func hashable[K any](k K) K {
	if v, ok := any(&k).(*any); ok {
		*v = mapKey(*v)
	} else if reflect.TypeFor[K]().Kind() == reflect.Struct {
		return changeAnyFields(k, mapKey)
	}
	return k
}

// unhashed is fromMapKey when K is any or a struct with an any.
func unhashed[K any](k K) K {
	if v, ok := any(&k).(*any); ok {
		*v = fromKey(*v)
	} else if reflect.TypeFor[K]().Kind() == reflect.Struct {
		return changeAnyFields(k, fromKey)
	}
	return k
}

// changeAnyFields is a function of its own as k is on the heap here.
func changeAnyFields[K any](k K, change func(any) any) K {
	changeAny(reflect.ValueOf(&k).Elem(), change)
	return k
}

func changeAny(val reflect.Value, change func(any) any) {
	switch {
	case !val.CanSet():
	case val.Kind() == reflect.Struct:
		for _, field := range val.Fields() {
			changeAny(field, change)
		}
	case val.Kind() == reflect.Interface && val.NumMethod() == 0 && !val.IsNil():
		if v := change(val.Interface()); v != nil {
			val.Set(reflect.ValueOf(v))
		} else {
			val.SetZero()
		}
	}
}

// Append value for insert
func (c *Map[K, V]) Append(v map[K]V) {
	if c.canRefuse() {
		keepAppendErr(&c.column, c.tryAppend(v))
		return
	}
	c.AppendLen(len(v))
	for k, d := range v {
		c.keys.col.Append(unhashed(k))
		c.vals.col.Append(d)
	}
}

func (c *Map[K, V]) canAppend(value any) bool {
	switch value.(type) {
	case map[K]V:
		return true
	default:
		return c.MapBase.canAppend(value)
	}
}

func (c *Map[K, V]) tryAppend(v map[K]V) error {
	keyColumn, valueColumn := &c.keys, &c.vals
	start := c.keyColumn.NumRow()
	for k, d := range v {
		if err := keyColumn.tryAppend(unhashed(k)); err != nil {
			c.keyColumn.Remove(start)
			c.valueColumn.Remove(start)
			return fmt.Errorf("could not append key of type %T to key column: %w", k, err)
		}
		if err := valueColumn.tryAppend(d); err != nil {
			c.keyColumn.Remove(start)
			c.valueColumn.Remove(start)
			return fmt.Errorf("could not append value of type %T to value column: %w", d, err)
		}
	}
	c.AppendLen(len(v))
	return nil
}

func (c *Map[K, V]) AppendAny(value any) error {
	if v, ok := value.(map[K]V); ok {
		if c.canRefuse() {
			return c.tryAppend(v)
		}
		c.Append(v)
		return nil
	}
	return c.MapBase.AppendAny(value)
}

// AppendMulti value for insert
func (c *Map[K, V]) AppendMulti(val ...map[K]V) {
	if c.canRefuse() {
		for _, v := range val {
			keepAppendErr(&c.column, c.tryAppend(v))
		}
		return
	}
	for _, v := range val {
		c.AppendLen(len(v))
		for k, d := range v {
			c.keys.col.Append(unhashed(k))
			c.vals.col.Append(d)
		}
	}
}

// KeyColumn return the key column
func (c *Map[K, V]) KeyColumn() Column[K] {
	return c.keys.col
}

// ValueColumn return the value column
func (c *Map[K, V]) ValueColumn() Column[V] {
	return c.vals.col
}

// Array return a Array type for this column
func (c *Map[K, V]) Array[R interface{ *Array[map[K]V] }]() R {
	return R(NewArray[map[K]V](c))
}
