package column

import (
	"fmt"
	"reflect"
)

// Map is a column of Map(K,V) ClickHouse data type
// Map in clickhouse actually is a array of pair(K,V)
type Map[K comparable, V any] struct {
	MapBase
}

// NewMap create a new map column of Map(K,V) ClickHouse data type
func NewMap[K comparable, V any](
	keyColumn Column[K],
	valueColumn Column[V],
) *Map[K, V] {
	a := &Map[K, V]{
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
	keyColumnData := c.keyColumn.(Column[K]).Data()
	valueColumnData := c.valueColumn.(Column[V]).Data()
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
		*v = c.Row(row)
		return nil
	case *any:
		*v = c.Row(row)
		return nil
	default:
		return c.MapBase.Scan(row, dest)
	}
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
	keyColumn := c.keyColumn.(Column[K])
	valueColumn := c.valueColumn.(Column[V])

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
		c.keyColumn.(Column[K]).Append(unhashed(k))
		c.valueColumn.(Column[V]).Append(d)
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
	keyColumn, valueColumn := c.keyColumn.(Column[K]), c.valueColumn.(Column[V])
	start := keyColumn.NumRow()
	for k, d := range v {
		if err := tryAppend(keyColumn, unhashed(k)); err != nil {
			keyColumn.Remove(start)
			valueColumn.Remove(start)
			return fmt.Errorf("could not append key of type %T to key column: %w", k, err)
		}
		if err := tryAppend(valueColumn, d); err != nil {
			keyColumn.Remove(start)
			valueColumn.Remove(start)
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
			c.keyColumn.(Column[K]).Append(unhashed(k))
			c.valueColumn.(Column[V]).Append(d)
		}
	}
}

// KeyColumn return the key column
func (c *Map[K, V]) KeyColumn() Column[K] {
	return c.keyColumn.(Column[K])
}

// ValueColumn return the value column
func (c *Map[K, V]) ValueColumn() Column[V] {
	return c.valueColumn.(Column[V])
}

// Array return a Array type for this column
func (c *Map[K, V]) Array[R interface{ *Array[map[K]V] }]() R {
	return R(NewArray[map[K]V](c))
}
