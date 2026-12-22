package column

import (
	"reflect"
)

// MapNullable is a column of Map(K,V) ClickHouse data type where V is nullable.
// Map in clickhouse actually is a array of pair(K,V)
type MapNullable[K comparable, V any] struct {
	Map[K, V]
	valueColumn     NullableColumn[V]
	keyColumnData   []K
	valueColumnData []*V
}

// NewMapNullable create a new map column of Map(K,V) ClickHouse data type
func NewMapNullable[K comparable, V any](
	keyColumn Column[K],
	valueColumn NullableColumn[V],
) *MapNullable[K, V] {
	a := &MapNullable[K, V]{
		valueColumn: valueColumn,
		Map: Map[K, V]{
			MapBase: MapBase{
				keyColumn:     keyColumn,
				valueColumn:   valueColumn,
				offsetColumn:  New[uint64](),
				mapChconnType: "MapNullable[" + reflect.TypeFor[K]().String() + ", " + reflect.TypeFor[V]().String() + "]",
			},
		},
	}
	return a
}

// Data get all the data in current block as a slice.
func (c *MapNullable[T, V]) DataP() []map[T]*V {
	values := make([]map[T]*V, c.offsetColumn.numRow)
	var lastOffset uint64
	for i := 0; i < c.offsetColumn.numRow; i++ {
		val := make(map[T]*V)
		offset := c.offsetColumn.Row(i)
		for ki, key := range c.keyColumnData[lastOffset:offset] {
			v := c.valueColumnData[lastOffset:offset][ki]
			val[key] = v
		}
		values[i] = val
		lastOffset = c.offsetColumn.Row(i)
	}
	return values
}

// Read reads all the data in current block and append to column.
func (c *MapNullable[T, V]) ReadP(value []map[T]*V) []map[T]*V {
	return append(value, c.DataP()...)
}

// Row return the value of given row.
// NOTE: Row number start from zero
func (c *MapNullable[T, V]) RowP(row int) map[T]*V {
	var lastOffset uint64
	if row != 0 {
		lastOffset = c.offsetColumn.Row(row - 1)
	}
	val := make(map[T]*V)
	offset := c.offsetColumn.Row(row)
	for ki, key := range c.keyColumnData[lastOffset:offset] {
		v := c.valueColumnData[lastOffset:offset][ki]
		val[key] = v
	}
	return val
}

func (c *MapNullable[K, V]) AppendP(v map[K]*V) {
	c.AppendLen(len(v))
	for k, d := range v {
		c.keyColumn.(Column[K]).Append(k)
		c.valueColumn.AppendP(d)
	}
}

// ReadRaw read raw data from the reader. it runs automatically
func (c *MapNullable[K, V]) ReadRaw(num int) error {
	err := c.Map.ReadRaw(num)
	if err != nil {
		return err
	}

	c.cacheData()
	return nil
}

// cacheData keeps the keys and values DataP and RowP read.
func (c *MapNullable[K, V]) cacheData() {
	c.keyColumnData = c.keyColumn.(Column[K]).Data()
	c.valueColumnData = c.valueColumn.DataP()
}

// gather replaces the rows by the rows idx names, in order; -1 is an empty
// map.
func (c *MapNullable[K, V]) gather(idx []int) {
	c.Map.gather(idx)
	c.cacheData()
}

// ValueColumn return the value column
func (c *MapNullable[K, V]) ValueColumn() NullableColumn[V] {
	return c.valueColumn
}
