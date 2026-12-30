package column

import (
	"database/sql"
	"fmt"
	"reflect"
)

// MapNullable is a column of Map(K,V) ClickHouse data type where V is nullable.
// Map in clickhouse actually is a array of pair(K,V)
type MapNullable[K comparable, V any] struct {
	Map[K, V]
	valueColumn NullableColumn[V]
}

// NewMapNullable create a new map column of Map(K,V) ClickHouse data type
func NewMapNullable[K comparable, V any](
	keyColumn Column[K],
	valueColumn NullableColumn[V],
) *MapNullable[K, V] {
	a := &MapNullable[K, V]{
		valueColumn: valueColumn,
		Map: Map[K, V]{
			keys: newInnerColumn(keyColumn),
			vals: newInnerColumn[V](valueColumn),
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
	if len(values) == 0 {
		return values
	}
	keyColumnData := c.keys.col.Data()
	valueColumnData := c.valueColumn.DataP()
	var lastOffset uint64
	for i := 0; i < c.offsetColumn.numRow; i++ {
		val := make(map[T]*V)
		offset := c.offsetColumn.Row(i)
		for ki, key := range keyColumnData[lastOffset:offset] {
			val[hashable(key)] = valueColumnData[lastOffset:offset][ki]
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
	keyColumn := c.keys.col
	val := make(map[T]*V)
	offset := c.offsetColumn.Row(row)
	for i := lastOffset; i < offset; i++ {
		val[hashable(keyColumn.Row(int(i)))] = c.valueColumn.RowP(int(i))
	}
	return val
}

// RowAny returns the row as RowP does: a NULL is a nil *V, and not the zero value.
func (c *MapNullable[K, V]) RowAny(row int) any {
	return c.RowP(row)
}

// Scan scans a row. An any gets a map[K]*V, as from RowAny.
func (c *MapNullable[K, V]) Scan(row int, dest any) error {
	switch d := dest.(type) {
	case *map[K]*V:
		*d = c.scanRowPAny(row).(map[K]*V)
		return nil
	case *any:
		*d = c.scanRowPAny(row)
		return nil
	case sql.Scanner:
		return d.Scan(c.scanRowPAny(row))
	}
	return c.Map.Scan(row, dest)
}

// scanRowPAny is RowP, with the zero value for a NULL inside a key.
func (c *MapNullable[K, V]) scanRowPAny(row int) any {
	if c.keys.nulls == nil || c.rowLen(row) == 0 {
		return c.RowP(row)
	}
	val := make(map[K]*V)
	start := c.rowStart(row)
	keyAt := newScratch[K](c.keys.nulls)
	for i := start; i < start+c.rowLen(row); i++ {
		key := withoutNulls(c.keys.nulls, i, c.keys.col.Row(i), keyAt)
		val[hashable(key)] = c.valueColumn.RowP(i)
	}
	return val
}

func (c *MapNullable[K, V]) AppendP(v map[K]*V) {
	if c.canRefuse() {
		keepAppendErr(&c.column, c.tryAppendP(v))
		return
	}
	c.AppendLen(len(v))
	for k, d := range v {
		c.keys.col.Append(unhashed(k))
		c.valueColumn.AppendP(d)
	}
}

// tryAppendP appends a row, or nothing if a column refuses a key or value.
func (c *MapNullable[K, V]) tryAppendP(v map[K]*V) error {
	keyColumn := &c.keys
	start := c.keyColumn.NumRow()
	for k, d := range v {
		err := keyColumn.tryAppend(unhashed(k))
		if err == nil {
			err = tryCustom(c.valueColumn, 1, func() error {
				c.valueColumn.AppendP(d)
				return nil
			})
		}
		if err != nil {
			c.keyColumn.Remove(start)
			c.valueColumn.Remove(start)
			return fmt.Errorf("could not append the entry of key %v: %w", k, err)
		}
	}
	c.AppendLen(len(v))
	return nil
}

func (c *MapNullable[K, V]) AppendAny(value any) error {
	if v, ok := value.(map[K]*V); ok {
		return c.tryAppendP(v)
	}
	return c.Map.AppendAny(value)
}

// ValueColumn return the value column
func (c *MapNullable[K, V]) ValueColumn() NullableColumn[V] {
	return c.valueColumn
}
