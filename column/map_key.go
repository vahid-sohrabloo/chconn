package column

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
)

// mapEntry is an entry of a Map that is itself in the key of a Map.
type mapEntry = [2]any

// mapKey returns v, or for a value that Go cannot hash, or that is not equal to
// itself in another read, an array of the same values. See [MapBase.RowAny].
func mapKey(v any) any {
	t := reflect.TypeOf(v)
	if t == nil {
		return v
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Array, reflect.Struct:
		return hashableKey(v)
	}
	return v
}

func hashableKey(v any) any {
	val := reflect.ValueOf(v)
	switch val.Kind() {
	case reflect.Pointer:
		if val.IsNil() {
			return nil
		}
		return mapKey(val.Elem().Interface())
	case reflect.Map:
		return entriesKey(val)
	case reflect.Slice:
		return listKey(val)
	}
	if val.Comparable() {
		return v
	}
	if val.Kind() == reflect.Array {
		return itemsKey(val.Len(), val.Index)
	}
	for _, field := range val.Fields() {
		if !field.CanInterface() {
			return &v
		}
	}
	return itemsKey(val.NumField(), val.Field)
}

func listKey(val reflect.Value) any {
	elem := val.Type().Elem()
	if val.Len() == 0 {
		return reflect.Zero(reflect.ArrayOf(0, emptyKeyType(elem))).Interface()
	}
	switch {
	case elem == reflect.TypeFor[byte](): // a [N]byte is the value of a FixedString or a UUID
	case elem.Kind() != reflect.Interface && elem.Kind() != reflect.Pointer && elem.Comparable():
		key := reflect.New(reflect.ArrayOf(val.Len(), elem)).Elem()
		reflect.Copy(key, val)
		if key.Comparable() {
			return key.Interface()
		}
	}
	return itemsKey(val.Len(), val.Index)
}

// emptyKeyType is the type of the items in the key of an empty list of t, which
// is all that such a key keeps of its type.
func emptyKeyType(t reflect.Type) reflect.Type {
	switch {
	case t.Kind() == reflect.Slice:
		return reflect.ArrayOf(0, emptyKeyType(t.Elem()))
	case t.Comparable():
		return t
	}
	return reflect.TypeFor[any]()
}

func itemsKey(n int, item func(int) reflect.Value) any {
	key := reflect.New(reflect.ArrayOf(n, reflect.TypeFor[any]())).Elem()
	for i := range n {
		if k := mapKey(item(i).Interface()); k != nil {
			key.Index(i).Set(reflect.ValueOf(k))
		}
	}
	return key.Interface()
}

// entriesKey sorts the entries, as a Go map has no order.
func entriesKey(val reflect.Value) any {
	type sortedEntry struct {
		text  string
		entry mapEntry
	}
	entries := make([]sortedEntry, 0, val.Len())
	for iter := val.MapRange(); iter.Next(); {
		k := mapKey(iter.Key().Interface())
		entries = append(entries, sortedEntry{fmt.Sprintf("%#v", k), mapEntry{k, mapKey(iter.Value().Interface())}})
	}
	slices.SortFunc(entries, func(a, b sortedEntry) int { return cmp.Compare(a.text, b.text) })
	key := reflect.New(reflect.ArrayOf(len(entries), reflect.TypeFor[mapEntry]())).Elem()
	for i, e := range entries {
		key.Index(i).Set(reflect.ValueOf(e.entry))
	}
	return key.Interface()
}

// fromMapKey returns the value for col that mapKey made v of, and any other v as
// it is.
func fromMapKey(col ColumnCore, v any) any {
	if t := reflect.TypeOf(v); t == nil || t.Kind() != reflect.Array || t.Name() != "" {
		return v
	}
	val := reflect.ValueOf(v)
	switch c := col.(type) {
	case *Dynamic:
		return typedList(v)
	case *Variant:
		if c.canAppend(v) {
			return v
		}
		for _, member := range c.columns {
			if key := fromMapKey(member, v); member.canAppend(key) {
				return key
			}
		}
	case interface{ onlyColumn() ColumnCore }:
		return fromMapKey(c.onlyColumn(), v)
	case interface{ base() *MapBase }:
		if val.Type().Elem() != reflect.TypeFor[mapEntry]() {
			return v
		}
		m := make(map[any]any, val.Len())
		for i := range val.Len() {
			e := val.Index(i).Interface().(mapEntry)
			m[e[0]] = fromMapKey(c.base().valueColumn, e[1])
		}
		return m
	case interface{ elementColumns() []ColumnCore }:
		columns := c.elementColumns()
		if val.Len() != len(columns) {
			return v
		}
		list := make([]any, val.Len())
		for i := range list {
			list[i] = fromMapKey(columns[i], val.Index(i).Interface())
		}
		return list
	case interface{ itemColumn() ColumnCore }:
		if list, ok := sliceOfKey(val); ok {
			return list
		}
		list := make([]any, val.Len())
		for i := range list {
			list[i] = fromMapKey(c.itemColumn(), val.Index(i).Interface())
		}
		return list
	}
	return v
}

// takesListKeys reports whether a list can be a value of c.
func takesListKeys(c ColumnCore) bool {
	switch c := c.(type) {
	case *Dynamic:
		return true
	case *Variant:
		return slices.ContainsFunc(c.columns, takesListKeys)
	case interface{ onlyColumn() ColumnCore }:
		return takesListKeys(c.onlyColumn())
	case interface{ base() *MapBase }, interface{ elementColumns() []ColumnCore }, interface{ itemColumn() ColumnCore }:
		return true
	}
	return false
}

// sliceOfKey returns the list of a key that is empty or has no lists in it.
func sliceOfKey(key reflect.Value) (any, bool) {
	elem := key.Type().Elem()
	if key.Len() == 0 {
		return reflect.MakeSlice(reflect.SliceOf(emptyListType(elem)), 0, 0).Interface(), true
	}
	if elem.Kind() == reflect.Interface || elem.Kind() == reflect.Array && elem.Name() == "" {
		return nil, false
	}
	list := reflect.MakeSlice(reflect.SliceOf(elem), key.Len(), key.Len())
	reflect.Copy(list, key)
	return list.Interface(), true
}

// emptyListType returns the type that emptyKeyType made t of.
func emptyListType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Array && t.Name() == "" && t.Len() == 0 {
		return reflect.SliceOf(emptyListType(t.Elem()))
	}
	return t
}

// typedList returns the list of a key for a Dynamic, which knows a list by its Go
// type: items of one type are a list of lists, or of pointers, as listKey keeps
// the type of any other list.
func typedList(v any) any {
	val := reflect.ValueOf(v)
	if val.Kind() != reflect.Array || val.Type().Name() != "" || val.Len() != 0 && val.Type().Elem() == reflect.TypeFor[byte]() {
		return v
	}
	if list, ok := sliceOfKey(val); ok {
		return list
	}
	if val.Type().Elem().Kind() != reflect.Interface {
		list := reflect.MakeSlice(reflect.SliceOf(val.Type().Elem()), val.Len(), val.Len())
		reflect.Copy(list, val)
		return list.Interface()
	}
	var itemType reflect.Type
	items := make([]any, val.Len())
	for i := range items {
		items[i] = typedList(val.Index(i).Interface())
		t := reflect.TypeOf(items[i])
		if t == nil {
			continue
		}
		if itemType != nil && t != itemType {
			return v
		}
		itemType = t
	}
	if itemType == nil {
		return v
	}
	// Values are for listKey only in a list of pointers, or of bytes.
	isList := itemType.Kind() == reflect.Slice || itemType == reflect.TypeFor[byte]() && !slices.Contains(items, nil)
	if !isList {
		itemType = reflect.PointerTo(itemType)
	}
	list := reflect.MakeSlice(reflect.SliceOf(itemType), len(items), len(items))
	for i, item := range items {
		switch {
		case item == nil:
			if isList {
				return v
			}
		case isList:
			list.Index(i).Set(reflect.ValueOf(item))
		default:
			p := reflect.New(itemType.Elem())
			p.Elem().Set(reflect.ValueOf(item))
			list.Index(i).Set(p)
		}
	}
	return list.Interface()
}
