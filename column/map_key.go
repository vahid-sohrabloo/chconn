package column

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// mapEntry is an entry of a Map that is itself in the key of a Map.
type mapEntry = [2]any

var anyType = reflect.TypeFor[any]()

// mapKey returns v, or for a value that Go cannot hash, or that is not equal to
// itself in another read, an array of the same values. See [MapBase.RowAny].
//
// Values of two types never have the same key: fromMapKey needs the type.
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
	if val.Comparable() && (!canHoldPointer(val.Type()) || !hasPointer(val)) {
		return v
	}
	if val.Kind() == reflect.Array {
		return itemsKey(val.Len(), val.Index)
	}
	var fields []reflect.Value
	for f, field := range val.Fields() {
		if _, ok := elementName(&f); ok {
			fields = append(fields, field)
		}
	}
	if len(fields) == 0 {
		return &v
	}
	return itemsKey(len(fields), func(i int) reflect.Value { return fields[i] })
}

// pointerStructs has canHoldPointer of the struct types seen.
var pointerStructs sync.Map // reflect.Type -> bool

// canHoldPointer reports whether hasPointer can be true for a value of type t.
func canHoldPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface:
		return true
	case reflect.Array:
		return canHoldPointer(t.Elem())
	case reflect.Struct:
		if can, ok := pointerStructs.Load(t); ok {
			return can.(bool)
		}
		can := false
		for f := range t.Fields() {
			can = can || f.IsExported() && canHoldPointer(f.Type)
		}
		pointerStructs.Store(t, can)
		return can
	}
	return false
}

// hasPointer reports whether a struct or array has a pointer among its elements:
// another read of the same row has another pointer.
func hasPointer(val reflect.Value) bool {
	switch val.Kind() {
	case reflect.Pointer:
		return true
	case reflect.Interface:
		return !val.IsNil() && hasPointer(val.Elem())
	case reflect.Array:
		for i := range val.Len() {
			if hasPointer(val.Index(i)) {
				return true
			}
		}
	case reflect.Struct:
		for f, field := range val.Fields() {
			if _, ok := elementName(&f); ok && hasPointer(field) {
				return true
			}
		}
	}
	return false
}

// listKey returns an array of the items of a list, or for items that cannot be in
// a key as they are, an array of itemType.
func listKey(val reflect.Value) any {
	elem := val.Type().Elem()
	if elem.Kind() == reflect.Interface {
		return itemsKey(val.Len(), val.Index)
	}
	item := itemType(elem)
	if val.Len() == 0 {
		item = emptyItemType(elem)
	}
	key := reflect.New(reflect.ArrayOf(val.Len(), item)).Elem()
	if item == elem {
		reflect.Copy(key, val)
		if key.Comparable() && (!canHoldPointer(elem) || !hasPointer(key)) {
			return key.Interface()
		}
		key = reflect.New(reflect.ArrayOf(val.Len(), wrapped(anyType))).Elem()
	}
	for i := range val.Len() {
		from, to := val.Index(i), key.Index(i)
		switch {
		case elem.Kind() != reflect.Pointer:
			if k := mapKey(from.Interface()); k != nil {
				to.Field(0).Set(reflect.ValueOf(k))
			}
		case !from.IsNil():
			to.Field(0).Set(from.Elem())
			to.Field(1).SetBool(true)
		}
	}
	return key.Interface()
}

// itemType returns the type that an item of a list of elem has in a key:
//   - elem, if Go can hash it
//   - struct{V T; Valid bool} for a *T
//   - struct{V byte} for a byte, as a [N]byte is a FixedString or a UUID
//   - struct{V any} for a list, a Map or a struct with one of them
func itemType(elem reflect.Type) reflect.Type {
	switch {
	case elem.Kind() == reflect.Pointer && elem.Elem().Comparable():
		return reflect.StructOf([]reflect.StructField{
			{Name: "V", Type: elem.Elem()},
			{Name: "Valid", Type: reflect.TypeFor[bool]()},
		})
	case elem.Kind() == reflect.Uint8 && elem.Name() == "uint8":
		return wrapped(elem)
	case elem.Kind() != reflect.Pointer && elem.Comparable():
		return elem
	}
	return wrapped(anyType)
}

// emptyItemType is itemType for an empty list, whose type is only in that of its key.
func emptyItemType(elem reflect.Type) reflect.Type {
	if elem.Kind() == reflect.Slice {
		return wrapped(reflect.ArrayOf(0, emptyItemType(elem.Elem())))
	}
	item := itemType(elem)
	if item == wrapped(anyType) {
		return wrapped(reflect.PointerTo(elem)) // Go can hash a pointer to any type
	}
	return item
}

func wrapped(t reflect.Type) reflect.Type {
	return reflect.StructOf([]reflect.StructField{{Name: "V", Type: t}})
}

func itemsKey(n int, item func(int) reflect.Value) any {
	key := reflect.New(reflect.ArrayOf(n, anyType)).Elem()
	for i := range n {
		if k := mapKey(item(i).Interface()); k != nil {
			key.Index(i).Set(reflect.ValueOf(k))
		}
	}
	return key.Interface()
}

// entriesKey sorts the entries, as a Go map has no order. An empty map of a type
// that says more than map[any]any is a [0]struct{Map *map[K]V}.
func entriesKey(val reflect.Value) any {
	if val.Len() == 0 && val.Type() != reflect.TypeFor[map[any]any]() {
		item := reflect.StructOf([]reflect.StructField{{Name: emptyMapField, Type: reflect.PointerTo(val.Type())}})
		return reflect.Zero(reflect.ArrayOf(0, item)).Interface()
	}
	type sortedEntry struct {
		text  string
		entry mapEntry
	}
	entries := make([]sortedEntry, 0, val.Len())
	for iter := val.MapRange(); iter.Next(); {
		e := mapEntry{mapKey(iter.Key().Interface()), mapKey(iter.Value().Interface())}
		var text strings.Builder
		writeKeyText(&text, reflect.ValueOf(&e[0]).Elem())
		entries = append(entries, sortedEntry{text.String(), e})
	}
	slices.SortFunc(entries, func(a, b sortedEntry) int { return cmp.Compare(a.text, b.text) })
	key := reflect.New(reflect.ArrayOf(len(entries), reflect.TypeFor[mapEntry]())).Elem()
	for i, e := range entries {
		key.Index(i).Set(reflect.ValueOf(e.entry))
	}
	return key.Interface()
}

const emptyMapField = "Map"

// isEmptyMap reports whether t is the item of the key of an empty map.
func isEmptyMap(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.Name() == "" && t.NumField() == 1 && t.Field(0).Name == emptyMapField &&
		t.Field(0).Type.Kind() == reflect.Pointer && t.Field(0).Type.Elem().Kind() == reflect.Map
}

// writeKeyText writes a text that differs for keys that differ, also in type only.
func writeKeyText(b *strings.Builder, key reflect.Value) {
	switch key.Kind() {
	case reflect.Interface:
		if key.IsNil() {
			b.WriteString("nil,")
			return
		}
		b.WriteString(key.Elem().Type().String())
		b.WriteByte(':')
		writeKeyText(b, key.Elem())
	case reflect.Array:
		for i := range key.Len() {
			writeKeyText(b, key.Index(i))
		}
	case reflect.Struct:
		for _, field := range key.Fields() {
			writeKeyText(b, field)
		}
	default:
		fmt.Fprintf(b, "%#v,", key)
	}
}

// fromMapKey returns the value that mapKey made v of.
func fromMapKey(v any) any {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Struct || !hasAny(t) {
		return fromKey(v)
	}
	val := reflect.New(t).Elem()
	val.Set(reflect.ValueOf(v))
	changeAny(val, fromKey)
	return val.Interface()
}

// hasAny reports whether changeAny can find an any in a struct of type t.
func hasAny(t reflect.Type) bool {
	for field := range t.Fields() {
		if field.IsExported() && (field.Type == anyType || field.Type.Kind() == reflect.Struct && hasAny(field.Type)) {
			return true
		}
	}
	return false
}

func fromKey(v any) any {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Array || t.Name() != "" {
		return v
	}
	key := reflect.ValueOf(v)
	switch elem := t.Elem(); {
	case elem.Kind() == reflect.Uint8 && elem.Name() == "uint8":
		return v // a FixedString or a UUID
	case elem == reflect.TypeFor[mapEntry]():
		m := make(map[any]any, key.Len())
		for i := range key.Len() {
			e := key.Index(i).Interface().(mapEntry)
			m[e[0]] = fromKey(e[1]) // the inner Map takes its own keys back
		}
		return m
	case elem == anyType:
		list := make([]any, key.Len())
		for i := range list {
			list[i] = fromKey(key.Index(i).Interface())
		}
		return list
	case isWrapped(elem):
		return fromWrapped(key)
	case key.Len() == 0 && isEmptyMap(elem):
		return reflect.MakeMap(elem.Field(0).Type.Elem()).Interface()
	default:
		list := reflect.MakeSlice(reflect.SliceOf(elem), key.Len(), key.Len())
		reflect.Copy(list, key)
		return list.Interface()
	}
}

// isWrapped reports whether t is an itemType that is not the type of the item.
func isWrapped(t reflect.Type) bool {
	if t.Kind() != reflect.Struct || t.Name() != "" || t.NumField() == 0 || t.Field(0).Name != "V" {
		return false
	}
	return t.NumField() == 1 || isWrappedPointer(t)
}

func isWrappedPointer(t reflect.Type) bool {
	return t.NumField() == 2 && t.Field(1).Name == "Valid" && t.Field(1).Type.Kind() == reflect.Bool
}

func fromWrapped(key reflect.Value) any {
	elem := key.Type().Elem()
	itemType := elem.Field(0).Type
	if isWrappedPointer(elem) {
		list := reflect.MakeSlice(reflect.SliceOf(reflect.PointerTo(itemType)), key.Len(), key.Len())
		for i := range key.Len() {
			if item := key.Index(i); item.Field(1).Bool() {
				p := reflect.New(itemType)
				p.Elem().Set(item.Field(0))
				list.Index(i).Set(p)
			}
		}
		return list.Interface()
	}
	if key.Len() == 0 && itemType.Kind() == reflect.Pointer { // see emptyItemType
		return reflect.MakeSlice(reflect.SliceOf(itemType.Elem()), 0, 0).Interface()
	}
	items := make([]any, key.Len())
	for i := range items {
		items[i] = fromKey(key.Index(i).Field(0).Interface())
	}
	first := fromKey(reflect.Zero(itemType).Interface())
	if len(items) > 0 {
		first = items[0]
	}
	itemType = reflect.TypeOf(first)
	if itemType == nil || slices.ContainsFunc(items, func(item any) bool { return reflect.TypeOf(item) != itemType }) {
		return items
	}
	list := reflect.MakeSlice(reflect.SliceOf(itemType), len(items), len(items))
	for i, item := range items {
		list.Index(i).Set(reflect.ValueOf(item))
	}
	return list.Interface()
}

// takesLists reports whether a list can be a value of c.
func takesLists(c ColumnCore) bool {
	switch c := c.(type) {
	case *Dynamic:
		return true
	case *Variant:
		return slices.ContainsFunc(c.columns, takesLists)
	case interface{ Columns() []ColumnCore }, interface{ Offsets() []uint64 }: // a Tuple, an Array or a Map
		return true
	}
	return false
}
