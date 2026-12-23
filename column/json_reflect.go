package column

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// structFieldInfo caches the mapping from struct fields to JSON dot-paths.
type structFieldInfo struct {
	// fields maps dot-path to struct field index chain
	fields map[string][]int
}

var structFieldCache sync.Map // map[reflect.Type]*structFieldInfo

func getStructFieldInfo(t reflect.Type) *structFieldInfo {
	if cached, ok := structFieldCache.Load(t); ok {
		return cached.(*structFieldInfo)
	}
	info := &structFieldInfo{
		fields: make(map[string][]int),
	}
	collectStructFields(t, nil, "", info.fields)
	structFieldCache.Store(t, info)
	return info
}

func collectStructFields(t reflect.Type, index []int, prefix string, out map[string][]int) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}

		name := f.Name
		if tag := f.Tag.Get("json"); tag != "" && tag != "-" {
			name = strings.Split(tag, ",")[0]
		}
		if tag := f.Tag.Get("db"); tag != "" && tag != "-" {
			name = strings.Split(tag, ",")[0]
		}

		fieldIndex := append(append([]int(nil), index...), i)
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}

		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			collectStructFields(f.Type, fieldIndex, prefix, out)
			continue
		}

		if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeFor[time.Time]() &&
			!reflect.PointerTo(f.Type).Implements(reflect.TypeFor[sql.Scanner]()) {
			collectStructFields(f.Type, fieldIndex, path, out)
			continue
		}

		out[path] = fieldIndex
	}
}

func structToJSONValue(rv reflect.Value) (*JSONValue, error) {
	if rv.Kind() == reflect.Pointer {
		rv = rv.Elem()
	}
	info := getStructFieldInfo(rv.Type())
	jv := NewJSONValue()
	for path, idx := range info.fields {
		fv := rv.FieldByIndex(idx)
		if fv.IsZero() {
			continue
		}
		if fv.Kind() == reflect.Pointer {
			if fv.IsNil() {
				continue
			}
			fv = fv.Elem()
		}
		val := fv.Interface()
		valuer, ok := val.(driver.Valuer)
		if !ok && fv.CanAddr() {
			// Value can be a method of the pointer.
			valuer, ok = reflect.TypeAssert[driver.Valuer](fv.Addr())
		}
		if ok && fv.Kind() == reflect.Struct {
			// Such as a sql.NullString.
			v, err := valuer.Value()
			if err != nil {
				return nil, fmt.Errorf("json: value of path %q: %w", path, err)
			}
			val = v
		}
		jv.SetValueAtPath(path, val)
	}
	return jv, nil
}

func (c *JSON) scanIntoStruct(row int, dest reflect.Value) error {
	if dest.Kind() == reflect.Pointer {
		if dest.IsNil() {
			dest.Set(reflect.New(dest.Type().Elem()))
		}
		dest = dest.Elem()
	}
	info := getStructFieldInfo(dest.Type())
	n := c.sharedPathCount(row)
	var scanned map[string]bool
	if n > 0 {
		scanned = make(map[string]bool, n)
	}
	for path, data := range c.sharedPaths(row) {
		idx, ok := info.fields[path]
		if !ok {
			continue
		}
		if err := scanShared(dest.FieldByIndex(idx), data, newJSONKeys(n), c.zone.loc); err != nil {
			return fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
		scanned[path] = true
	}

	for path, idx := range info.fields {
		col, colRow, found := c.findColumnForPath(row, path)
		fv := dest.FieldByIndex(idx)
		if !found {
			// The row has no value here. A Scanner is told, as it is of a NULL;
			// another field keeps what it had, as with encoding/json.
			if scanner, ok := reflect.TypeAssert[sql.Scanner](fv.Addr()); ok && !scanned[path] {
				if err := scanner.Scan(nil); err != nil {
					return fmt.Errorf("json: scan struct field %q: %w", path, err)
				}
			} else if fv.Kind() == reflect.Pointer && !scanned[path] && fv.Type().Implements(reflect.TypeFor[sql.Scanner]()) {
				fv.SetZero()
			}
			continue
		}
		if err := col.Scan(colRow, fv.Addr().Interface()); err != nil {
			return fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
	}
	return nil
}

func (c *JSON) scanIntoMap(row int, dest reflect.Value) error {
	if dest.IsNil() {
		dest.Set(reflect.MakeMap(dest.Type()))
	}
	obj, err := c.rowObject(row)
	if err != nil {
		return err
	}
	key, elem := dest.Type().Key(), dest.Type().Elem()
	if !reflect.TypeFor[string]().AssignableTo(key) {
		return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*map[string]any"}
	}
	vals := make(map[string]reflect.Value, len(obj))
	for k, v := range obj {
		val := reflect.Zero(elem)
		if v != nil {
			val = reflect.ValueOf(v)
			if !val.Type().AssignableTo(elem) {
				return fmt.Errorf("json: scan path %q: %w", k,
					ErrScanType{destType: "*" + elem.String(), columnType: "*" + val.Type().String()})
			}
		}
		vals[k] = val
	}
	for k, val := range vals {
		dest.SetMapIndex(reflect.ValueOf(k), val)
	}
	return nil
}

// findColumnForPath looks up a path in typed then dynamic columns,
// returning the column, the row within that column, and whether it was found.
func (c *JSON) findColumnForPath(row int, path string) (ColumnCore, int, bool) {
	if idx, ok := c.typedPathIndex[path]; ok {
		return c.typedColumns[idx], row, true
	}
	if idx, ok := c.dynamicPathIndex[path]; ok {
		col := c.dynamicColumns[idx]
		if col.RowIsNil(row) {
			return nil, 0, false
		}
		return col, row, true
	}
	return nil, 0, false
}

// scanShared sets dest to an encoded shared value.
func scanShared(dest reflect.Value, data []byte, keys *jsonKeys, zone *time.Location) error {
	r := newSharedReader(data, keys, zone)
	r.ticks = true
	v, err := r.decode()
	if err != nil {
		return err
	}
	return assignShared(dest, v)
}

// plainShared returns v without the sharedDateTime64 values in it.
func plainShared(v any) any {
	switch v := v.(type) {
	case sharedDateTime64:
		return v.time
	case []any:
		for i := range v {
			v[i] = plainShared(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = plainShared(v[k])
		}
	case map[any]any:
		out := make(map[any]any, len(v))
		for k, val := range v {
			out[plainShared(k)] = plainShared(val)
		}
		return out
	}
	return v
}

// assignShared sets dest to v, a decoded shared value: a scalar, an []any, a
// map[any]any or, for a JSON object, a map[string]any. NULL sets the zero value.
//
//nolint:gocyclo
func assignShared(dest reflect.Value, v any) error {
	if scanner, ok := reflect.TypeAssert[sql.Scanner](dest.Addr()); ok {
		return scanner.Scan(plainShared(v))
	}
	if v == nil {
		dest.SetZero()
		return nil
	}
	src := reflect.ValueOf(v)
	switch {
	case dest.Kind() == reflect.Pointer:
		dest.Set(reflect.New(dest.Type().Elem()))
		return assignShared(dest.Elem(), v)
	case dest.Kind() == reflect.Interface:
		src = reflect.ValueOf(plainShared(v))
	case dest.Kind() == reflect.Slice && src.Kind() == reflect.Slice:
		out := reflect.MakeSlice(dest.Type(), src.Len(), src.Len())
		for i := range src.Len() {
			if err := assignShared(out.Index(i), src.Index(i).Interface()); err != nil {
				return err
			}
		}
		dest.Set(out)
		return nil
	case dest.Kind() == reflect.Slice && dest.Type().Elem().Kind() == reflect.Uint8 && src.Kind() == reflect.String:
		dest.SetBytes([]byte(src.String()))
		return nil
	case dest.Kind() == reflect.Map && src.Kind() == reflect.Map:
		out := reflect.MakeMapWithSize(dest.Type(), src.Len())
		for it := src.MapRange(); it.Next(); {
			key, val := reflect.New(dest.Type().Key()).Elem(), reflect.New(dest.Type().Elem()).Elem()
			if err := assignShared(key, it.Key().Interface()); err != nil {
				return err
			}
			if err := assignShared(val, it.Value().Interface()); err != nil {
				return err
			}
			out.SetMapIndex(key, val)
		}
		dest.Set(out)
		return nil
	}
	switch v := v.(type) {
	case map[string]any:
		if dest.Kind() == reflect.Struct {
			return assignSharedObject(dest, v)
		}
	case sharedDateTime64:
		if d, ok := reflect.TypeAssert[*types.DateTime64](dest.Addr()); ok {
			*d = v.ticks
			return nil
		}
		return assignShared(dest, v.time)
	case time.Time:
		// The column types of dates, which a path of its own scans into.
		switch d := dest.Addr().Interface().(type) {
		case *types.Date:
			*d = types.TimeToDate(v)
			return nil
		case *types.Date32:
			*d = types.TimeToDate32(v)
			return nil
		case *types.DateTime:
			*d = types.TimeToDateTime(v)
			return nil
		}
	}
	if src.Type().AssignableTo(dest.Type()) {
		dest.Set(src)
		return nil
	}
	return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*" + src.Type().String()}
}

// assignSharedObject sets the fields of the struct dest that obj has.
func assignSharedObject(dest reflect.Value, obj map[string]any) error {
	for path, idx := range getStructFieldInfo(dest.Type()).fields {
		var v any = obj
		found := true
		for key := range strings.SplitSeq(path, ".") {
			m, ok := v.(map[string]any)
			if ok {
				v, ok = m[key]
			}
			if !ok {
				found = false
				break
			}
		}
		if !found {
			continue
		}
		if err := assignShared(dest.FieldByIndex(idx), v); err != nil {
			return fmt.Errorf("field %q: %w", path, err)
		}
	}
	return nil
}
