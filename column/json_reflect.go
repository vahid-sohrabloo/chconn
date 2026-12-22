package column

import (
	"database/sql"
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

		if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeFor[time.Time]() {
			collectStructFields(f.Type, fieldIndex, path, out)
			continue
		}

		out[path] = fieldIndex
	}
}

func structToJSONValue(rv reflect.Value) *JSONValue {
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
		jv.SetValueAtPath(path, fv.Interface())
	}
	return jv
}

func (c *JSON) scanIntoStruct(row int, dest reflect.Value) error {
	if dest.Kind() == reflect.Pointer {
		if dest.IsNil() {
			dest.Set(reflect.New(dest.Type().Elem()))
		}
		dest = dest.Elem()
	}
	info := getStructFieldInfo(dest.Type())
	for path, data := range c.sharedPaths(row) {
		idx, ok := info.fields[path]
		if !ok {
			continue
		}
		if err := scanShared(dest.FieldByIndex(idx), data); err != nil {
			return fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
	}

	for path, idx := range info.fields {
		col, colRow, found := c.findColumnForPath(row, path)
		if !found {
			continue
		}
		fv := dest.FieldByIndex(idx)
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
	for k, v := range obj {
		dest.SetMapIndex(reflect.ValueOf(k), reflect.ValueOf(v))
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
func scanShared(dest reflect.Value, data []byte) error {
	val, err := decodeSharedValue(data)
	if err != nil {
		return err
	}
	r := newSharedReader(data, nil)
	t, err := r.readType(1)
	if err != nil {
		return err
	}
	return assignShared(dest, val, t.dateTime64Precision())
}

// assignShared sets dest to v, a decoded shared value: a scalar, an []any, a
// map[any]any or, for a JSON object, a map[string]any. NULL sets the zero value.
// precision is that of a DateTime64.
//
//nolint:gocyclo
func assignShared(dest reflect.Value, v any, precision int) error {
	if scanner, ok := reflect.TypeAssert[sql.Scanner](dest.Addr()); ok {
		return scanner.Scan(v)
	}
	if v == nil {
		dest.SetZero()
		return nil
	}
	// The column types of dates, which a path of its own scans into.
	if tm, ok := v.(time.Time); ok {
		switch d := dest.Addr().Interface().(type) {
		case *types.Date:
			*d = types.TimeToDate(tm)
			return nil
		case *types.Date32:
			*d = types.TimeToDate32(tm)
			return nil
		case *types.DateTime:
			*d = types.TimeToDateTime(tm)
			return nil
		case *types.DateTime64:
			*d = types.TimeToDateTime64(tm, precision)
			return nil
		}
	}
	src := reflect.ValueOf(v)
	switch {
	case src.Type().AssignableTo(dest.Type()):
		dest.Set(src)
		return nil
	case dest.Kind() == reflect.Pointer:
		dest.Set(reflect.New(dest.Type().Elem()))
		return assignShared(dest.Elem(), v, precision)
	case dest.Kind() == reflect.Slice && src.Kind() == reflect.Slice:
		out := reflect.MakeSlice(dest.Type(), src.Len(), src.Len())
		for i := range src.Len() {
			if err := assignShared(out.Index(i), src.Index(i).Interface(), precision); err != nil {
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
			if err := assignShared(key, it.Key().Interface(), precision); err != nil {
				return err
			}
			if err := assignShared(val, it.Value().Interface(), precision); err != nil {
				return err
			}
			out.SetMapIndex(key, val)
		}
		dest.Set(out)
		return nil
	}
	return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*" + src.Type().String()}
}
