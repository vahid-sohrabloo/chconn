package column

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chconn-drivers/chconn/v4/internal/helper"
	"github.com/chconn-drivers/chconn/v4/types"
)

// structFieldInfo caches the mapping from struct fields to JSON dot-paths.
type structFieldInfo struct {
	// fields maps dot-path to struct field index chain
	fields map[string][]int
	// objects maps dot-path to index chain for the structs that hold fields.
	objects map[string][]int
	// fieldList and objectList are fields and objects, sorted by path.
	fieldList, objectList []structField
}

// structField is a field of a struct, and what its type says of it.
type structField struct {
	path  string
	index []int
	// valuer is set for a struct, or a pointer to one, that can be a driver.Valuer.
	valuer bool
	// object is set when flattenObject can find an object in the field.
	object bool
	// below is set when scanBelow fills the field.
	below bool
	// omitEmpty and omitZero are the options of its json tag.
	omitEmpty, omitZero bool
}

// structFieldList returns fields, the fields of t, sorted by path.
func structFieldList(t reflect.Type, fields map[string][]int) []structField {
	list := make([]structField, 0, len(fields))
	for _, path := range slices.Sorted(maps.Keys(fields)) {
		of := t.FieldByIndex(fields[path])
		field := of.Type
		_, options, _ := strings.Cut(of.Tag.Get("json"), ",")
		options = "," + options + ","
		list = append(list, structField{
			path:      path,
			index:     fields[path],
			valuer:    canBeValuer(field),
			object:    canHoldObject(field),
			below:     holdsBelow(field),
			omitEmpty: strings.Contains(options, ",omitempty,"),
			omitZero:  strings.Contains(options, ",omitzero,"),
		})
	}
	return list
}

// canBeValuer reports whether t is a struct, or a pointer to one, and it or a
// pointer to it is a driver.Valuer.
func canBeValuer(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.Kind() == reflect.Struct && reflect.PointerTo(t).Implements(reflect.TypeFor[driver.Valuer]())
}

// valuerOf returns the driver.Valuer that fv, the struct in the field, is, or nil.
func (f *structField) valuerOf(fv reflect.Value) driver.Valuer {
	if !f.valuer {
		return nil
	}
	valuer, ok := reflect.TypeAssert[driver.Valuer](fv)
	if !ok && fv.CanAddr() {
		// Value can be a method of the pointer.
		valuer, _ = reflect.TypeAssert[driver.Valuer](fv.Addr())
	}
	return valuer
}

// omits reports whether the tag of the field leaves out its value fv, as in
// encoding/json.
func (f *structField) omits(fv reflect.Value) bool {
	if f.omitEmpty {
		switch fv.Kind() {
		case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
			if fv.Len() == 0 {
				return true
			}
		case reflect.Struct:
		default:
			if fv.IsZero() {
				return true
			}
		}
	}
	return f.omitZero && isZeroValue(fv)
}

// isZeroValue reports whether fv is a zero value, which its IsZero method tells if it
// has one.
func isZeroValue(fv reflect.Value) bool {
	type isZeroer interface{ IsZero() bool }
	k, zeroer := fv.Kind(), reflect.TypeFor[isZeroer]()
	if (k == reflect.Pointer || k == reflect.Interface) && fv.IsNil() {
		return true
	}
	if fv.Type().Implements(zeroer) {
		if k == reflect.Interface && fv.Elem().Kind() == reflect.Pointer && fv.Elem().IsNil() {
			return true // as in encoding/json, as the method can be that of the value
		}
		return fv.Interface().(isZeroer).IsZero()
	}
	if k != reflect.Interface && reflect.PointerTo(fv.Type()).Implements(zeroer) {
		p := reflect.New(fv.Type())
		p.Elem().Set(fv)
		return p.Interface().(isZeroer).IsZero()
	}
	return fv.IsZero()
}

// canHoldObject reports whether a value of type t can be or point to an object.
func canHoldObject(t reflect.Type) bool {
	t = pointedType(t)
	return t.Kind() == reflect.Interface || t.Kind() == reflect.Map && t.Key().Kind() == reflect.String || isObjectType(t)
}

// inObject reports whether a field is in one of the structs objects.
func inObject(objects [][]int, field []int) bool {
	return slices.ContainsFunc(objects, func(object []int) bool {
		return len(field) > len(object) && slices.Equal(field[:len(object)], object)
	})
}

var jsonValueType = reflect.TypeFor[JSONValue]()

var structFieldCache sync.Map // map[reflect.Type]*structFieldInfo

func getStructFieldInfo(t reflect.Type) *structFieldInfo {
	if cached, ok := structFieldCache.Load(t); ok {
		return cached.(*structFieldInfo)
	}
	info := &structFieldInfo{
		fields:  make(map[string][]int),
		objects: make(map[string][]int),
	}
	collectStructFields(t, nil, "", false, info)
	info.fieldList = structFieldList(t, info.fields)
	info.objectList = structFieldList(t, info.objects)
	structFieldCache.Store(t, info)
	return info
}

// takePath reports whether a field at depth has the path: not when an outer struct has
// a field of that name, nor when hidden, below an embedded struct that is not exported,
// and another one has it. It removes the one of a deeper struct, with its own fields.
func (out *structFieldInfo) takePath(path string, depth int, hidden bool) bool {
	both := [2]map[string][]int{out.fields, out.objects}
	for _, taken := range both {
		if index, ok := taken[path]; ok && (len(index) < depth || hidden && len(index) == depth) {
			return false
		}
	}
	for _, taken := range both {
		index, ok := taken[path]
		if !ok || len(index) == depth {
			continue
		}
		for _, of := range both {
			maps.DeleteFunc(of, func(_ string, field []int) bool {
				return len(field) >= len(index) && slices.Equal(field[:len(index)], index)
			})
		}
	}
	return true
}

func collectStructFields(t reflect.Type, index []int, prefix string, hidden bool, out *structFieldInfo) {
	// The fields of t itself come first, as they count over those of an embedded struct.
	collectFieldsOf(t, index, prefix, hidden, isPlainField, out)
	collectFieldsOf(t, index, prefix, hidden, isEmbeddedStruct, out)
	collectFieldsOf(t, index, prefix, true, isHiddenStruct, out)
}

func isPlainField(f *reflect.StructField) bool {
	return f.IsExported() && !isEmbedded(f)
}

func isEmbeddedStruct(f *reflect.StructField) bool {
	return f.IsExported() && isEmbedded(f)
}

// isHiddenStruct reports whether f is an embedded struct of a type that is not exported.
func isHiddenStruct(f *reflect.StructField) bool {
	return !f.IsExported() && isEmbedded(f)
}

func isEmbedded(f *reflect.StructField) bool {
	return f.Anonymous && f.Type.Kind() == reflect.Struct && f.Type != jsonValueType && f.Type != scaledDecimalType
}

// collectFieldsOf adds the fields of t that want takes.
func collectFieldsOf(
	t reflect.Type, index []int, prefix string, hidden bool, want func(*reflect.StructField) bool, out *structFieldInfo,
) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !want(&f) {
			continue
		}

		jsonTag, dbTag := f.Tag.Get("json"), f.Tag.Get("db")
		if jsonTag == "-" || dbTag == "-" {
			continue
		}
		name := f.Name
		for _, tag := range []string{jsonTag, dbTag} {
			if tagName, _, _ := strings.Cut(tag, ","); tagName != "" {
				name = tagName
			}
		}

		fieldIndex := append(append([]int(nil), index...), i)
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}

		embedded := isEmbedded(&f)
		if !embedded && !out.takePath(path, len(fieldIndex), hidden) {
			continue
		}

		if f.Type == jsonValueType { // its paths are not fields
			out.fields[path] = fieldIndex
			continue
		}

		if embedded {
			collectStructFields(f.Type, fieldIndex, prefix, hidden, out)
			continue
		}

		if isObjectType(f.Type) {
			out.objects[path] = fieldIndex
			collectStructFields(f.Type, fieldIndex, path, hidden, out)
			continue
		}

		out.fields[path] = fieldIndex
	}
}

// isObjectType reports whether the fields of t are paths of their own.
func isObjectType(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t != reflect.TypeFor[time.Time]() && !isNumber(t) &&
		!reflect.PointerTo(t).Implements(reflect.TypeFor[sql.Scanner]())
}

// hasOwnValue reports whether t says itself what its value is.
func hasOwnValue(t reflect.Type) bool {
	p := reflect.PointerTo(t)
	return t != jsonValueType && (p.Implements(reflect.TypeFor[driver.Valuer]()) ||
		p.Implements(reflect.TypeFor[json.Marshaler]()) || p.Implements(reflect.TypeFor[encoding.TextMarshaler]()))
}

// hasOwnMethods reports whether t says itself what its value is, or how to read it.
func hasOwnMethods(t reflect.Type) bool {
	return hasOwnValue(t) || reflect.PointerTo(t).Implements(reflect.TypeFor[sql.Scanner]())
}

// isOnlyObject reports whether t, for which isObjectType is true, is nothing but an
// object, as are the structs in it. One such as big.Int shows no field.
func isOnlyObject(t reflect.Type) bool {
	switch {
	case t == jsonValueType:
		return true
	case isOneValue(t):
		return false
	case t.NumField() == 0:
		return true
	}
	info := getStructFieldInfo(t)
	for _, index := range info.objects {
		if isOneValue(t.FieldByIndex(index).Type) {
			return false
		}
	}
	return len(info.fields)+len(info.objects) > 0
}

// isOneValue reports whether the struct t is one value, whatever fields it has.
func isOneValue(t reflect.Type) bool {
	return hasOwnValue(t) || isNumber(t) || isTupleN(t) && isTypesTuple(t)
}

// isNumber reports whether t is a struct that is one number.
func isNumber(t reflect.Type) bool {
	return isWideNumber(t) || t == scaledDecimalType
}

// isWideNumber reports whether t is a number of 128 or 256 bits.
func isWideNumber(t reflect.Type) bool {
	switch t {
	case reflect.TypeFor[types.Int128](), reflect.TypeFor[types.Uint128](),
		reflect.TypeFor[types.Int256](), reflect.TypeFor[types.Uint256](),
		reflect.TypeFor[types.Decimal128](), reflect.TypeFor[types.Decimal256]():
		return true
	}
	return false
}

func (c *JSON) structToJSONValue(rv reflect.Value) (*JSONValue, error) {
	if rv.Kind() == reflect.Pointer {
		rv = rv.Elem()
	}
	jv := NewJSONValue()
	if err := c.flattenStruct(rv, jv.valuesByPath, "", 1); err != nil {
		return nil, err
	}
	return jv, nil
}

// isNoValue reports whether fv, the zero value of a field, is no value of path. A
// nil slice or map is an empty one where the path takes no NULL, as the server
// makes it of a null. A path without a type takes a bool, a number and a string.
func (c *JSON) isNoValue(fv reflect.Value, path string) bool {
	i, typed := c.typedPathIndex[path]
	switch fv.Kind() {
	case reflect.Pointer, reflect.Interface:
		return true
	case reflect.Slice, reflect.Map:
		return !typed || c.typedColumns[i].canAppend(nil)
	}
	return !typed && storedType(fv.Type()) == nil
}

// takesZero reports whether the path has val, the zero value of a field. One that
// its column does not have is no value, nor is one that already has a value in out.
func (c *JSON) takesZero(out map[string]any, path string, val any) bool {
	i, typed := c.typedPathIndex[path]
	if !typed {
		_, has := out[path]
		return !has && hasDynamicColumn(storedValue(val))
	}
	col := c.typedColumns[i]
	if val == nil || reflect.TypeOf(val) == scaledDecimalType { // nil is that of a driver.Valuer
		return true
	}
	switch reflect.TypeOf(val).Kind() {
	case reflect.Int8, reflect.Int16:
		if !enumTakesZero(col, val) {
			return false
		}
	}
	if !col.canAppend(nil) {
		return true
	}
	if _, ok := val.(time.Time); ok {
		return false
	}
	val = storedValue(val)
	if _, ok := col.(*Dynamic); ok {
		return hasDynamicColumn(val)
	}
	if _, ok := fixedStringSize(col, val); ok {
		return true
	}
	if f, ok := col.(interface{ fixedSize() int }); ok && f.fixedSize() > 0 {
		if _, ok := stringLen(val); ok {
			return false // too long
		}
	}
	// AppendAny takes more, such as a time.Duration for an Int64.
	n := col.NumRow()
	if col.AppendAny(val) != nil {
		return false
	}
	col.Remove(n)
	return true
}

// enumTakesZero is false when AppendAny of val, a zero, is for an Enum without 0.
func enumTakesZero(col ColumnCore, val any) bool {
	if variant, ok := col.(*Variant); ok {
		if col = variant.memberFor(val); col == nil {
			return true
		}
	}
	chType := col.Type()
	if !bytes.Contains(chType, []byte("Enum")) {
		return true
	}
	for number := range enumNumbers(chType) {
		if number == 0 {
			return true
		}
	}
	return false
}

// enumNumbers yields the numbers of an Enum type, whose names can have any text.
func enumNumbers(chType []byte) iter.Seq[int16] {
	return func(yield func(int16) bool) {
		for {
			_, rest, ok := bytes.Cut(chType, []byte("'"))
			if !ok {
				return
			}
			end := 0
			for end < len(rest) && rest[end] != '\'' {
				if rest[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(rest) {
				return
			}
			chType = rest[end+1:]
			number := bytes.Trim(chType[:max(bytes.IndexAny(chType, ",)"), 0)], " =\t\n\v\f\r")
			if n, err := strconv.ParseInt(string(number), 10, 16); err == nil && !yield(int16(n)) {
				return
			}
		}
	}
}

// hasDynamicColumn reports whether a Dynamic column takes val.
func hasDynamicColumn(val any) bool {
	switch val.(type) {
	case nil, string:
		return val != nil
	}
	t := reflect.TypeOf(val)
	return t.Kind() != reflect.Int && t.Kind() != reflect.Uint && storedType(t) != nil
}

func prefixed(prefix, name string) string {
	if prefix == "" { // the most common, and quicker so
		return name
	}
	return prefix + name
}

// flattenTypedObjects adds the values of the typed paths that a struct in rv is
// at. It returns the index chains of the structs that are such a value.
func (c *JSON) flattenTypedObjects(
	rv reflect.Value, info *structFieldInfo, omitted [][]int, out map[string]any, prefix string,
) (whole [][]int, err error) {
	if len(c.typedPaths) == 0 {
		return nil, nil
	}
	for i := range info.objectList {
		o := &info.objectList[i]
		if _, ok := c.typedPathIndex[prefix+o.path]; !ok {
			continue
		}
		path := prefixed(prefix, o.path)
		if inOrIs(omitted, o.index) {
			continue
		}
		object := rv.FieldByIndex(o.index)
		if object.CanAddr() {
			object = object.Addr() // Value can be a method of a field's pointer
		}
		own, isWhole := c.objectAt(path, object.Interface())
		if own != nil {
			if err := setJSONPath(out, path, own); err != nil {
				return nil, err
			}
		}
		if isWhole {
			whole = append(whole, o.index)
		}
	}
	return whole, nil
}

// omittedObjects returns the index chains of the structs in rv that omitzero leaves out,
// without those in another one.
func (info *structFieldInfo) omittedObjects(rv reflect.Value) (omitted [][]int) {
	for i := range info.objectList { // a struct is before those in it
		o := &info.objectList[i]
		if o.omitZero && !inObject(omitted, o.index) && isZeroValue(rv.FieldByIndex(o.index)) {
			omitted = append(omitted, o.index)
		}
	}
	return omitted
}

// inOrIs reports whether index is one of the structs objects, or in one.
func inOrIs(objects [][]int, index []int) bool {
	return slices.ContainsFunc(objects, func(object []int) bool {
		return len(index) >= len(object) && slices.Equal(index[:len(object)], object)
	})
}

// addOmitted gives the typed paths that need a value, and that are in what is left out of
// rv, the zero of the type that rv has for them.
func (c *JSON) addOmitted(rv reflect.Value, left [][]int, out map[string]any, prefix string) {
	start, end := c.typedWith(prefix)
	for i, path := range c.typedPaths[start:end] {
		if _, has := out[path]; has || c.typedColumns[start+i].canAppend(nil) {
			continue
		}
		if zero := zeroAt(rv, left, path[len(prefix):]); zero != nil {
			out[path] = zero
		}
	}
}

// zeroAt returns the zero of the type that the struct rv has at path, or nil when that is
// not left out. It calls no
// method of the values in rv.
func zeroAt(rv reflect.Value, left [][]int, path string) any {
	t := rv.Type()
	for below := false; ; below = true {
		info := getStructFieldInfo(t)
		index, ok := info.fields[path]
		if !ok {
			index, ok = info.objects[path]
		}
		if ok {
			if !below && !inOrIs(left, index) {
				return nil
			}
			field := t.FieldByIndex(index).Type
			if field.Kind() == reflect.Interface {
				if below || rv.FieldByIndex(index).IsNil() {
					return nil
				}
				field = rv.FieldByIndex(index).Elem().Type()
			}
			return zeroOf(field)
		}
		// Below a pointer to a struct.
		at := slices.IndexFunc(info.fieldList, func(f structField) bool {
			return len(path) > len(f.path) && path[len(f.path)] == '.' && path[:len(f.path)] == f.path &&
				isObjectType(pointedType(t.FieldByIndex(f.index).Type))
		})
		if at < 0 || !below && !inOrIs(left, info.fieldList[at].index) {
			return nil
		}
		f := &info.fieldList[at]
		t, path = pointedType(t.FieldByIndex(f.index).Type), path[len(f.path)+1:]
	}
}

// zeroOf returns the zero of t, or of what it points to, as a value that is not nil.
func zeroOf(t reflect.Type) any {
	switch t = pointedType(t); {
	case t.Kind() == reflect.Map:
		return reflect.MakeMap(t).Interface()
	case t.Kind() == reflect.Slice:
		return reflect.MakeSlice(t, 0, 0).Interface()
	case isObjectType(t):
		return reflect.New(t).Interface()
	}
	return reflect.Zero(t).Interface()
}

// pointedType returns the type that t points to, or t.
func pointedType(t reflect.Type) reflect.Type {
	for n := 0; t.Kind() == reflect.Pointer && n < maxJSONPathDepth; n++ { // a pointer can point to itself
		t = t.Elem()
	}
	return t
}

// flattenStruct is flattenBelow for a struct.
func (c *JSON) flattenStruct(rv reflect.Value, out map[string]any, prefix string, depth int) error {
	info := getStructFieldInfo(rv.Type())
	omitted := info.omittedObjects(rv)
	whole, err := c.flattenTypedObjects(rv, info, omitted, out, prefix)
	if err != nil {
		return err
	}
	left := omitted // and the fields that are left out
	for i := range info.fieldList {
		f := &info.fieldList[i]
		if inObject(whole, f.index) || inObject(omitted, f.index) {
			continue
		}
		fv := rv.FieldByIndex(f.index)
		path := prefixed(prefix, f.path)
		zero := fv.IsZero()
		if f.omits(fv) {
			if len(c.typedPaths) > 0 {
				left = append(left, f.index)
			}
			continue
		}
		if zero && c.isNoValue(fv, path) {
			continue
		}
		val, split, err := c.fieldValue(f, fv, out, path, depth)
		if err != nil {
			return err
		}
		if split || zero && !c.takesZero(out, path, val) {
			continue
		}
		if err := setJSONPath(out, path, val); err != nil {
			return err
		}
	}
	if len(left) > 0 && len(c.typedPaths) > 0 {
		c.addOmitted(rv, left, out, prefix)
	}
	return nil
}

// fieldValue returns the value of a field for path. With split it is an object whose
// paths were added to out.
func (c *JSON) fieldValue(
	f *structField, fv reflect.Value, out map[string]any, path string, depth int,
) (val any, split bool, err error) {
	if fv.Kind() == reflect.Pointer {
		fv = fv.Elem()
	}
	if valuer := f.valuerOf(fv); valuer != nil { // such as a sql.NullString
		if val, err = valuer.Value(); err != nil {
			return nil, false, fmt.Errorf("json: value of path %q: %w", path, err)
		}
		return val, false, nil
	}
	if !f.object {
		return fv.Interface(), false, nil
	}
	if split, err = c.flattenObject(fv, out, path, depth); split || err != nil {
		return nil, split, err
	}
	return c.addressed(fv, path), false, nil
}

// addressed returns the value of fv for path. A struct at a typed path is a pointer
// to it, as Value can be a method of a field's pointer.
func (c *JSON) addressed(fv reflect.Value, path string) any {
	if _, typed := c.typedPathIndex[path]; typed && fv.CanAddr() && isObjectType(fv.Type()) {
		return fv.Addr().Interface()
	}
	return fv.Interface()
}

// hasOwnPaths reports whether an object of type t at path is flattened: when path has
// no type of its own, or has typed paths below it.
func (c *JSON) hasOwnPaths(t reflect.Type, path string) bool {
	isMap := t.Kind() == reflect.Map && t.Key().Kind() == reflect.String
	if !isMap && !isObjectType(t) || isMap && hasOwnValue(t) {
		return false
	}
	_, typed := c.typedPathIndex[path]
	switch {
	case !c.typedBelow(path):
		return !typed && (isMap || isOnlyObject(t))
	case typed && isMap:
		return t == reflect.TypeFor[map[string]any]() // another is the value of path
	}
	return true
}

// flattenObject adds the paths of v when it hasOwnPaths. It returns false for
// another value, which is that of path.
func (c *JSON) flattenObject(v reflect.Value, out map[string]any, path string, depth int) (bool, error) {
	for n := 0; v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface; n++ {
		if v.IsNil() || n == maxJSONPathDepth { // a pointer can point to itself
			return false, nil
		}
		v = v.Elem()
	}
	if !c.hasOwnPaths(v.Type(), path) {
		return false, nil
	}
	object := v.Interface()
	if _, ok := object.(driver.Valuer); ok {
		return false, nil
	}
	if own, _ := c.objectAt(path, object); own != nil {
		if err := setJSONPath(out, path, own); err != nil {
			return true, err
		}
	}
	switch object := object.(type) {
	case map[string]any:
		return true, c.flattenBelow(object, out, path, depth+1)
	case JSONValue:
		return true, c.flattenBelow(object.valuesByPath, out, path, depth+1)
	}
	if v.Kind() == reflect.Map {
		object := make(map[string]any, v.Len())
		for it := v.MapRange(); it.Next(); {
			object[it.Key().String()] = it.Value().Interface()
		}
		return true, c.flattenBelow(object, out, path, depth+1)
	}
	if depth >= maxJSONPathDepth { // a pointer can lead back to its struct
		return true, errJSONTooDeep(maxJSONPathDepth)
	}
	return true, c.flattenStruct(v, out, path+".", depth+1)
}

// setJSONPath sets the value of a path, which has none yet.
func setJSONPath(out map[string]any, path string, v any) error {
	n := len(out)
	out[path] = v
	if len(out) == n {
		return errPathTwice(path)
	}
	return nil
}

func errPathTwice(path string) error {
	//nolint:err113
	return fmt.Errorf("json: path %q is given twice", path)
}

// scanIntoStruct fills the struct dest from the paths of the row that start with
// prefix. With add, dest has values of this row, which stay when the row has no
// path for them.
func (c *JSON) scanIntoStruct(row int, dest reflect.Value, prefix string, add bool) error {
	if dest.Kind() == reflect.Pointer {
		if dest.IsNil() {
			dest.Set(reflect.New(dest.Type().Elem()))
		}
		dest = dest.Elem()
	}
	info := getStructFieldInfo(dest.Type())
	objects, whole, err := c.scanTypedObjects(row, info, dest, prefix)
	if err != nil {
		return err
	}
	scanned, err := c.scanSharedPaths(row, info, dest, prefix, whole)
	if err != nil {
		return err
	}

	for i := range info.fieldList {
		f := &info.fieldList[i]
		if len(whole) > 0 && inObject(whole, f.index) {
			continue
		}
		path := prefixed(prefix, f.path)
		col, colRow, found := c.findColumnForPath(row, path)
		fv := dest.FieldByIndex(f.index)
		hasValue := found || add || scanned[path] || inObject(objects, f.index)
		switch {
		case found && f.below && c.isNullParent(col, colRow, fv, path):
			fv.SetZero() // only the paths below can have values
		case found:
			err = scanField(col, colRow, fv)
		case !hasValue:
			err = scanNoValue(fv)
		}
		if err != nil {
			return fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
		if f.below && !isWholeNumber(col, colRow, fv, scanned[path]) {
			if err := c.scanBelow(row, fv, path, hasValue); err != nil {
				return err
			}
		}
	}
	return nil
}

// scanSharedPaths fills the fields that have a value in the shared data, but not
// those in a whole object, and returns their paths.
func (c *JSON) scanSharedPaths(
	row int, info *structFieldInfo, dest reflect.Value, prefix string, whole [][]int,
) (scanned map[string]bool, err error) {
	n := c.sharedPathCount(row)
	if n == 0 {
		return nil, nil
	}
	scanned = make(map[string]bool, n)
	for path, data := range c.sharedPaths(row) {
		name, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		idx, ok := info.fields[name]
		if !ok || inObject(whole, idx) {
			continue
		}
		if err := scanShared(dest.FieldByIndex(idx), data, newJSONKeys(n), c.zone.loc); err != nil {
			return nil, fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
		scanned[path] = true
	}
	return scanned, nil
}

// scanNoValue is for a field whose path has no value in the row. A Scanner is told,
// as it is of a NULL; another field gets its zero value and not that of another row.
func scanNoValue(field reflect.Value) error {
	if scanner, ok := reflect.TypeAssert[sql.Scanner](field.Addr()); ok {
		return scanner.Scan(nil)
	}
	field.SetZero()
	return nil
}

// scanField scans a row of col into dest. An int or a uint, and a named type such
// as time.Duration, takes the value of the column that AppendAny makes for it.
func scanField(col ColumnCore, row int, dest reflect.Value) error {
	err := col.Scan(row, dest.Addr().Interface())
	if err == nil {
		return nil
	}
	if isWideNumber(dest.Type()) || dest.Kind() == reflect.Pointer && (isObjectType(dest.Type().Elem()) || isWideNumber(dest.Type().Elem())) {
		object, objectRow, _ := objectColumn(col, row)
		if _, ok := object.(interface{ base() *MapBase }); !ok {
			return err
		}
		if dest.Kind() != reflect.Pointer {
			return scanObject(object, objectRow, dest)
		}
		value := reflect.New(dest.Type().Elem())
		if err := scanObject(object, objectRow, value.Elem()); err != nil {
			return err
		}
		dest.Set(value)
		return nil
	}
	if !errors.As(err, new(ErrScanType)) {
		return err
	}
	t := dest.Type()
	isPointer := t.Kind() == reflect.Pointer
	if isPointer {
		t = t.Elem()
	}
	stored := storedType(t)
	if stored == nil || stored == t {
		return err
	}
	if !isPointer {
		v := reflect.New(stored)
		if col.Scan(row, v.Interface()) != nil || !setStored(dest, v.Elem()) {
			return err
		}
		return nil
	}
	v := reflect.New(reflect.PointerTo(stored))
	if col.Scan(row, v.Interface()) != nil {
		return err
	}
	if v.Elem().IsNil() {
		dest.SetZero()
		return nil
	}
	value := reflect.New(t)
	if !setStored(value.Elem(), v.Elem().Elem()) {
		return err
	}
	dest.Set(value)
	return nil
}

// storedType returns the type of the column for a bool, number or string of type t,
// or nil for another type. It is t for a Decimal that no column takes.
func storedType(t reflect.Type) reflect.Type {
	switch t.Kind() {
	case reflect.Bool:
		return reflect.TypeFor[bool]()
	case reflect.Int8:
		return reflect.TypeFor[int8]()
	case reflect.Int16:
		return reflect.TypeFor[int16]()
	case reflect.Int32:
		return reflect.TypeFor[int32]()
	case reflect.Int, reflect.Int64:
		return reflect.TypeFor[int64]()
	case reflect.Uint8:
		return reflect.TypeFor[uint8]()
	case reflect.Uint16:
		return reflect.TypeFor[uint16]()
	case reflect.Uint32:
		return reflect.TypeFor[uint32]()
	case reflect.Uint, reflect.Uint64:
		return reflect.TypeFor[uint64]()
	case reflect.Float32:
		return reflect.TypeFor[float32]()
	case reflect.Float64:
		return reflect.TypeFor[float64]()
	case reflect.String:
		if !hasOwnMethods(t) {
			return reflect.TypeFor[string]()
		}
	case reflect.Struct:
		if isNumber(t) {
			return t
		}
	}
	return nil
}

// setStored sets dest to v when v has the stored type of dest and fits in it.
func setStored(dest, v reflect.Value) bool {
	if v.Type() != storedType(dest.Type()) || dest.CanInt() && dest.OverflowInt(v.Int()) || dest.CanUint() && dest.OverflowUint(v.Uint()) {
		return false
	}
	dest.Set(v.Convert(dest.Type()))
	return true
}

// isWholeNumber reports whether the path of a field has a number, and not only the paths of
// its parts: in col, which is nil for a path without a column, or in the shared data.
func isWholeNumber(col ColumnCore, row int, field reflect.Value, shared bool) bool {
	if !isWideNumber(pointedType(field.Type())) {
		return false
	}
	if col == nil {
		return shared
	}
	object, _, err := objectColumn(col, row) // such as a Map of the parts
	return object == nil && err == nil && !isNullAt(col, row)
}

// scanBelow adds the paths below path to its field, which holdsBelow. With
// hasValue the field has the value of path itself, if it is not zero.
func (c *JSON) scanBelow(row int, field reflect.Value, path string, hasValue bool) error {
	hasValue = hasValue && !field.IsZero()
	if hasValue {
		if field.Kind() == reflect.Interface {
			object, ok := reflect.TypeAssert[map[string]any](field)
			if !ok {
				return nil
			}
			field = reflect.ValueOf(object)
		}
		if c.isWhole(path) {
			return nil
		}
	}
	if !c.hasBelow(row, path) {
		return nil
	}
	prefix := path + "."
	switch field.Kind() {
	case reflect.Interface:
		below, err := c.rowObjectBelow(row, prefix)
		if err != nil {
			return err
		}
		field.Set(reflect.ValueOf(below))
		return nil
	case reflect.Pointer:
		if !hasValue {
			field.Set(reflect.New(field.Type().Elem())) // the old one can be that of another row
		}
		field = field.Elem()
	}
	switch {
	case field.Kind() == reflect.Map:
		return c.scanIntoMap(row, field, prefix, hasValue)
	case field.Type() == jsonValueType:
		return c.scanIntoJSONValue(row, field.Addr().Interface().(*JSONValue), prefix)
	}
	return c.scanIntoStruct(row, field, prefix, hasValue)
}

// isWhole reports whether path is typed and no path below it is. A dotted path
// next to its value is not a part of the value.
func (c *JSON) isWhole(path string) bool {
	_, typed := c.typedPathIndex[path]
	return typed && !c.typedBelow(path)
}

// isNullParent reports whether the value of the typed path is a NULL, which the
// column can refuse to scan into the field, and there can be paths below it.
func (c *JSON) isNullParent(col ColumnCore, row int, field reflect.Value, path string) bool {
	if field.Kind() == reflect.Interface { // it takes a NULL
		return false
	}
	_, typed := c.typedPathIndex[path]
	return typed && (c.typedBelow(path) || c.hasBelow(row, path)) && isNullAt(col, row)
}

// holdsBelow reports whether scanBelow fills a field of type t: one that can hold
// an object and is not a struct, whose fields have paths of their own. A wide number
// was stored as an object of its parts before.
func holdsBelow(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface:
		return t.NumMethod() == 0
	case reflect.Struct:
		return t == jsonValueType || isWideNumber(t)
	case reflect.Pointer:
		t = t.Elem()
		if isObjectType(t) || isWideNumber(t) {
			return true
		}
	}
	return t.Kind() == reflect.Map && !reflect.PointerTo(t).Implements(reflect.TypeFor[sql.Scanner]())
}

// scanIntoJSONValue adds the paths of the row that start with prefix to dest.
func (c *JSON) scanIntoJSONValue(row int, dest *JSONValue, prefix string) error {
	leaves, err := c.rowLeaves(row, prefix, nil)
	if dest.valuesByPath == nil {
		dest.valuesByPath = make(map[string]any, len(leaves))
	}
	for _, leaf := range leaves {
		dest.valuesByPath[leaf.path] = leaf.val
	}
	return err
}

// hasBelow reports whether the row has a value, not only NULLs, at a path below
// path.
func (c *JSON) hasBelow(row int, path string) bool {
	for i, p := range c.dynamicPaths {
		if isBelow(p, path) && !c.dynamicColumns[i].RowIsNil(row) {
			return true
		}
	}
	if c.typedBelow(path) {
		start, end := c.typedWith(path + ".")
		for i := start; i < end; i++ {
			if !isNullAt(c.typedColumns[i], row) {
				return true
			}
		}
	}
	if c.sharedData == nil {
		return false
	}
	// As sharedPaths, but without a copy of each path and value.
	type rawRows interface{ rowBytes(row int) []byte }
	m := c.sharedData.(interface{ base() *MapBase }).base()
	keys, values := m.keyColumn.(rawRows), m.valueColumn.(rawRows)
	for i, end := m.rowStart(row), m.rowStart(row+1); i < end; i++ {
		if isBelow(keys.rowBytes(i), path) && !isSharedNull(values.rowBytes(i)) {
			return true
		}
	}
	return false
}

// isBelow reports whether the path p is below path.
func isBelow[T string | []byte](p T, path string) bool {
	return len(p) > len(path) && p[len(path)] == '.' && string(p[:len(path)]) == path
}

// isNullAt reports whether the row of col is a NULL, and not a value that cannot
// be decoded.
func isNullAt(col ColumnCore, row int) bool {
	return isNilPointer(col.RowAny(row)) && col.Scan(row, new(any)) == nil
}

// isSharedNull reports whether an encoded shared value is a NULL.
func isSharedNull(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	switch helper.BinaryTypeIndex(data[0]) {
	case helper.BinaryTypeIndexNothing, helper.BinaryTypeIndexNullable, helper.BinaryTypeIndexVariant,
		helper.BinaryTypeIndexLowCardinality, helper.BinaryTypeIndexDynamic:
		v, err := decodeSharedKeys(data, newJSONKeys(1), nil)
		return v == nil && err == nil
	}
	return false
}

// isPointerCycle reports whether t is a pointer type that points to itself.
func isPointerCycle(t reflect.Type) bool {
	for range maxJSONPathDepth {
		if t.Kind() != reflect.Pointer {
			return false
		}
		t = t.Elem()
	}
	return true
}

// scanTypedObjects reads the structs that have an object at a typed path, j
// before j.k, and returns their index chains. The whole ones have no typed path
// below: a dotted path next to them is not a part of them.
func (c *JSON) scanTypedObjects(row int, info *structFieldInfo, dest reflect.Value, prefix string) (objects, whole [][]int, err error) {
	if len(c.typedPaths) == 0 {
		return nil, nil, nil
	}
	for j := range info.objectList { // sorted, as the typed paths are
		idx := info.objectList[j].index
		i, ok := c.typedPathIndex[prefix+info.objectList[j].path]
		if !ok {
			continue
		}
		path := c.typedPaths[i]
		if field := dest.FieldByIndex(idx); isTupleField(field.Type(), c.typedColumns[i]) && !c.typedBelow(path) {
			if err := scanField(c.typedColumns[i], row, field); err != nil {
				return nil, nil, fmt.Errorf("json: scan struct field %q: %w", path, err)
			}
			objects, whole = append(objects, idx), append(whole, idx)
			continue
		}
		if t := dest.FieldByIndex(idx).Type(); isTupleField(t, c.typedColumns[i]) && isTypesTuple(t) && !c.typedField(path, t.NumField()) {
			//nolint:err113
			return nil, nil, fmt.Errorf("json: scan struct field %q: %s cannot take the paths below it", path, t)
		}
		col, colRow, err := objectColumn(c.typedColumns[i], row)
		if err != nil {
			return nil, nil, fmt.Errorf("json: scan struct field %q: %w", path, err)
		}
		if col != nil {
			if err := scanObject(col, colRow, dest.FieldByIndex(idx)); err != nil {
				return nil, nil, fmt.Errorf("json: scan struct field %q: %w", path, err)
			}
			objects = append(objects, idx)
			if !c.typedBelow(path) {
				whole = append(whole, idx)
			}
		}
	}
	return objects, whole, nil
}

// typedField reports whether a path of a field of a types.Tuple2 to types.Tuple5, one
// with n fields, below path is typed, or one below that.
func (c *JSON) typedField(path string, n int) bool {
	return slices.ContainsFunc(tupleNFields[:n], func(name string) bool {
		field := path + "." + name
		_, ok := c.typedPathIndex[field]
		return ok || c.typedBelow(field)
	})
}

// isTupleField reports whether a field of type t is a types.Tuple2 to types.Tuple5 for
// the Tuple col. It is one value, and its fields are not paths.
func isTupleField(t reflect.Type, col ColumnCore) bool {
	_, ok := col.(interface{ hasFieldNames() bool })
	return ok && isTupleN(t)
}

// partOfWideNumber returns the part that key, such as a.Lo, names of a wide number in
// dest, and the path of that number. A Map can have such keys from when it was an object.
func partOfWideNumber(info *structFieldInfo, dest reflect.Value, key string) (part reflect.Value, number string) {
	for dot := strings.LastIndexByte(key, '.'); dot > 0; dot = strings.LastIndexByte(key[:dot], '.') {
		idx, ok := info.fields[key[:dot]]
		if !ok {
			continue
		}
		part = dest.FieldByIndex(idx)
		for name := range strings.SplitSeq(key[dot+1:], ".") {
			if !isWideNumber(part.Type()) {
				return part, ""
			}
			if part = part.FieldByName(name); !part.IsValid() {
				return part, ""
			}
		}
		return part, key[:dot]
	}
	return part, ""
}

// scanWidePart scans the value of key when it is a part of a wide number in dest, and adds
// that number to filled.
func scanWidePart(col ColumnCore, row int, info *structFieldInfo, dest reflect.Value, key string, filled []string) ([]string, error) {
	part, number := partOfWideNumber(info, dest, key)
	if number == "" {
		return filled, nil
	}
	if !slices.Contains(filled, number) {
		filled = append(filled, number)
		dest.FieldByIndex(info.fields[number]).SetZero()
	}
	return filled, scanField(col, row, part)
}

// scanObject fills the struct dest from a row of an objectColumn.
func scanObject(col ColumnCore, row int, dest reflect.Value) error {
	m, ok := col.(interface{ base() *MapBase })
	if !ok {
		return col.Scan(row, dest.Addr().Interface())
	}
	c, start := m.base(), uint64(0)
	if row > 0 {
		start = c.offsetColumn.Row(row - 1)
	}
	info := getStructFieldInfo(dest.Type())
	type entry struct {
		key string
		row int
	}
	entries := make([]entry, 0, c.offsetColumn.Row(row)-start)
	dotted := false
	for i := int(start); i < int(c.offsetColumn.Row(row)); i++ {
		var key string
		if err := c.keyColumn.Scan(i, &key); err != nil {
			return fmt.Errorf("scan key: %w", err)
		}
		entries = append(entries, entry{key, i})
		dotted = dotted || strings.Contains(key, ".")
	}
	if dotted { // an object clears the fields below it, so those of longer keys come later
		slices.SortStableFunc(entries, func(a, b entry) int { return len(a.key) - len(b.key) })
	}
	var filled []string // the keys that have a field or an object
	for _, e := range entries {
		key, i := e.key, e.row
		var err error
		if idx, ok := info.fields[key]; ok {
			filled = append(filled, key)
			err = scanField(c.valueColumn, i, dest.FieldByIndex(idx))
		} else if idx, ok := info.objects[key]; ok && isTupleField(dest.FieldByIndex(idx).Type(), c.valueColumn) {
			filled = append(filled, key)
			err = scanField(c.valueColumn, i, dest.FieldByIndex(idx))
		} else if ok {
			var object ColumnCore
			var objectRow int
			if object, objectRow, err = objectColumn(c.valueColumn, i); object != nil {
				filled = append(filled, key)
				err = scanObject(object, objectRow, dest.FieldByIndex(idx))
			}
		} else {
			filled, err = scanWidePart(c.valueColumn, i, info, dest, key, filled)
		}
		if err != nil {
			return fmt.Errorf("scan value of key %q: %w", key, err)
		}
	}
	for path, idx := range info.fields {
		if slices.ContainsFunc(filled, func(key string) bool {
			return path == key || info.fields[key] == nil && isBelow(path, key)
		}) {
			continue
		}
		if err := scanNoValue(dest.FieldByIndex(idx)); err != nil {
			return err
		}
	}
	return nil
}

// objectColumn returns the column that has the object of the row of col, and its
// row there, or nil when the row is not an object.
func objectColumn(col ColumnCore, row int) (object ColumnCore, objectRow int, err error) {
	switch c := col.(type) {
	case *JSON, interface{ base() *MapBase }:
		return col, row, nil
	case *SharedVariant:
		v, err := c.rowValue(row)
		if _, ok := v.(map[string]any); !ok {
			return nil, 0, err
		}
		return c, row, nil
	case *Dynamic:
		return objectColumn(c.member(row))
	case *Variant:
		if i, memberRow := c.RowPos(row); memberRow >= 0 {
			return objectColumn(c.columns[i], memberRow)
		}
	}
	return nil, 0, nil
}

// scanIntoMap sets the map dest to a new one with the paths of the row that start
// with prefix. With add, dest is a map of this row, which gets them too.
func (c *JSON) scanIntoMap(row int, dest reflect.Value, prefix string, add bool) error {
	obj, err := c.rowObjectBelow(row, prefix)
	if err != nil {
		return err
	}
	if m, ok := reflect.TypeAssert[map[string]any](dest); ok {
		if add {
			mergeObject(m, obj)
		} else {
			dest.Set(reflect.ValueOf(obj))
		}
		return nil
	}
	key, elem := dest.Type().Key(), dest.Type().Elem()
	if key.Kind() != reflect.String && !reflect.TypeFor[string]().AssignableTo(key) {
		return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*map[string]any"}
	}
	vals := make(map[string]reflect.Value, len(obj))
	for k, v := range obj {
		val, err := c.mapValue(row, prefix+k, v, elem)
		if err != nil {
			return fmt.Errorf("json: scan path %q: %w", prefix+k, err)
		}
		vals[k] = val
	}
	if !add {
		dest.Set(reflect.MakeMapWithSize(dest.Type(), len(vals)))
	}
	for k, val := range vals {
		mapKey := reflect.ValueOf(k)
		if key.Kind() == reflect.String {
			mapKey = mapKey.Convert(key)
		}
		if from, ok := obj[k].(map[string]any); ok && add {
			if old := dest.MapIndex(mapKey); old.IsValid() {
				if to, ok := reflect.TypeAssert[map[string]any](old); ok && to != nil {
					mergeObject(to, from)
					continue
				}
			}
		}
		dest.SetMapIndex(mapKey, val)
	}
	return nil
}

// mapValue returns v, the value of a path, as the value of a map with values of type elem.
func (c *JSON) mapValue(row int, path string, v any, elem reflect.Type) (reflect.Value, error) {
	if v == nil {
		return reflect.Zero(elem), nil
	}
	src := reflect.ValueOf(v)
	if src.Type().AssignableTo(elem) {
		return src, nil
	}
	val := reflect.New(elem).Elem()
	if isDecimalList(elem) || isDecimalList(src.Type()) {
		return val, c.scanPath(row, path, val)
	}
	if hasOwnMethods(elem) || !setStored(val, src) {
		return val, ErrScanType{destType: "*" + elem.String(), columnType: "*" + src.Type().String()}
	}
	return val, nil
}

// scanPath scans the value of a path into dest.
func (c *JSON) scanPath(row int, path string, dest reflect.Value) error {
	if col, colRow, ok := c.findColumnForPath(row, path); ok {
		return col.Scan(colRow, dest.Addr().Interface())
	}
	for p, data := range c.sharedPaths(row) {
		if p == path {
			return scanShared(dest, data, newJSONKeys(1), c.zone.loc)
		}
	}
	return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*map[string]any"} // it has paths below it
}

// mergeObject adds the values of src to dst, and those of an object that both have
// to the object in dst.
func mergeObject(dst, src map[string]any) {
	for k, v := range src {
		if from, ok := v.(map[string]any); ok {
			if to, ok := dst[k].(map[string]any); ok && to != nil {
				mergeObject(to, from)
				continue
			}
		}
		dst[k] = v
	}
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

// plainShared returns v without the sharedDateTime64 and sharedDecimal values in it.
func plainShared(v any) any {
	switch v := v.(type) {
	case sharedDateTime64:
		return v.time
	case sharedDecimal:
		return v.Decimal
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

// scannerValue returns v for a sql.Scanner: the text of a decimal, as its column gives.
func scannerValue(v any) any {
	if d, ok := v.(sharedDecimal); ok {
		return d.String()
	}
	return plainShared(v)
}

// assignShared sets dest to v, a decoded shared value: a scalar, an []any, a
// map[any]any or, for a JSON object, a map[string]any. NULL sets the zero value.
//
//nolint:gocyclo
func assignShared(dest reflect.Value, v any) error {
	if scanner, ok := reflect.TypeAssert[sql.Scanner](dest.Addr()); ok {
		return scanner.Scan(scannerValue(v))
	}
	if v == nil {
		dest.SetZero()
		return nil
	}
	if d, ok := v.(sharedDecimal); ok && dest.Kind() != reflect.Pointer {
		v = d.valueFor(dest.Type())
	}
	src := reflect.ValueOf(v)
	switch {
	case dest.Kind() == reflect.Pointer && !isPointerCycle(dest.Type()):
		return assignSharedPointer(dest, v)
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
	if setStored(dest, src) {
		return nil
	}
	return ErrScanType{destType: "*" + dest.Type().String(), columnType: "*" + src.Type().String()}
}

// assignSharedPointer sets the pointer dest to a new value, or leaves it on an error.
func assignSharedPointer(dest reflect.Value, v any) error {
	value := reflect.New(dest.Type().Elem())
	if err := assignShared(value.Elem(), v); err != nil {
		return err
	}
	dest.Set(value)
	return nil
}

// assignSharedObject sets the fields of the struct dest to the values in obj.
func assignSharedObject(dest reflect.Value, obj map[string]any) error {
	if dest.Type() == jsonValueType {
		paths := make(map[string]any, len(obj))
		dest.Set(reflect.ValueOf(JSONValue{paths}))
		return new(JSON).flattenMap(plainShared(obj).(map[string]any), paths)
	}
	for path, idx := range getStructFieldInfo(dest.Type()).fields {
		v, found := sharedObjectValue(obj, path)
		if !found {
			if err := scanNoValue(dest.FieldByIndex(idx)); err != nil {
				return fmt.Errorf("field %q: %w", path, err)
			}
			continue
		}
		if err := assignShared(dest.FieldByIndex(idx), v); err != nil {
			return fmt.Errorf("field %q: %w", path, err)
		}
	}
	return nil
}

// sharedObjectValue returns the value of path in obj. A key can be more than one
// name of the path, see jsonRow: the longest one that has the value counts.
func sharedObjectValue(obj map[string]any, path string) (any, bool) {
	if v, ok := obj[path]; ok {
		return v, true
	}
	for end := strings.LastIndexByte(path, '.'); end >= 0; end = strings.LastIndexByte(path[:end], '.') {
		if below, ok := obj[path[:end]].(map[string]any); ok {
			if v, ok := sharedObjectValue(below, path[end+1:]); ok {
				return v, true
			}
		}
	}
	return nil, false
}
