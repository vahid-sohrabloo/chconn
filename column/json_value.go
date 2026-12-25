package column

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// JSONValue is a path-based value store for object-mode JSON inserts.
// Paths use dot notation (e.g. "a.b.c") to represent nested keys.
type JSONValue struct {
	valuesByPath map[string]any
}

// NewJSONValue creates an empty JSONValue.
func NewJSONValue() *JSONValue {
	return &JSONValue{
		valuesByPath: make(map[string]any),
	}
}

// SetValueAtPath sets a value at the given dot-separated path.
func (j *JSONValue) SetValueAtPath(path string, value any) {
	j.valuesByPath[path] = value
}

// ValueAtPath returns the value at the given path and whether it exists.
func (j *JSONValue) ValueAtPath(path string) (any, bool) {
	v, ok := j.valuesByPath[path]
	return v, ok
}

// ValuesByPath returns the underlying flat path map.
func (j *JSONValue) ValuesByPath() map[string]any {
	return j.valuesByPath
}

// NestedMap converts the flat dot-separated paths into a nested map[string]any.
func (j *JSONValue) NestedMap() map[string]any {
	leaves := make([]jsonLeaf, 0, len(j.valuesByPath))
	for path, val := range j.valuesByPath {
		leaves = append(leaves, jsonLeaf{path, isOneKey(path), val})
	}
	return jsonRow(leaves)
}

// maxJSONPathDepth is how many keys a path may name. A longer path is one key:
// it comes from the data, and each key costs a map and a level of recursion.
const maxJSONPathDepth = 1000

// isOneKey reports whether a path is one key, whatever dots it has.
func isOneKey(path string) bool {
	return strings.Count(path, ".") >= maxJSONPathDepth
}

// maxJSONListDepth is how deep lists of objects can be in each other. A value in the
// shared data is written up to sharedMaxDepth deep, and the last object can have lists
// of other values.
const maxJSONListDepth = sharedMaxDepth - 8

func errJSONTooDeep(depth int) error {
	//nolint:err113
	return fmt.Errorf("json: objects nested more than %d deep", depth)
}

func splitJSONPath(path string) []string {
	if isOneKey(path) {
		return []string{path}
	}
	return strings.Split(path, ".")
}

// jsonKeys splits paths of the shared data of one row, whose number nothing
// else bounds: all of them have as many keys as the dynamic paths of a block may
// have. Only the keys of a path past the 32nd count: once those are used
// up, a path of more than 32 keys is one key.
type jsonKeys struct {
	left int
}

// newJSONKeys returns the keys of a row, or a part of them for each of
// n values: a value is split the same however the row is read.
func newJSONKeys(n int) *jsonKeys {
	return &jsonKeys{left: maxJSONDynamicPaths * maxJSONPathDepth / max(n, 1)}
}

// isOneKey reports whether the next path of the row is one key, also since too few
// are left.
func (k *jsonKeys) isOneKey(path string) bool {
	deep := strings.Count(path, ".") + 1 - 32
	if deep > 0 {
		if deep > k.left {
			return true
		}
		k.left -= deep
	}
	return isOneKey(path)
}

func (k *jsonKeys) split(path string) []string {
	if k.isOneKey(path) {
		return []string{path}
	}
	return strings.Split(path, ".")
}

// jsonLeaf is a value of a JSON row and its path.
type jsonLeaf struct {
	path   string
	oneKey bool // the path is one key, whatever dots it has
	val    any
}

// jsonLeaves holds the leaves of a row while it is built.
var jsonLeaves = sync.Pool{New: func() any { return new([]jsonLeaf) }}

// jsonLeafObject marks an object that is the value of a path, and not made of
// paths, while a row is built.
type jsonLeafObject map[string]any

// jsonRow builds the nested map of a row. A JSON can hold both a value at a path
// and paths below it, which a nested map cannot: the value then keeps its key,
// and the paths below it are dotted keys next to it, as in {"a": 1, "a.b": 2}.
// Appending that gives the same paths, but for a value that is an object, unless
// its path is typed: its keys are then paths too, and an error when one is there
// already. A NULL holds no value to keep: the paths below replace it. Whatever
// the order of the leaves, the result is the same.
func jsonRow(leaves []jsonLeaf) map[string]any {
	row, ok := buildJSONRow(leaves, false)
	if !ok {
		// A path sorts before the paths below it.
		slices.SortStableFunc(leaves, func(a, b jsonLeaf) int { return strings.Compare(a.path, b.path) })
		row, _ = buildJSONRow(leaves, true)
	}
	return row
}

// buildJSONRow builds the row of leaves sorted by path, or, when they are not
// sorted, only one without paths below a value: it is false for another.
func buildJSONRow(leaves []jsonLeaf, sorted bool) (map[string]any, bool) {
	row := make(map[string]any, len(leaves))
	var objects []func()
	for _, leaf := range leaves {
		current, key := row, leaf.path
		for !leaf.oneKey {
			k, below, ok := strings.Cut(key, ".")
			if !ok {
				break
			}
			held, exists := current[k]
			next, ok := held.(map[string]any)
			if !ok {
				if exists && !sorted {
					return nil, false
				}
				if held != nil && !isNilPointer(held) {
					break // the rest of the path is one key
				}
				next = make(map[string]any)
				current[k] = next
			}
			current, key = next, below
		}
		if !sorted {
			if _, exists := current[key]; exists {
				return nil, false
			}
		}
		if object, ok := leaf.val.(map[string]any); ok {
			current[key] = jsonLeafObject(object)
			objects = append(objects, func() {
				if held, ok := current[key].(jsonLeafObject); ok {
					current[key] = map[string]any(held)
				}
			})
			continue
		}
		current[key] = leaf.val
	}
	for _, unmark := range objects {
		unmark()
	}
	return row, true
}

// flattenMap flattens a nested map[string]any into dot-separated paths. Two keys
// that name the same path, as in {"a": {"b": 1}, "a.b": 2}, are an error.
// An object that is the value of a typed path stays one.
func (c *JSON) flattenMap(m, out map[string]any) error {
	return c.flattenBelow(m, out, "", 1)
}

// flattenBelow is flattenMap for the object at the path parent, at a depth from 2.
func (c *JSON) flattenBelow(m, out map[string]any, parent string, depth int) error {
	if depth > maxJSONPathDepth {
		return errJSONTooDeep(maxJSONPathDepth)
	}
	for k, v := range m {
		path := k
		if depth > 1 {
			path = parent + "." + k
		}
		if nested, ok := v.(map[string]any); ok {
			var own any
			var whole bool
			if len(c.typedPaths) > 0 {
				own, whole = c.objectAt(path, nested)
			}
			if !whole {
				if err := c.flattenBelow(nested, out, path, depth+1); err != nil {
					return err
				}
			}
			if own == nil {
				continue
			}
			v = own
		} else {
			switch rv := reflect.ValueOf(v); rv.Kind() {
			case reflect.Struct, reflect.Map, reflect.Pointer:
				split, err := c.flattenObject(rv, out, path, depth)
				if err != nil {
					return err
				}
				if split {
					continue
				}
			}
		}
		if err := setJSONPath(out, path, v); err != nil {
			return err
		}
	}
	return nil
}

// typedBelow reports whether a path below path is typed.
func (c *JSON) typedBelow(path string) bool {
	// They are sorted, and those below path are next to each other.
	_, found := slices.BinarySearchFunc(c.typedPaths, path, func(typed, path string) int {
		below, ok := strings.CutPrefix(typed, path)
		switch {
		case !ok:
			return strings.Compare(typed, path)
		case below == "":
			return -1
		}
		return cmp.Compare(below[0], '.')
	})
	return found
}

// typedWith returns the range of the typed paths that start with prefix.
func (c *JSON) typedWith(prefix string) (start, end int) {
	if prefix == "" {
		return 0, len(c.typedPaths)
	}
	start, _ = slices.BinarySearch(c.typedPaths, prefix)
	for end = start; end < len(c.typedPaths) && strings.HasPrefix(c.typedPaths[end], prefix); end++ {
	}
	return start, end
}

// objectAt returns what the typed path gets for an object, a map or a struct,
// there: nil when path is not typed. With whole false the keys of the object are
// paths of their own: when some of them are typed, as in ClickHouse 26.3 (26.2
// gives j the object, and j.a its default). They are too for a column that takes
// a NULL and not the object.
func (c *JSON) objectAt(path string, object any) (own any, whole bool) {
	i, ok := c.typedPathIndex[path]
	if !ok {
		return nil, false
	}
	col := c.typedColumns[i]
	_, dynamic := col.(*Dynamic) // it says it takes any value, but has no type for an object
	null := dynamic || col.canAppend(nil)
	below := c.typedBelow(path)
	switch {
	case below && !null:
		return map[string]any{}, false
	case below, dynamic, null && !col.canAppend(object):
		return nil, false
	}
	return object, true
}
