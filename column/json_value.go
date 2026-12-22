package column

import "strings"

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
	result := make(map[string]any, len(j.valuesByPath))
	for path, val := range j.valuesByPath {
		setNestedValue(result, path, val)
	}
	return result
}

// maxJSONPathDepth is how many keys a path may name. A longer path is one key:
// it comes from the data, and each key costs a map and a level of recursion.
const maxJSONPathDepth = 1000

func splitJSONPath(path string) []string {
	if strings.Count(path, ".") >= maxJSONPathDepth {
		return []string{path}
	}
	return strings.Split(path, ".")
}

// jsonKeys splits paths of the shared data of one row, whose number nothing
// else bounds. Only the keys of a path past the 32nd count: once those are used
// up, a path of more than 32 keys is one key.
type jsonKeys struct {
	left int
}

// newJSONKeys returns the 100,000 keys of a row, or a part of them for each of
// n values: a value is split the same however the row is read.
func newJSONKeys(n int) *jsonKeys {
	return &jsonKeys{left: 100_000 / max(n, 1)}
}

func (k *jsonKeys) split(path string) []string {
	deep := strings.Count(path, ".") + 1 - 32
	if deep > 0 {
		if deep > k.left {
			return []string{path}
		}
		k.left -= deep
	}
	return splitJSONPath(path)
}

// setNestedValue sets a value in a nested map using a dot-separated path.
func setNestedValue(m map[string]any, path string, val any) {
	setNestedKeys(m, splitJSONPath(path), val)
}

func setNestedKeys(m map[string]any, parts []string, val any) {
	current := m
	for i := 0; i < len(parts)-1; i++ {
		key := parts[i]
		if next, ok := current[key]; ok {
			if nextMap, ok := next.(map[string]any); ok {
				current = nextMap
			} else {
				// overwrite non-map with a new map
				nextMap = make(map[string]any)
				current[key] = nextMap
				current = nextMap
			}
		} else {
			nextMap := make(map[string]any)
			current[key] = nextMap
			current = nextMap
		}
	}
	last := parts[len(parts)-1]
	if _, ok := current[last].(map[string]any); ok {
		if _, ok := val.(map[string]any); !ok {
			// The paths below this one are set: they win, as in ToJSON.
			return
		}
	}
	current[last] = val
}

// flattenMap flattens a nested map[string]any into dot-separated paths.
func flattenMap(m map[string]any, prefix string, out map[string]any) {
	for k, v := range m {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		if nested, ok := v.(map[string]any); ok {
			flattenMap(nested, path, out)
		} else {
			out[path] = v
		}
	}
}
