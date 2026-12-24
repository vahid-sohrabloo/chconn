package helper

import (
	"fmt"
	"slices"
	"strings"
)

// CheckTupleNames returns an error if an element of a Tuple has the name of
// another field than the one it is paired with, by position. An element without
// a name, or with one that no field has, is allowed.
//
// A name is first compared exactly, and then, with the fields that are left,
// without case and underscores.
func CheckTupleNames(elements, fields []string, structName string) error {
	loose := func(name string) string { return strings.ToLower(strings.ReplaceAll(name, "_", "")) }
	looseFields := make([]string, len(fields))
	for j, field := range fields {
		looseFields[j] = loose(field)
	}
	// fieldsOf returns the fields that element i can be.
	fieldsOf := func(i int) (found []int) {
		name := elements[i]
		if name == "" {
			return nil
		}
		for j, field := range fields {
			if field == name {
				found = append(found, j)
			}
		}
		if len(found) > 0 {
			return found
		}
		looseName := loose(name)
		var taken []int
		for j, field := range fields {
			switch {
			case looseFields[j] != looseName:
			case slices.Contains(elements, field):
				taken = append(taken, j)
			default:
				found = append(found, j)
			}
		}
		if len(found) == 0 {
			return taken
		}
		return found
	}
	candidates := make([][]int, len(elements))
	for i := range elements {
		candidates[i] = fieldsOf(i)
	}
	for i, name := range elements {
		found := candidates[i]
		if len(found) == 0 {
			continue
		}
		const tags = "; give the fields the names of the elements with db tags"
		if len(found) > 1 {
			return fmt.Errorf("element %d %q can be field %d (%s) or %d (%s) of %s"+tags,
				i+1, name, found[0]+1, fields[found[0]], found[1]+1, fields[found[1]], structName)
		}
		j := found[0]
		for k := range elements {
			if k != i && fields[j] != name && slices.Contains(candidates[k], j) {
				return fmt.Errorf("elements %d %q and %d %q can both be field %d (%s) of %s"+tags,
					min(i, k)+1, elements[min(i, k)], max(i, k)+1, elements[max(i, k)], j+1, fields[j], structName)
			}
		}
		if j != i {
			return fmt.Errorf("element %d is %q, but field %d of %s is %s and field %d is %s; "+
				"put the fields and columns in the server's order",
				i+1, name, i+1, structName, fields[i], j+1, fields[j])
		}
	}
	return nil
}
