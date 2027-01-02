package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

// colInfo describes the column type and constructor for a given Go field + chtype.
type colInfo struct {
	fieldType        string // e.g. "*column.Base[uint64]"
	constructor      string // e.g. "column.New[uint64]()"
	isNullable       bool
	needsStrictFalse bool   // constructor calls SetStrict(false) before any Nullable/Array wrapping
	appendMethod     string // "Append" or "AppendP"
	rowMethod        string // "Row" or "RowP"
	isTuple          bool
	isNested         bool
	goType           string // the Go struct type name (for Tuple: "Address", for Nested: "Phone")
}

// fixedStringRe matches [N]byte Go types.
var fixedStringRe = regexp.MustCompile(`^\[(\d+)\]byte$`)

// colMapping maps a Go field type + ClickHouse type tag to the correct
// chconn column constructor info.
func colMapping(goType string, chType string) (colInfo, error) { //nolint:gocyclo,funlen,gocritic
	goType = strings.TrimSpace(goType)
	chType = strings.TrimSpace(chType)

	// Strip SimpleAggregateFunction(func, X) wrapper first.
	chType, err := unwrapSimpleAggregate(chType)
	if err != nil {
		return colInfo{}, err
	}

	// Handle Nullable wrapper: goType *T writes nil as NULL; a plain T is
	// never NULL and reads NULL back as the zero value.
	if strings.HasPrefix(chType, "Nullable(") && strings.HasSuffix(chType, ")") {
		innerGoType, isPtr := strings.CutPrefix(goType, "*")
		innerChType := chType[len("Nullable(") : len(chType)-1]
		inner, err := colMapping(innerGoType, innerChType)
		if err != nil {
			return colInfo{}, err
		}
		// Build nullable variant from inner
		ci := colInfo{
			isNullable:   true,
			appendMethod: "AppendP",
			rowMethod:    "RowP",
		}
		if !isPtr {
			ci.appendMethod, ci.rowMethod = "Append", "Row"
		}
		// Determine the nullable field type and constructor based on inner
		if inner.isNullable {
			return colInfo{}, fmt.Errorf("nested Nullable not supported")
		}
		// Use .Nullable() method on the inner constructor
		ci.constructor = inner.constructor + ".Nullable()"
		// Determine fieldType based on inner
		switch {
		case inner.fieldType == "*column.String":
			ci.fieldType = "*column.StringNullable[string]"
		case strings.HasPrefix(inner.fieldType, "*column.StringBase["):
			strParam := inner.fieldType[len("*column.StringBase[") : len(inner.fieldType)-1]
			ci.fieldType = fmt.Sprintf("*column.StringNullable[%s]", strParam)
		case strings.HasPrefix(inner.fieldType, "*column.Date["):
			// e.g. *column.Date[types.DateTime] -> *column.DateNullable[types.DateTime]
			dateParam := inner.fieldType[len("*column.Date[") : len(inner.fieldType)-1]
			ci.fieldType = fmt.Sprintf("*column.DateNullable[%s]", dateParam)
		case strings.HasPrefix(inner.fieldType, "*column.Base["):
			// e.g. *column.Base[uint64] -> *column.BaseNullable[uint64]
			baseParam := inner.fieldType[len("*column.Base[") : len(inner.fieldType)-1]
			ci.fieldType = fmt.Sprintf("*column.BaseNullable[%s]", baseParam)
		default:
			return colInfo{}, fmt.Errorf("cannot create Nullable wrapper for field type %q", inner.fieldType)
		}
		ci.needsStrictFalse = inner.needsStrictFalse
		return ci, nil
	}

	// Handle Array wrapper: goType must be []T.
	if strings.HasPrefix(chType, "Array(") && strings.HasSuffix(chType, ")") {
		if !strings.HasPrefix(goType, "[]") {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q is not a slice for Array chtype %q", goType, chType)
		}
		innerGoType := goType[2:]
		innerChType := chType[len("Array(") : len(chType)-1]
		inner, err := colMapping(innerGoType, innerChType)
		if err != nil {
			return colInfo{}, err
		}
		// The Array of a MapNullable has the values without NULL.
		if inner.constructor == "" || strings.HasPrefix(inner.fieldType, "*column.MapNullable[") {
			return colInfo{}, fmt.Errorf("unsupported: %q in an Array", innerChType)
		}
		// Array(Nullable(T)): inner is nullable → ArrayNullable
		if inner.isNullable {
			elemType, isPtr := strings.CutPrefix(innerGoType, "*")
			if !isPtr {
				return colInfo{}, fmt.Errorf("incompatible: Go element type %q is not a pointer for %q", innerGoType, chType)
			}
			return colInfo{
				fieldType:    fmt.Sprintf("*column.ArrayNullable[%s]", elemType),
				constructor:  inner.constructor + ".Array()",
				appendMethod: "AppendP",
				rowMethod:    "RowP",
			}, nil
		}
		// The same with more levels: ArrayNullable → Array2Nullable → Array3Nullable
		if column, elemType, ok := strings.Cut(inner.fieldType, "Nullable["); ok && strings.HasPrefix(column, "*column.Array") {
			outer, ok := map[string]string{"*column.Array": "*column.Array2", "*column.Array2": "*column.Array3"}[column]
			if !ok {
				return colInfo{}, fmt.Errorf("unsupported: %q has more than three levels of arrays", chType)
			}
			return colInfo{
				fieldType:    outer + "Nullable[" + elemType,
				constructor:  inner.constructor + ".Array()",
				appendMethod: "AppendP",
				rowMethod:    "RowP",
			}, nil
		}
		// Array(Array(T)): inner is Array → Array2
		if strings.HasPrefix(inner.fieldType, "*column.Array[") {
			elemType := inner.fieldType[len("*column.Array[") : len(inner.fieldType)-1]
			return colInfo{
				fieldType:    fmt.Sprintf("*column.Array2[%s]", elemType),
				constructor:  inner.constructor + ".Array()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		}
		// Array(Array2(T)): inner is Array2 → Array3
		if strings.HasPrefix(inner.fieldType, "*column.Array2[") {
			elemType := inner.fieldType[len("*column.Array2[") : len(inner.fieldType)-1]
			return colInfo{
				fieldType:    fmt.Sprintf("*column.Array3[%s]", elemType),
				constructor:  inner.constructor + ".Array()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		}
		if strings.HasPrefix(inner.fieldType, "*column.Array3[") {
			return colInfo{}, fmt.Errorf("unsupported: %q has more than three levels of arrays", chType)
		}
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Array[%s]", innerGoType),
			constructor:  inner.constructor + ".Array()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Handle Tuple wrapper: goType is a struct name (not a known scalar).
	if strings.HasPrefix(chType, "Tuple(") && strings.HasSuffix(chType, ")") {
		return colInfo{
			fieldType:    "*column.Tuple",
			constructor:  "", // filled in by columns.go after resolving sub-columns
			appendMethod: "",
			rowMethod:    "",
			isTuple:      true,
			goType:       goType,
		}, nil
	}

	// Handle Nested wrapper: goType is []StructName.
	if strings.HasPrefix(chType, "Nested(") && strings.HasSuffix(chType, ")") {
		if !strings.HasPrefix(goType, "[]") {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q is not a slice for Nested chtype %q", goType, chType)
		}
		return colInfo{
			fieldType:    "*column.ArrayBase",
			constructor:  "", // filled in by columns.go after resolving sub-columns
			appendMethod: "",
			rowMethod:    "",
			isNested:     true,
			goType:       goType[2:], // strip the []
		}, nil
	}

	// Handle geo types.
	if goType == "types.Point" && chType == "Point" {
		return colInfo{
			fieldType:    "*column.Tuple2[types.Point, float64, float64]",
			constructor:  "column.NewPoint()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}
	if goType == "[]types.Point" && (chType == "Ring" || chType == "LineString") {
		return colInfo{
			fieldType:    "*column.Array[types.Point]",
			constructor:  "column.NewPoint().Array()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}
	if goType == "[][]types.Point" && (chType == "Polygon" || chType == "MultiLineString") {
		return colInfo{
			fieldType:    "*column.Array2[types.Point]",
			constructor:  "column.NewPoint().Array().Array()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}
	if goType == "[][][]types.Point" && chType == "MultiPolygon" {
		return colInfo{
			fieldType:    "*column.Array3[types.Point]",
			constructor:  "column.NewPoint().Array().Array().Array()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Handle Map wrapper: goType must be map[K]V.
	if strings.HasPrefix(chType, "Map(") && strings.HasSuffix(chType, ")") {
		if !strings.HasPrefix(goType, "map[") {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q is not a map for Map chtype %q", goType, chType)
		}
		// Parse map[K]V from goType
		keyGoType, valGoType, err := parseMapGoType(goType)
		if err != nil {
			return colInfo{}, fmt.Errorf("cannot parse map Go type %q: %w", goType, err)
		}
		// Parse Map(ChK, ChV) from chType
		args := chType[len("Map(") : len(chType)-1]
		comma := findTopLevelComma(args)
		if comma < 0 {
			return colInfo{}, fmt.Errorf("invalid Map chtype: %q", chType)
		}
		keyChType := strings.TrimSpace(args[:comma])
		valChType := strings.TrimSpace(args[comma+1:])

		keyInfo, err := colMapping(keyGoType, keyChType)
		if err != nil {
			return colInfo{}, fmt.Errorf("map key: %w", err)
		}
		if keyInfo.isTuple || keyInfo.isNested {
			return colInfo{}, fmt.Errorf("map key: %q is not supported", keyChType)
		}
		valInfo, err := colMapping(valGoType, valChType)
		if err != nil {
			return colInfo{}, fmt.Errorf("map value: %w", err)
		}
		// The resolver builds a Tuple value from the Go struct (mapTupleValue).
		if valInfo.isTuple || valInfo.isNested {
			return colInfo{}, fmt.Errorf("map value: %q is not supported", valChType)
		}
		// Map(K, Nullable(V)): value is nullable → MapNullable
		if valInfo.isNullable {
			innerValGoType, isPtr := strings.CutPrefix(valGoType, "*")
			if !isPtr {
				return colInfo{}, fmt.Errorf("incompatible: map value type %q is not a pointer for %q", valGoType, chType)
			}
			return colInfo{
				fieldType:    fmt.Sprintf("*column.MapNullable[%s, %s]", keyGoType, innerValGoType),
				constructor:  fmt.Sprintf("column.NewMapNullable[%s, %s](%s, %s)", keyGoType, innerValGoType, innerConstructor(keyInfo.constructor), innerConstructor(valInfo.constructor)), //nolint:lll
				appendMethod: "AppendP",
				rowMethod:    "RowP",
			}, nil
		}
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Map[%s, %s]", keyGoType, valGoType),
			constructor:  fmt.Sprintf("column.NewMap[%s, %s](%s, %s)", keyGoType, valGoType, innerConstructor(keyInfo.constructor), innerConstructor(valInfo.constructor)), //nolint:lll
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Track LowCardinality flag.
	isLC := false
	if strings.HasPrefix(chType, "LowCardinality(") && strings.HasSuffix(chType, ")") {
		isLC = true
		chType = chType[len("LowCardinality(") : len(chType)-1]
	}

	// LowCardinality(Nullable(T)): strip LC, detect Nullable, build LCNullable chain.
	if isLC && strings.HasPrefix(chType, "Nullable(") && strings.HasSuffix(chType, ")") {
		innerGoType, isPtr := strings.CutPrefix(goType, "*")
		innerChType := chType[len("Nullable(") : len(chType)-1]
		inner, err := baseColMapping(innerGoType, innerChType)
		if err != nil {
			return colInfo{}, err
		}
		ci := colInfo{
			fieldType:    fmt.Sprintf("*column.LowCardinalityNullable[%s]", innerGoType),
			constructor:  inner.constructor + ".LowCardinality().Nullable()",
			isNullable:   true,
			appendMethod: "AppendP",
			rowMethod:    "RowP",
		}
		if !isPtr {
			ci.appendMethod, ci.rowMethod = "Append", "Row"
		}
		return ci, nil
	}

	// Now handle the base types.
	ci, err := baseColMapping(goType, chType)
	if err != nil {
		return colInfo{}, err
	}

	// Apply LowCardinality wrapper if needed.
	if isLC {
		ci.fieldType = fmt.Sprintf("*column.LowCardinality[%s]", goType)
		ci.constructor += ".LowCardinality()"
	}

	return ci, nil
}

// unwrapSimpleAggregate returns X from SimpleAggregateFunction(func, X), other chtypes unchanged.
func unwrapSimpleAggregate(chType string) (string, error) {
	if !strings.HasPrefix(chType, "SimpleAggregateFunction(") || !strings.HasSuffix(chType, ")") {
		return chType, nil
	}
	args := chType[len("SimpleAggregateFunction(") : len(chType)-1]
	comma := findTopLevelComma(args)
	if comma < 0 {
		return "", fmt.Errorf("invalid SimpleAggregateFunction: %q", chType)
	}
	return strings.TrimSpace(args[comma+1:]), nil
}

// mapTupleArgs returns the key and value chtypes of a Map(K, Tuple(...)) chtype.
func mapTupleArgs(chType string) (keyChType, valChType string, ok bool) {
	keyChType, valChType, ok = mapArgs(chType)
	return keyChType, valChType, ok && strings.HasPrefix(valChType, "Tuple(") && strings.HasSuffix(valChType, ")")
}

// mapArgs returns the key and value types of a Map, and ok false for another type.
func mapArgs(chType string) (keyChType, valChType string, ok bool) {
	chType, err := unwrapSimpleAggregate(strings.TrimSpace(chType))
	if err != nil || !strings.HasPrefix(chType, "Map(") || !strings.HasSuffix(chType, ")") {
		return "", "", false
	}
	args := chType[len("Map(") : len(chType)-1]
	comma := findTopLevelComma(args)
	if comma < 0 {
		return "", "", false
	}
	keyChType = strings.TrimSpace(args[:comma])
	valChType = strings.TrimSpace(args[comma+1:])
	return keyChType, valChType, true
}

// tupleElems returns the element types of Tuple(T1, ...) or Tuple(a T1, ...), and
// their names, or "".
func tupleElems(chType string) (elems, names []string) {
	for _, elem := range splitTupleArgs(chType[len("Tuple(") : len(chType)-1]) {
		elem = strings.TrimSpace(elem)
		var name string
		// A named element is "name Type": a quoted name may hold spaces, and a
		// type has no space before its "(".
		if elem != "" && (elem[0] == '`' || elem[0] == '"') {
			if end := quotedEnd(elem); end > 0 {
				name = unescape(elem[1:end])
				elem = strings.TrimSpace(elem[end+1:])
			}
		} else if i := strings.IndexAny(elem, " ("); i >= 0 && elem[i] == ' ' {
			name = elem[:i]
			elem = strings.TrimSpace(elem[i+1:])
		}
		elems, names = append(elems, elem), append(names, name)
	}
	return elems, names
}

// unescape returns the name without its escapes.
func unescape(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		if name[i] == '\\' && i+1 < len(name) {
			i++
			b.WriteByte(helper.Unescape(name[i]))
			continue
		}
		b.WriteByte(name[i])
	}
	return b.String()
}

// splitTupleArgs splits Tuple arguments at top-level commas outside quoted names and literals.
func splitTupleArgs(args string) []string {
	var parts []string
	depth, start := 0, 0
	for i := 0; i < len(args); i++ {
		switch c := args[i]; {
		case c == '`' || c == '"' || c == '\'':
			end := quotedEnd(args[i:])
			if end < 0 {
				return append(parts, args[start:])
			}
			i += end
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			parts = append(parts, args[start:i])
			start = i + 1
		}
	}
	return append(parts, args[start:])
}

// quotedEnd returns the index of the quote that closes s, which starts with a
// quote, or -1. A backslash escapes the byte after it.
func quotedEnd(s string) int {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case s[0]:
			return i
		}
	}
	return -1
}

// innerConstructor strips the leading "column." from a constructor expression
// when it will be used as a NewMap argument (the function already has the package prefix).
// Actually for NewMap we pass the full constructor result, so we just return it.
func innerConstructor(c string) string {
	return c
}

// parseMapGoType parses "map[K]V" and returns K and V as strings.
func parseMapGoType(goType string) (string, string, error) { //nolint:gocritic
	if !strings.HasPrefix(goType, "map[") {
		return "", "", fmt.Errorf("not a map type")
	}
	rest := goType[4:] // after "map["
	// Find the closing bracket for the key
	depth := 1
	for i, ch := range rest {
		switch ch {
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				key := rest[:i]
				val := rest[i+1:]
				return key, val, nil
			}
		}
	}
	return "", "", fmt.Errorf("malformed map type: %q", goType)
}

// baseColMapping handles scalar types (no Nullable/Array/Map wrappers).
func baseColMapping(goType string, chType string) (colInfo, error) { //nolint:gocyclo,funlen,gocritic
	// Special case: string
	if goType == "string" {
		if chType == "String" || strings.HasPrefix(chType, "AggregateFunction(") {
			return colInfo{
				fieldType:    "*column.String",
				constructor:  "column.NewString()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		}
		return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q", goType, chType)
	}

	// Special case: time.Time + date/time chtypes
	if goType == "time.Time" {
		switch {
		case chType == "DateTime":
			return colInfo{
				fieldType:    "*column.Date[types.DateTime]",
				constructor:  "column.NewDate[types.DateTime]()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		case chType == "Date":
			return colInfo{
				fieldType:    "*column.Date[types.Date]",
				constructor:  "column.NewDate[types.Date]()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		case chType == "Date32":
			return colInfo{
				fieldType:    "*column.Date[types.Date32]",
				constructor:  "column.NewDate[types.Date32]()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		case strings.HasPrefix(chType, "DateTime64("):
			digits, _, _ := strings.Cut(strings.Trim(chType[len("DateTime64"):], "()"), ",")
			precision, err := strconv.Atoi(strings.TrimSpace(digits))
			if err != nil {
				return colInfo{}, fmt.Errorf("invalid precision of %q: %w", chType, err)
			}
			return colInfo{
				fieldType:    "*column.Date[types.DateTime64]",
				constructor:  fmt.Sprintf("column.NewDate[types.DateTime64]().SetPrecision(%d)", precision),
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		case strings.HasPrefix(chType, "DateTime("):
			// DateTime with timezone
			return colInfo{
				fieldType:    "*column.Date[types.DateTime]",
				constructor:  "column.NewDate[types.DateTime]()",
				appendMethod: "Append",
				rowMethod:    "Row",
			}, nil
		}
		return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q", goType, chType)
	}

	// Special case: uint32 + DateTime (raw timestamp mode, needsStrictFalse)
	if goType == "uint32" && (chType == "DateTime" || strings.HasPrefix(chType, "DateTime(")) {
		return colInfo{
			fieldType:        "*column.Base[uint32]",
			constructor:      "column.New[uint32]().SetStrict(false)",
			needsStrictFalse: true,
			appendMethod:     "Append",
			rowMethod:        "Row",
		}, nil
	}

	// Special case: uint16 + Date (raw date mode, needsStrictFalse)
	if goType == "uint16" && chType == "Date" {
		return colInfo{
			fieldType:        "*column.Base[uint16]",
			constructor:      "column.New[uint16]().SetStrict(false)",
			needsStrictFalse: true,
			appendMethod:     "Append",
			rowMethod:        "Row",
		}, nil
	}

	// Special case: bool on a UInt8 column, written as 0/1 (needsStrictFalse)
	if goType == "bool" && chType == "UInt8" {
		return colInfo{
			fieldType:        "*column.Base[bool]",
			constructor:      "column.New[bool]().SetStrict(false)",
			needsStrictFalse: true,
			appendMethod:     "Append",
			rowMethod:        "Row",
		}, nil
	}

	// Special case: chconn's raw date types on their own chtype
	if goType == "types.DateTime" && (chType == "DateTime" || strings.HasPrefix(chType, "DateTime(")) ||
		goType == "types.Date" && chType == "Date" ||
		goType == "types.Date32" && chType == "Date32" {
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
			constructor:  fmt.Sprintf("column.New[%s]()", goType),
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Tuple/Nested: mapped to any — not directly constructible by chgen.
	// Users must define the column manually.
	if goType == "any" {
		return colInfo{}, fmt.Errorf("go type %q (from Tuple/Nested) requires manual column definition", goType)
	}

	// JSON type: json.RawMessage maps to *column.JSON
	if goType == "json.RawMessage" {
		if chType != "JSON" && !strings.HasPrefix(chType, "JSON(") {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q", goType, chType)
		}
		return colInfo{
			fieldType:    "*column.JSON",
			constructor:  "column.NewJSON()",
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// FixedString: [N]byte
	if m := fixedStringRe.FindStringSubmatch(goType); m != nil {
		n, _ := strconv.Atoi(m[1])
		// Verify chtype matches
		expectedChType := fmt.Sprintf("FixedString(%d)", n)
		if chType != expectedChType {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q does not match chtype %q (expected %s)", goType, chType, expectedChType)
		}
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
			constructor:  fmt.Sprintf("column.New[%s]()", goType),
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Enum types: Enum8(...) or Enum16(...)
	if strings.HasPrefix(chType, "Enum8(") || strings.HasPrefix(chType, "Enum16(") {
		// Any custom Go type maps to Base[GoType]
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
			constructor:  fmt.Sprintf("column.New[%s]()", goType),
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Decimal types with parameters: Decimal32(S), Decimal64(S), Decimal128(S), Decimal256(S)
	if strings.HasPrefix(chType, "Decimal32(") || strings.HasPrefix(chType, "Decimal64(") ||
		strings.HasPrefix(chType, "Decimal128(") || strings.HasPrefix(chType, "Decimal256(") {
		expected, ok := chTypeToGoScalar(chType)
		if !ok {
			return colInfo{}, fmt.Errorf("unsupported chtype %q", chType)
		}
		if goType != expected {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q (expected %s)", goType, chType, expected)
		}
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
			constructor:  fmt.Sprintf("column.New[%s]()", goType),
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Decimal(P, S) — precision determines the Go type
	if strings.HasPrefix(chType, "Decimal(") && strings.HasSuffix(chType, ")") {
		expected, ok := decimalPSToGoType(chType)
		if !ok {
			return colInfo{}, fmt.Errorf("unsupported chtype %q", chType)
		}
		if goType != expected {
			return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q (expected %s)", goType, chType, expected)
		}
		return colInfo{
			fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
			constructor:  fmt.Sprintf("column.New[%s]()", goType),
			appendMethod: "Append",
			rowMethod:    "Row",
		}, nil
	}

	// Generic primitives: verify the Go type matches the expected type for the chtype.
	expected, ok := chTypeToGoScalar(chType)
	if !ok {
		return colInfo{}, fmt.Errorf("unsupported chtype %q", chType)
	}
	if goType != expected {
		return colInfo{}, fmt.Errorf("incompatible: Go type %q cannot map to chtype %q (expected %s)", goType, chType, expected)
	}
	return colInfo{
		fieldType:    fmt.Sprintf("*column.Base[%s]", goType),
		constructor:  fmt.Sprintf("column.New[%s]()", goType),
		appendMethod: "Append",
		rowMethod:    "Row",
	}, nil
}

// chTypeToGoScalar returns the canonical Go type for a scalar ClickHouse type,
// and a boolean indicating whether the chtype is recognized.
func chTypeToGoScalar(chType string) (string, bool) { //nolint:gocyclo
	switch chType {
	case "Int8":
		return "int8", true
	case "Int16":
		return "int16", true
	case "Int32":
		return "int32", true
	case "Int64":
		return "int64", true
	case "UInt8":
		return "uint8", true
	case "UInt16":
		return "uint16", true
	case "UInt32":
		return "uint32", true
	case "UInt64":
		return "uint64", true
	case "Float32":
		return "float32", true
	case "Float64":
		return "float64", true
	case "Bool":
		return "bool", true
	case "UUID":
		return "types.UUID", true
	case "IPv4":
		return "types.IPv4", true
	case "IPv6":
		return "types.IPv6", true
	case "Int128":
		return "types.Int128", true
	case "Int256":
		return "types.Int256", true
	case "UInt128":
		return "types.Uint128", true
	case "UInt256":
		return "types.Uint256", true
	case "Decimal128":
		return "types.Decimal128", true
	case "Decimal256":
		return "types.Decimal256", true
	case "BFloat16":
		return "types.BFloat16", true
	case "Time":
		return "types.ChTime", true
	}
	// Decimal with scale parameter
	if strings.HasPrefix(chType, "Decimal32(") {
		return "types.Decimal32", true
	}
	if strings.HasPrefix(chType, "Decimal64(") {
		return "types.Decimal64", true
	}
	if strings.HasPrefix(chType, "Decimal128(") {
		return "types.Decimal128", true
	}
	if strings.HasPrefix(chType, "Decimal256(") {
		return "types.Decimal256", true
	}
	if strings.HasPrefix(chType, "Time64(") {
		return "types.ChTime64", true
	}
	return "", false
}

// decimalPSToGoType maps a Decimal(P, S) chtype to the corresponding Go type
// based on the precision value.
func decimalPSToGoType(chType string) (string, bool) {
	if !strings.HasPrefix(chType, "Decimal(") || !strings.HasSuffix(chType, ")") {
		return "", false
	}
	args := chType[len("Decimal(") : len(chType)-1]
	precStr, _, ok := strings.Cut(args, ",")
	if !ok {
		return "", false
	}
	precStr = strings.TrimSpace(precStr)
	prec, err := strconv.Atoi(precStr)
	if err != nil {
		return "", false
	}
	switch {
	case prec <= 9:
		return "types.Decimal32", true
	case prec <= 18:
		return "types.Decimal64", true
	case prec <= 38:
		return "types.Decimal128", true
	case prec <= 76:
		return "types.Decimal256", true
	default:
		return "", false
	}
}
