package helper

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strconv"
)

func IsEnum8(chType []byte) bool {
	return len(chType) > Enum8StrLen && (string(chType[:Enum8StrLen]) == Enum8Str)
}

func ExtractEnum(data []byte) (intToStringMap map[int16]string, stringToIntMap map[string]int16, err error) {
	enums := bytes.Split(data, []byte(", "))
	intToStringMap = make(map[int16]string)
	stringToIntMap = make(map[string]int16)
	for _, enum := range enums {
		parts := bytes.SplitN(enum, []byte(" = "), 2)
		if len(parts) != 2 {
			return nil, nil, fmt.Errorf("invalid enum: %s", enum)
		}

		id, err := strconv.ParseInt(string(parts[1]), 10, 8)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid enum id: %s", parts[1])
		}

		val := string(parts[0][1 : len(parts[0])-1])
		intToStringMap[int16(id)] = val
		stringToIntMap[val] = int16(id)
	}
	return intToStringMap, stringToIntMap, nil
}

func IsEnum16(chType []byte) bool {
	return len(chType) > Enum16StrLen && (string(chType[:Enum16StrLen]) == Enum16Str)
}

func IsDateTimeWithParam(chType []byte) bool {
	return len(chType) > DateTimeStrLen && (string(chType[:DateTimeStrLen]) == DateTimeStr)
}

func IsDateTime64(chType []byte) bool {
	return len(chType) > DateTime64StrLen && (string(chType[:DateTime64StrLen]) == DateTime64Str)
}

func IsTime64(chType []byte) bool {
	return len(chType) > Time64StrLen && (string(chType[:Time64StrLen]) == Time64Str)
}

func IsFixedString(chType []byte) bool {
	return len(chType) > FixedStringStrLen && (string(chType[:FixedStringStrLen]) == FixedStringStr)
}

func IsDecimal(chType []byte) bool {
	return len(chType) > DecimalStrLen && (string(chType[:DecimalStrLen]) == DecimalStr)
}

func IsRing(chType []byte) bool {
	return string(chType) == RingStr
}

func IsMultiPolygon(chType []byte) bool {
	return string(chType) == MultiPolygonStr
}

func IsLineString(chType []byte) bool {
	return string(chType) == LineStringStr
}

func IsMultiLineString(chType []byte) bool {
	return string(chType) == MultiLineStringStr
}

func IsNothing(chType []byte) bool {
	return string(chType) == NothingStr
}

func IsNested(chType []byte) bool {
	return len(chType) > LenNestedStr && string(chType[:LenNestedStr]) == NestedStr
}

func NestedToArrayType(chType []byte) []byte {
	if IsNested(chType) {
		newChType := make([]byte, 0, len(chType)-LenNestedStr+LenArrayStr+LenTupleStr+1)
		newChType = append(newChType, "Array(Tuple("...)
		newChType = append(newChType, chType[LenNestedStr:]...)
		newChType = append(newChType, ')')
		return newChType
	}
	return chType
}

func IsArray(chType []byte) bool {
	return len(chType) > LenArrayStr && string(chType[:LenArrayStr]) == ArrayStr
}

func IsPolygon(chType []byte) bool {
	return string(chType) == PolygonStr
}

func IsString(chType []byte) bool {
	return string(chType) == StringStr
}

func IsLowCardinality(chType []byte) bool {
	return len(chType) > LenLowCardinalityStr && string(chType[:LenLowCardinalityStr]) == LowCardinalityStr
}

func IsNullableLowCardinality(chType []byte) bool {
	return len(chType) > LenLowCardinalityNullableStr &&
		string(chType[:LenLowCardinalityNullableStr]) == LowCardinalityNullableStr
}

func IsMap(chType []byte) bool {
	return len(chType) > LenMapStr && string(chType[:LenMapStr]) == MapStr
}

func IsNullable(chType []byte) bool {
	return len(chType) > LenNullableStr && string(chType[:LenNullableStr]) == NullableStr
}

func IsPoint(chType []byte) bool {
	return string(chType) == PointStr
}

func IsTuple(chType []byte) bool {
	return len(chType) > LenTupleStr && string(chType[:LenTupleStr]) == TupleStr
}

func IsVariant(chType []byte) bool {
	return len(chType) > LenVariantStr && string(chType[:LenVariantStr]) == VariantStr
}

func IsDynamic(chType []byte) bool {
	if len(chType) < LenDynamicStr {
		return false
	}
	if string(chType[:LenDynamicStr]) != DynamicStr {
		return false
	}
	if len(chType) == LenDynamicStr {
		return true
	}
	return chType[LenDynamicStr] == '('
}

func IsJSON(chType []byte) bool {
	if len(chType) < LenJSONStr {
		return false
	}
	if string(chType[:LenJSONStr]) != JSONStr {
		return false
	}
	if len(chType) == LenJSONStr {
		return true
	}
	return chType[LenJSONStr] == '('
}

type ColumnData struct {
	ChType, Name []byte
	// Quoted is set when the name was in backticks.
	Quoted bool
}

// TypesInParentheses splits what is between the parentheses of a type at its commas.
func TypesInParentheses(b []byte) ([]ColumnData, error) {
	if len(b) == 0 {
		return nil, nil
	}
	var columns []ColumnData
	var openFunc int
	var quote byte // the open quote, or 0
	var escaped bool
	cur := 0
	for i, char := range b {
		if quote != 0 {
			// The names of an Enum, and quoted identifiers: a backslash escapes
			// the next byte.
			switch {
			case escaped:
				escaped = false
			case char == '\\':
				escaped = true
			case char == quote:
				quote = 0
			}
			continue
		}
		if char == '\'' || char == '`' {
			quote = char
			continue
		}
		if char == ',' {
			if openFunc == 0 {
				if cur > i {
					return nil, fmt.Errorf("missing type between commas in %s", b)
				}
				colData, err := SplitNameType(b[cur:i])
				if err != nil {
					return nil, err
				}
				columns = append(columns, colData)
				// The server writes ", "; a type given by a user may not.
				for cur = i + 1; cur < len(b) && b[cur] == ' '; {
					cur++
				}
			}
			continue
		}
		if char == '(' {
			openFunc++
			continue
		}
		if char == ')' {
			openFunc--
			continue
		}
	}
	if cur > len(b) {
		return nil, fmt.Errorf("missing type after the last comma in %s", b)
	}
	colData, err := SplitNameType(b[cur:])
	if err != nil {
		return nil, err
	}
	return append(columns, colData), nil
}

// The server writes a name that is plain without quotes, but for some words:
// which ones depends on its version.
var (
	plainName    = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$")
	reservedName = regexp.MustCompile("(?i)^(all|distinct|from|null|select|table|values)$")
)

// ServerType returns the type b as the server writes it: one space after each
// comma and around the = of an Enum, no quotes around a plain name, the types
// of a Variant by name, the values of an Enum by number. What a server wrote
// stays as it is.
func ServerType(b []byte) []byte {
	types, rest := serverTypes(b)
	if len(rest) != 0 {
		return b
	}
	return bytes.Join(types, []byte(", "))
}

// serverTypes returns the types in b up to the parenthesis that closes them,
// and what is left from there.
func serverTypes(b []byte) (types [][]byte, rest []byte) {
	var t []byte
	word := 0 // where the last word of t starts
	for len(b) > 0 {
		n := 1
		switch b[0] {
		case '\'', '`':
			for n < len(b) && b[n] != b[0] {
				if b[n] == '\\' {
					n++
				}
				n++
			}
			n = min(n+1, len(b))
			if name := bytes.Trim(b[:n], "`"); len(name) == n-2 && plainName.Match(name) && !reservedName.Match(name) {
				t, b = append(t, name...), b[n:]
				continue
			}
		case ' ':
			word = len(t) + 1
		case ',':
			types, t, word = append(types, t), nil, 0
			b = bytes.TrimLeft(b[1:], " ")
			continue
		case ')':
			return append(types, t), b
		case '(':
			var args [][]byte
			args, b = serverTypes(b[1:])
			switch string(t[word:]) {
			case "Variant":
				slices.SortFunc(args, bytes.Compare)
			case "Enum8", "Enum16":
				for i, arg := range args {
					if name, value, ok := bytes.CutLast(arg, []byte("=")); ok {
						args[i] = fmt.Appendf(nil, "%s = %s", bytes.TrimSpace(name), bytes.TrimSpace(value))
					}
				}
				slices.SortStableFunc(args, func(x, y []byte) int { return enumValue(x) - enumValue(y) })
			}
			t = append(append(t, '('), bytes.Join(args, []byte(", "))...)
			n = min(1, len(b)) // the closing parenthesis
		}
		t = append(t, b[:n]...)
		b = b[n:]
	}
	return append(types, t), nil
}

func enumValue(item []byte) int {
	v, _ := strconv.Atoi(string(item[bytes.LastIndexByte(item, ' ')+1:]))
	return v
}

func SplitNameType(b []byte) (ColumnData, error) {
	if len(b) == 0 {
		return ColumnData{}, fmt.Errorf("empty type")
	}
	// for example: `date f` Array(String)
	if b[0] == '`' {
		b = b[1:]
		var name []byte // the name without its escapes, when it has any
		start := 0
		for i := 0; i < len(b); i++ {
			switch b[i] {
			case '\\':
				if i+1 < len(b) {
					name = append(name, b[start:i]...)
					i++
					start = i
				}
			case '`':
				if i+2 > len(b) {
					return ColumnData{}, fmt.Errorf("missing type after %s", b)
				}
				if start > 0 {
					name = append(name, b[start:i]...)
				} else {
					name = b[:i]
				}
				return ColumnData{
					Name:   name,
					ChType: b[i+2:],
					Quoted: true,
				}, nil
			}
		}
		return ColumnData{}, fmt.Errorf("cannot find closing backtick in %s", b)
	}
	for i, char := range b {
		if char == '(' {
			break
		}
		if char == ' ' {
			return ColumnData{
				Name:   b[:i],
				ChType: b[i+1:],
			}, nil
		}
	}
	return ColumnData{
		ChType: b,
	}, nil
}

func FilterSimpleAggregate(chType []byte) []byte {
	if len(chType) <= SimpleAggregateStrLen || (string(chType[:SimpleAggregateStrLen]) != SimpleAggregateStr) {
		return chType
	}
	chType = chType[SimpleAggregateStrLen:]
	for i, v := range chType {
		if v == ',' {
			if i+2 > len(chType)-1 {
				return nil
			}
			return chType[i+2 : len(chType)-1]
		}
	}
	// No nested type: a malformed type, as from a corrupt block.
	return nil
}
