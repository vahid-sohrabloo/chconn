package helper

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

func IsEnum8(chType []byte) bool {
	return len(chType) > Enum8StrLen && (string(chType[:Enum8StrLen]) == Enum8Str)
}

// ExtractEnum returns the names of the values of an Enum, from what is between
// its parentheses.
func ExtractEnum(data []byte) (map[int16]string, error) {
	names := make(map[int16]string)
	data = bytes.TrimSpace(data)
	for len(data) > 0 {
		name, rest, err := quotedName(data)
		if err != nil {
			return nil, err
		}
		rest, ok := bytes.CutPrefix(bytes.TrimSpace(rest), []byte("="))
		if !ok {
			return nil, fmt.Errorf("invalid enum: no = after %q", name)
		}
		number, next, more := bytes.Cut(rest, []byte(","))
		id, err := strconv.ParseInt(string(bytes.TrimSpace(number)), 10, 16)
		if err != nil {
			return nil, fmt.Errorf("invalid enum id of %q: %s", name, number)
		}
		names[int16(id)] = name
		data = bytes.TrimSpace(next)
		if more && len(data) == 0 {
			return nil, fmt.Errorf("invalid enum: nothing after the last comma")
		}
	}
	return names, nil
}

// Unescape returns what c stands for after a backslash.
func Unescape(c byte) byte {
	if i := strings.IndexByte("0abfnrtv", c); i >= 0 {
		return "\x00\a\b\f\n\r\t\v"[i]
	}
	return c
}

// quotedName returns the name in single quotes that data starts with, without
// its escapes, and what follows it.
func quotedName(data []byte) (name string, rest []byte, err error) {
	if data[0] == '\'' {
		var b []byte
		for i := 1; i < len(data); i++ {
			switch data[i] {
			case '\'':
				return string(b), data[i+1:], nil
			case '\\':
				i++
				if i == len(data) {
					continue
				}
				b = append(b, Unescape(data[i]))
				continue
			}
			b = append(b, data[i])
		}
	}
	return "", nil, fmt.Errorf("invalid enum name: %s", data)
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

// lazyRegexp returns expr as a function that compiles it on the first call.
func lazyRegexp(expr string) func() *regexp.Regexp {
	return sync.OnceValue(func() *regexp.Regexp { return regexp.MustCompile(expr) })
}

// The server writes a name that is plain without quotes, but for some words.
var plainName = lazyRegexp("^[A-Za-z_][A-Za-z0-9_]*$")

// nameStyle is how the names in a type are written.
type nameStyle struct {
	reserved func() *regexp.Regexp // the plain names in quotes
	skip     bool                  // whether skip is too, as a typed path of a JSON
	add      bool                  // add quotes that are missing
	keep     bool                  // keep the order of the types of a Variant
	asIs     bool                  // take no quotes away
}

var (
	styleGiven = nameStyle{reserved: lazyRegexp("(?i)^(all|distinct|from|null|select|table|values)$"), skip: true}
	// versionStyles are those of ClickHouse 24.8, 25.8, 26.3 and 26.8.
	versionStyles = [...]nameStyle{
		{reserved: lazyRegexp("(?i)^(all|distinct|null|table)$"), add: true},
		{reserved: lazyRegexp("(?i)^(all|distinct|null|table)$"), skip: true, add: true},
		{reserved: lazyRegexp("(?i)^(all|distinct|null|select|table)$"), skip: true, add: true},
		{reserved: styleGiven.reserved, skip: true, add: true},
	}
	// styleQuoteSkips only adds the quotes of skip.
	styleQuoteSkips = nameStyle{reserved: lazyRegexp("^$"), skip: true, add: true, keep: true, asIs: true}
	skipName        = lazyRegexp(`(?i)\bskip\b`)
	varyingName     = lazyRegexp(`(?i)\b(from|select|skip|values)\b`)
)

func (s *nameStyle) quotes(name []byte, jsonPath bool) bool {
	return s.reserved().Match(name) || s.skip && jsonPath && bytes.EqualFold(name, []byte("skip"))
}

// nameEscaper writes a name in backticks as the server does.
var nameEscaper = strings.NewReplacer("\\", `\\`, "`", "\\`",
	"\b", `\b`, "\f", `\f`, "\n", `\n`, "\r", `\r`, "\t", `\t`, "\x00", `\0`)

// QuoteName returns the name of an element of a Tuple as it is in a type.
func QuoteName(name string) string {
	if plainName().MatchString(name) && !styleGiven.reserved().MatchString(name) {
		return name
	}
	return "`" + nameEscaper.Replace(name) + "`"
}

// ServerType returns the type b as the server writes it: one space after each
// comma and around the = of an Enum, no quotes around a plain name, the types
// of a Variant by name, the values of an Enum by number. What a server wrote
// stays as it is.
func ServerType(b []byte) []byte {
	if bytes.IndexByte(b, '(') < 0 {
		return b
	}
	return styleGiven.write(b)
}

// TypeNames returns the names that the server versions give the type b, one for
// each way of writing names, or nil if it is the same for all.
func TypeNames(b []byte) [][]byte {
	if bytes.IndexByte(b, '(') < 0 || !varyingName().Match(b) {
		return nil
	}
	names := make([][]byte, len(versionStyles))
	same := true
	for i := range versionStyles {
		names[i] = versionStyles[i].write(b)
		same = same && bytes.Equal(names[i], names[0])
	}
	if same {
		return nil
	}
	return names
}

// VariantOrderVaries reports whether b has a Variant whose types the server
// versions put in different orders.
func VariantOrderVaries(b []byte) bool {
	return !VariantOrderIs(versionStyles[0].write(b), 0, len(versionStyles)-1)
}

// VariantOrderIs reports whether the Variants in b have their types in the order
// of the versions from to to, see [NameVersions].
func VariantOrderIs(b []byte, from, to int) bool {
	names := TypeNames(b)
	if names == nil {
		return true
	}
	// The same quotes for all, so that only the order can differ.
	inOrder := versionStyles[0]
	inOrder.keep = true
	given := inOrder.write(b)
	return !slices.ContainsFunc(names[from:to+1], func(name []byte) bool { return !bytes.Equal(inOrder.write(name), given) })
}

// NameVersions returns the first and last index in [TypeNames] of the names the
// server may write: two if its version is between two known ones, and all for a
// nil server.
func NameVersions(server *shared.ServerInfo) (from, to int) {
	last := len(versionStyles) - 1
	if server == nil || server.MajorVersion == 0 { // not known
		return 0, last
	}
	version := server.MajorVersion*100 + server.MinorVersion
	known := [len(versionStyles)]uint64{2408, 2508, 2603, 2608}
	for from < last && known[from+1] <= version {
		from++
	}
	for to < last && known[to] < version {
		to++
	}
	return from, to
}

// QuoteSkips returns the type b with quotes around each typed path skip of a
// JSON: 24.8 writes it without, and then reads its own name as the keyword SKIP.
func QuoteSkips(b []byte) []byte {
	if !bytes.Contains(b, []byte("JSON(")) || !skipName().Match(b) {
		return b
	}
	return styleQuoteSkips.write(b)
}

// IsJSONSkip reports whether an entry of a JSON type is SKIP and a path, not a
// typed path of that name. A server writes the keyword in capitals; only a type
// has arguments.
func IsJSONSkip(entry ColumnData) bool {
	return string(entry.Name) == "SKIP" && !entry.Quoted && !isTypeOfPath(entry.ChType)
}

func isTypeOfPath(b []byte) bool {
	return len(b) > 0 && b[0] != '`' && b[0] != '\'' && b[len(b)-1] == ')' && !bytes.HasPrefix(b, []byte("REGEXP "))
}

func (s *nameStyle) write(b []byte) []byte {
	types, rest := s.types(b, "")
	if len(rest) != 0 {
		return b
	}
	return bytes.Join(types, []byte(", "))
}

// types returns the types in b, the parameters of the type parent, up to the
// parenthesis that closes them, and what is left from there.
//
//nolint:gocyclo
func (s *nameStyle) types(b []byte, parent string) (types [][]byte, rest []byte) {
	isJSON := parent == "JSON"
	named := s.add && (isJSON || parent == "Tuple" || parent == "Nested")
	var t []byte
	word := 0 // where the last word of t starts
	end := func() []byte {
		if path, ok := bytes.CutPrefix(t, []byte("SKIP ")); ok && s.add && isJSON && s.quotes(path, false) {
			return fmt.Appendf(nil, "SKIP `%s`", path)
		}
		return t
	}
	for len(b) > 0 {
		n := 1
		switch b[0] {
		case '\'', '`':
			n = quotedLen(b)
			name := bytes.Trim(b[:n], "`")
			if len(name) == n-2 && plainName().Match(name) && !s.asIs && !s.quotes(name, isJSON && len(t) == 0) {
				t, b = append(t, name...), b[n:]
				continue
			}
		case ' ':
			keyword := isJSON && string(t) == "SKIP" && !isTypeOfPath(firstParam(b[1:]))
			if named && word == 0 && !keyword && s.quotes(t, isJSON) {
				t = fmt.Appendf(nil, "`%s`", t)
			}
			word = len(t) + 1
		case ',':
			types, t, word = append(types, end()), nil, 0
			b = bytes.TrimLeft(b[1:], " ")
			continue
		case ')':
			return append(types, end()), b
		case '(':
			var args [][]byte
			outer := string(t[word:])
			args, b = s.types(b[1:], outer)
			s.sortParams(outer, args)
			t = append(append(t, '('), bytes.Join(args, []byte(", "))...)
			n = min(1, len(b)) // the closing parenthesis
		}
		t = append(t, b[:n]...)
		b = b[n:]
	}
	return append(types, end()), nil
}

// quotedLen returns the length of the name in quotes that b starts with.
func quotedLen(b []byte) int {
	n := 1
	for n < len(b) && b[n] != b[0] {
		if b[n] == '\\' {
			n++
		}
		n++
	}
	return min(n+1, len(b))
}

// firstParam returns b up to the comma or parenthesis that ends a parameter.
func firstParam(b []byte) []byte {
	depth := 0
	for i := 0; i < len(b); i++ {
		switch b[i] {
		case '\'', '`':
			i += quotedLen(b[i:]) - 1
		case '(':
			depth++
		case ')', ',':
			if depth == 0 {
				return b[:i]
			}
			if b[i] == ')' {
				depth--
			}
		}
	}
	return b
}

// sortParams puts the parameters of a Variant or an Enum in the server's order.
func (s *nameStyle) sortParams(outer string, params [][]byte) {
	switch outer {
	case "Variant":
		if !s.keep {
			slices.SortFunc(params, bytes.Compare)
		}
	case "Enum8", "Enum16":
		for i, param := range params {
			if name, value, ok := bytes.CutLast(param, []byte("=")); ok {
				params[i] = fmt.Appendf(nil, "%s = %s", bytes.TrimSpace(name), bytes.TrimSpace(value))
			}
		}
		slices.SortStableFunc(params, func(x, y []byte) int { return enumValue(x) - enumValue(y) })
	}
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
					i++
					name = append(append(name, b[start:i-1]...), Unescape(b[i]))
					start = i + 1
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
			return bytes.TrimSpace(chType[i+1 : max(i+1, len(chType)-1)])
		}
	}
	// No nested type: a malformed type, as from a corrupt block.
	return nil
}
