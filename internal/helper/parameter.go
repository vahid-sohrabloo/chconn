package helper

import "strings"

var parameterEscapes = strings.NewReplacer("\\", "\\\\", "\t", "\\t", "\n", "\\n")

// ParameterText returns text as the server has to get it for the parameter name of query.
// It reads the parameter as a field of a TSV file, where \b is one character and a tab is
// the end, but for the types that have quotes for the strings in them.
func ParameterText(query, name, text string) string {
	if !strings.ContainsAny(text, "\\\t\n") {
		return text
	}
	chType := parameterType(query, name)
	inner, nullable := strings.CutPrefix(chType, "Nullable(")
	if nullable && text == `\N` { // NULL
		return text
	}
	for _, quoted := range []string{"Array(", "Tuple(", "Map(", "Nested(", "Identifier"} {
		if strings.HasPrefix(inner, quoted) {
			return text
		}
	}
	if chType == "" {
		return text
	}
	return parameterEscapes.Replace(text)
}

// parameterType returns the type of a parameter, from its {name:Type} in query.
func parameterType(query, name string) string {
	for {
		_, rest, ok := strings.Cut(query, "{")
		if !ok {
			return ""
		}
		query = rest
		if rest, ok = strings.CutPrefix(strings.TrimSpace(rest), name); !ok {
			continue
		}
		if rest, ok = strings.CutPrefix(strings.TrimSpace(rest), ":"); !ok {
			continue
		}
		chType, _, _ := strings.Cut(rest, "}")
		return strings.TrimSpace(chType)
	}
}
