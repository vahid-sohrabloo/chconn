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
	chType := strings.Join(strings.Fields(parameterType(query, name)), "") // only its start counts
	if chType == "" {
		return text
	}
	inner := strings.TrimPrefix(chType, "LowCardinality(")
	inner, nullable := strings.CutPrefix(inner, "Nullable(")
	if nullable && text == `\N` { // NULL
		return text
	}
	for _, quoted := range []string{"Array(", "Tuple(", "Map(", "Nested(", "Identifier"} {
		if strings.HasPrefix(inner, quoted) {
			return text
		}
	}
	return parameterEscapes.Replace(text)
}

// parameterType returns the type of a parameter, from its {name:Type} in query.
func parameterType(query, name string) string {
	for query != "" {
		switch {
		case query[0] == '\'' || query[0] == '"' || query[0] == '`':
			query = afterQuoted(query)
			continue
		case strings.HasPrefix(query, "--"):
			_, query, _ = strings.Cut(query, "\n")
			continue
		case strings.HasPrefix(query, "/*"):
			_, query, _ = strings.Cut(query, "*/")
			continue
		}
		is := query[0] == '{'
		query = query[1:]
		if !is {
			continue
		}
		rest, ok := strings.CutPrefix(strings.TrimSpace(query), name)
		if !ok {
			continue
		}
		if rest, ok = strings.CutPrefix(strings.TrimSpace(rest), ":"); ok {
			chType, _, _ := strings.Cut(rest, "}")
			return chType
		}
	}
	return ""
}

// afterQuoted returns what is after the literal or the name that query starts with.
func afterQuoted(query string) string {
	for i := 1; i < len(query); i++ {
		switch query[i] {
		case '\\':
			i++
		case query[0]:
			return query[i+1:]
		}
	}
	return ""
}
