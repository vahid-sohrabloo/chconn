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
	if chType == "" {
		return text
	}
	if args, ok := strings.CutPrefix(chType, "SimpleAggregateFunction("); ok {
		chType = afterArgument(args)
	}
	chType = strings.TrimPrefix(chType, "LowCardinality(")
	chType, nullable := strings.CutPrefix(chType, "Nullable(")
	if nullable && text == `\N` { // NULL
		return text
	}
	for _, quoted := range []string{"Array(", "Tuple(", "Map(", "Nested(", "Identifier"} {
		if strings.HasPrefix(chType, quoted) {
			return text
		}
	}
	return parameterEscapes.Replace(text)
}

// afterArgument returns what is after the first of args.
func afterArgument(args string) string {
	depth := 0
	for i := range len(args) {
		switch args[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				return args[i+1:]
			}
		}
	}
	return ""
}

// parameterType returns the type of a parameter, from its {name:Type} in query, without
// spaces and comments.
func parameterType(query, name string) string {
	for query != "" {
		if n := SQLComment(query) + SQLQuoted(query) + wordLen(query); n > 0 {
			query = query[n:]
			continue
		}
		is := query[0] == '{'
		query = query[1:]
		if !is {
			continue
		}
		if chType, ok := strings.CutPrefix(compact(query), name+":"); ok {
			return chType
		}
	}
	return ""
}

// compact returns query up to its first brace, without spaces and comments.
func compact(query string) string {
	var b strings.Builder
	for query != "" && query[0] != '}' && query[0] != '{' {
		if n := SQLComment(query); n > 0 {
			query = query[n:]
			continue
		}
		n := max(SQLQuoted(query), 1)
		if n > 1 || !isSpace(query[0]) {
			b.WriteString(query[:n])
		}
		query = query[n:]
	}
	return b.String()
}
