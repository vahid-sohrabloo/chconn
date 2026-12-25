package helper

import "strings"

// SQLComment returns the length of the comment that query starts with, or 0.
func SQLComment(query string) int {
	switch {
	case strings.HasPrefix(query, "/*"): // they can be in each other
		depth := 1
		for i := 2; i < len(query); i++ {
			switch {
			case strings.HasPrefix(query[i:], "/*"):
				depth++
				i++
			case strings.HasPrefix(query[i:], "*/"):
				depth--
				i++
				if depth == 0 {
					return i + 1
				}
			}
		}
	case strings.HasPrefix(query, "--"), strings.HasPrefix(query, "//"),
		strings.HasPrefix(query, "# "), strings.HasPrefix(query, "#!"):
		if end := strings.IndexByte(query, '\n'); end >= 0 {
			return end + 1
		}
	default:
		return 0
	}
	return len(query)
}

// SQLQuoted returns the length of the string or the quoted name that query starts with, or 0.
func SQLQuoted(query string) int {
	if query == "" {
		return 0
	}
	quote := query[0]
	switch quote {
	case '\'', '"', '`':
	case '$': // $tag$text$tag$
		end := strings.IndexByte(query[1:], '$')
		if end < 0 {
			return 0
		}
		tag := query[:end+2]
		if n := strings.Index(query[len(tag):], tag); n >= 0 {
			return n + 2*len(tag)
		}
		return 0
	default:
		return 0
	}
	for i := 1; i < len(query); i++ {
		switch {
		case query[i] == '\\':
			i++
		case query[i] != quote:
		case i+1 < len(query) && query[i+1] == quote: // a doubled quote is one
			i++
		default:
			return i + 1
		}
	}
	return len(query)
}

// wordLen returns the length of the word that query starts with, or 0. A $ can be in it.
func wordLen(query string) int {
	n := 0
	for n < len(query) && (isWordByte(query[n]) || n > 0 && query[n] == '$') {
		n++
	}
	return n
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

func isSpace(b byte) bool { return b == ' ' || b >= '\t' && b <= '\r' }
