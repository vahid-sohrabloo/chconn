package chconn

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

// insertQuery is what an INSERT without its data says.
type insertQuery struct {
	table   string   // or the call of a table function, as it is in the query
	columns []string // nil for all
	sql     string   // for data in Native
}

// parseInsert reads a query such as INSERT INTO t (a, b) SETTINGS c = 1 VALUES.
func parseInsert(query string) (*insertQuery, error) {
	s := &scanner{query: query}
	if !s.word("INSERT") {
		return nil, errors.New("the query is not an INSERT")
	}
	s.word("INTO")
	s.word("TABLE")
	function := s.word("FUNCTION")
	insert := &insertQuery{}
	start := s.start
	end := s.name()
	if function && s.token == "(" {
		end = s.parentheses()
	}
	if end == start {
		return nil, errors.New("the INSERT has no table")
	}
	insert.table = query[start:end]
	if s.token == "(" {
		columns, err := s.columns()
		if err != nil {
			return nil, err
		}
		insert.columns, end = columns, s.end
		s.next()
	}
	for s.token != "" {
		switch {
		case s.token == "(":
			end = s.parentheses()
			continue
		case s.token == "{": // a parameter, whose name can be any word
			for s.token != "" && s.token != "}" {
				s.next()
			}
		case s.word("VALUES"), s.word("FORMAT") && s.word("NATIVE"):
			s.word(";")
			if s.token != "" {
				return nil, errors.New("the INSERT has data in its query: use Exec")
			}
			continue
		case slices.ContainsFunc([]string{"FORMAT", "SELECT", "WITH", "FROM", "WATCH"}, s.is), strings.EqualFold(s.last, "FORMAT"):
			return nil, fmt.Errorf("the INSERT can't have %s %s", s.last, s.token)
		case s.word(";"):
			if s.token != "" {
				return nil, errors.New("there is more than one query")
			}
			continue
		}
		end = s.end
		s.next()
	}
	insert.sql = query[:end] + "\nFORMAT Native"
	return insert, nil
}

// inserts tells if a query is an INSERT, also after a WITH: its first INSERT or SELECT outside
// parentheses is INSERT.
func inserts(query string) bool {
	s := scanner{query: query}
	s.next()
	if !s.is("INSERT") && !s.is("WITH") {
		return false
	}
	for s.token != "" && !s.is("SELECT") {
		switch {
		case s.is("INSERT") && !strings.EqualFold(s.last, "WITH") && !strings.EqualFold(s.last, "AS") &&
			(s.last == "" || s.last == ")" || isWord(s.last) || helper.SQLQuoted(s.last) > 0): // or it is a name
			return true
		case s.token == "(":
			s.parentheses()
		default:
			s.next()
		}
	}
	return false
}

// scanner reads the tokens of a query: words, names and strings with their quotes, and
// single characters.
type scanner struct {
	query      string
	started    bool
	token      string // the current one, "" at the end
	last       string // the one before
	start, end int    // of the token
}

func (s *scanner) next() {
	s.started, s.last = true, s.token
	i := s.end
	for i < len(s.query) {
		rest := s.query[i:]
		r, size := utf8.DecodeRuneInString(rest)
		switch {
		case unicode.IsSpace(r):
			i += size
			continue
		case helper.SQLComment(rest) > 0:
			i += helper.SQLComment(rest)
			continue
		}
		break
	}
	s.start, s.end = i, i
	if i == len(s.query) {
		s.token = ""
		return
	}
	switch quoted := helper.SQLQuoted(s.query[i:]); {
	case quoted > 0:
		s.end += quoted
	case isWord(s.query[i:]):
		for s.end < len(s.query) && isWord(s.query[s.end:]) {
			_, size := utf8.DecodeRuneInString(s.query[s.end:])
			s.end += size
		}
	default:
		_, size := utf8.DecodeRuneInString(s.query[i:])
		s.end += size
	}
	s.token = s.query[s.start:s.end]
}

func isWord(s string) bool {
	r, _ := utf8.DecodeRuneInString(s)
	return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func (s *scanner) is(token string) bool { return strings.EqualFold(s.token, token) }

// word reads the token when it is this one.
func (s *scanner) word(token string) bool {
	if !s.started {
		s.next()
	}
	if !s.is(token) {
		return false
	}
	s.next()
	return true
}

// name reads a name such as db.t or {t:Identifier} and returns its end, or the start of the
// token when it is none.
func (s *scanner) name() (end int) {
	end = s.start
	for {
		switch {
		case s.token == "{":
			for s.token != "}" && s.token != "" {
				s.next()
			}
		case s.token == "" || !strings.ContainsRune("\"`", rune(s.token[0])) && !isWord(s.token):
			return end
		}
		end = s.end
		s.next()
		if s.token != "." {
			return end
		}
		s.next()
	}
}

// parentheses reads up to the end of the parentheses that the token opens.
func (s *scanner) parentheses() (end int) {
	for depth := 0; s.token != ""; {
		switch s.token {
		case "(":
			depth++
		case ")":
			depth--
		}
		end = s.end
		s.next()
		if depth == 0 {
			break
		}
	}
	return end
}

// columns reads a list of columns, to its last parenthesis.
func (s *scanner) columns() ([]string, error) {
	var columns []string
	for s.next(); ; s.next() {
		start := s.start
		if s.token == "*" && columns == nil {
			s.next()
			if s.token == ")" {
				return nil, nil
			}
		}
		if s.token == "{" {
			return nil, errors.New("a parameter can't be in the columns of an INSERT")
		}
		if s.name() == start {
			return nil, fmt.Errorf("the columns of the INSERT have to be names: %q is not", s.token)
		}
		name, err := unquoteName(s.query[start:s.start])
		if err != nil {
			return nil, err
		}
		columns = append(columns, name)
		switch s.token {
		case ")":
			return columns, nil
		case ",":
		default:
			return nil, fmt.Errorf("the columns of the INSERT have to be names: %q is not", s.token)
		}
	}
}

// unquoteName returns the name that the server has for one in a query, such as a.`b`.
func unquoteName(quoted string) (string, error) {
	s := &scanner{query: quoted}
	var name strings.Builder
	for s.next(); s.token != ""; s.next() {
		q := s.token[:1]
		if q != "`" && q != `"` {
			name.WriteString(s.token)
			continue
		}
		text := strings.ReplaceAll(strings.TrimSuffix(s.token[1:], q), q+q, q)
		if strings.Contains(text, `\`) {
			return "", fmt.Errorf("a name with a backslash can't be in the columns of an INSERT: %s", s.token)
		}
		name.WriteString(text)
	}
	return name.String(), nil
}
