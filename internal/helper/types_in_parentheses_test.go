package helper

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTypesInParenthesesQuotesAndSpaces(t *testing.T) {
	type col struct{ name, typ string }
	for in, want := range map[string][]col{
		"String, UInt8":                       {{"", "String"}, {"", "UInt8"}},
		"String,UInt8":                        {{"", "String"}, {"", "UInt8"}},
		"a UInt8,  b Map(String,UInt8)":       {{"a", "UInt8"}, {"b", "Map(String,UInt8)"}},
		"Enum8('a, b' = 1, ')\\'' = 2), Int8": {{"", "Enum8('a, b' = 1, ')\\'' = 2)"}, {"", "Int8"}},
		"`x\\\\` Int8, `y\\`,z` Int16":        {{"x\\", "Int8"}, {"y`,z", "Int16"}},
	} {
		got, err := TypesInParentheses([]byte(in))
		require.NoError(t, err, in)
		var cols []col
		for _, c := range got {
			cols = append(cols, col{string(c.Name), string(c.ChType)})
		}
		assert.Equal(t, want, cols, in)
	}
	for _, in := range []string{"a UInt8,", "a UInt8, ", "Int8,,Int8"} {
		_, err := TypesInParentheses([]byte(in))
		require.Error(t, err, in)
	}
}
