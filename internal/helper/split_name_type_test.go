package helper

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTypesInParenthesesNames(t *testing.T) {
	cols, err := TypesInParentheses([]byte("a Int64, b.c String, `x y` UInt8, Tuple(d Int8), e Tuple(f Int8)"))
	require.NoError(t, err)
	var names, chTypes []string
	for _, c := range cols {
		names = append(names, string(c.Name))
		chTypes = append(chTypes, string(c.ChType))
	}
	assert.Equal(t, []string{"a", "b.c", "x y", "", "e"}, names)
	assert.Equal(t, []string{"Int64", "String", "UInt8", "Tuple(d Int8)", "Tuple(f Int8)"}, chTypes)
}

func TestTypesInParenthesesEscapes(t *testing.T) {
	cols, err := TypesInParentheses([]byte("`a\\\\` Int8, `b\\`,c` String"))
	require.NoError(t, err)
	var names, chTypes []string
	for _, c := range cols {
		names = append(names, string(c.Name))
		chTypes = append(chTypes, string(c.ChType))
	}
	assert.Equal(t, []string{`a\\`, "b\\`,c"}, names)
	assert.Equal(t, []string{"Int8", "String"}, chTypes)
}

func TestTypesInParenthesesLiterals(t *testing.T) {
	cols, err := TypesInParentheses([]byte(`Enum8('a(' = 1, 'b\'' = 2), Float32`))
	require.NoError(t, err)
	var chTypes []string
	for _, c := range cols {
		chTypes = append(chTypes, string(c.ChType))
	}
	assert.Equal(t, []string{`Enum8('a(' = 1, 'b\'' = 2)`, "Float32"}, chTypes)
}
