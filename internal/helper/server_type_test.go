package helper

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A type that is not whole is no panic, and is left for the parser to refuse.
func TestServerTypeNotWhole(t *testing.T) {
	for _, s := range []string{"", "`", "``", "`a", "'", `'\`, "`\\", "Variant(", "Variant(`", "Enum8(a", ")", "a)b", "Tuple(`a` ,"} {
		assert.NotPanics(t, func() { ServerType([]byte(s)) }, s)
	}
	assert.Equal(t, "a)b", string(ServerType([]byte("a)b"))))
}
