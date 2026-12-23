package column

import (
	"reflect"
	"slices"
)

// wordSize is the size of the numbers a value of type t is made of, whose
// bytes a big-endian machine has in the other order than the server. Wide
// integers are made of words, the lowest first, as the server has them, and
// arrays of bytes, such as a UUID, are as they were sent.
func wordSize(t reflect.Type) int {
	switch t.Kind() {
	case reflect.Array:
		return wordSize(t.Elem())
	case reflect.Struct:
		return wordSize(t.Field(0).Type)
	default:
		return int(t.Size())
	}
}

// swapWords turns the bytes of each word of b around.
func swapWords(b []byte, word int) {
	if word < 2 {
		return
	}
	for ; len(b) >= word; b = b[word:] {
		slices.Reverse(b[:word])
	}
}
