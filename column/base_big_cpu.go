//go:build !(386 || amd64 || amd64p32 || arm || arm64 || mipsle || mips64le || mips64p32le || ppc64le || riscv || riscv64)
// +build !386,!amd64,!amd64p32,!arm,!arm64,!mipsle,!mips64le,!mips64p32le,!ppc64le,!riscv,!riscv64

package column

import (
	"io"
	"reflect"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

func (c *Base[T]) readBufferHook() {
	swapWords(helper.ConvertToByte(c.values, c.size), wordSize(reflect.TypeFor[T]()))
}

func toLittleEndian[T any](value []byte) {
	swapWords(value, wordSize(reflect.TypeFor[T]()))
}

func (c *Base[T]) WriteTo(w io.Writer) (int64, error) {
	s, word := helper.ConvertToByte(c.values, c.size), wordSize(reflect.TypeFor[T]())
	swapWords(s, word)
	defer swapWords(s, word) // the values stay in the column
	n, err := w.Write(s)
	return int64(n), err
}
