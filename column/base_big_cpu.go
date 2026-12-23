//go:build !(386 || amd64 || amd64p32 || arm || arm64 || loong64 || mipsle || mips64le || mips64p32le || ppc64le || riscv || riscv64 || wasm)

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
	if word == 1 {
		n, err := w.Write(s)
		return int64(n), err
	}
	// The values stay as they are for others that read them.
	const chunk = 32 << 10
	var written int64
	buf := make([]byte, 0, min(len(s), chunk))
	for len(s) > 0 {
		buf = append(buf[:0], s[:min(len(s), chunk)]...)
		s = s[len(buf):]
		swapWords(buf, word)
		n, err := w.Write(buf)
		written += int64(n)
		if err != nil {
			return written, err
		}
	}
	return written, nil
}
