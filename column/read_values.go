package column

import (
	"io"
	"slices"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// maxValuesChunk bounds, in bytes, how much readValues allocates ahead of the
// data: 1 GiB. The columns of nearly all blocks are smaller, and read at once.
// It is a variable for the tests.
var maxValuesChunk = 1 << 30

// readValues reads n values of size bytes each into buf, or a new slice when
// they do not fit. More than maxValuesChunk grow as they arrive, so a corrupt n
// can't allocate much more than the input holds.
func readValues[T any](r *readerwriter.Reader, buf []T, n, size int, needClear bool) ([]T, error) {
	if err := r.CheckLen(n, size); err != nil {
		return buf[:0], err
	}
	if n <= max(maxValuesChunk/size, len(buf)) {
		buf = helper.ResetSlice(buf, n, needClear)
		if n == 0 {
			return buf, nil
		}
		_, err := r.Read(helper.ConvertToByte(buf, size))
		return buf, err
	}
	buf = buf[:0]
	for len(buf) < n {
		read := len(buf)
		more := min(n-read, max(read, maxValuesChunk/size))
		buf = slices.Grow(buf, more)[:read+more]
		if _, err := r.Read(helper.ConvertToByte(buf[read:], size)); err != nil {
			if err == io.EOF && read > 0 {
				err = io.ErrUnexpectedEOF
			}
			return buf[:read], err
		}
	}
	return buf, nil
}
