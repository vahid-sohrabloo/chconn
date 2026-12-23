package readerwriter

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
)

// Reader is a helper to read data from reader
type Reader struct {
	mainReader     io.Reader
	input          io.Reader
	compressReader io.Reader
	scratch        [binary.MaxVarintLen64]byte
	revision       uint64
}

// NewReader get new Reader
func NewReader(input io.Reader) *Reader {
	return &Reader{
		input:      input,
		mainReader: input,
	}
}

// SetRevision sets the protocol revision of the data read, which some
// columns are laid out by. It is 0, that of Native files, until set.
func (r *Reader) SetRevision(revision uint64) {
	r.revision = revision
}

// Revision returns the protocol revision of the data read.
func (r *Reader) Revision() uint64 {
	return r.revision
}

// SetCompress set compress status
func (r *Reader) SetCompress(c bool) {
	if c {
		if r.compressReader == nil {
			r.compressReader = NewCompressReader(r.mainReader)
		}
		r.input = r.compressReader
		return
	}
	r.input = r.mainReader
}

// maxLen is the most bytes one read may claim, 1 TiB: a count past it is not
// one of data, also when the input can't tell how much it holds.
const maxLen = min(math.MaxInt, 1<<40)

// maxStringChunk bounds how far a string grows ahead of the bytes read.
const maxStringChunk = 1 << 20

// Len converts a length or count that was read. One past maxLen becomes -1,
// which CheckLen refuses: on a 32-bit platform int(n) could look valid.
func Len(n uint64) int {
	if n > maxLen {
		return -1
	}
	return int(n)
}

// CheckLen returns an error wrapping io.ErrUnexpectedEOF when n items of size
// bytes do not fit in the bytes left in the input, so a corrupt count fails
// before it is allocated. A negative n, such as a count above math.MaxInt
// converted to int, never fits. Only an uncompressed *bytes.Reader or
// *bytes.Buffer input is checked against its bytes left; others allow maxLen bytes.
func (r *Reader) CheckLen(n, size int) error {
	if n < 0 {
		return fmt.Errorf("invalid length %d: %w", n, io.ErrUnexpectedEOF)
	}
	if n == 0 || size <= 0 {
		return nil
	}
	if n > maxLen/size {
		return fmt.Errorf("invalid length: %d items of %d bytes: %w", n, size, io.ErrUnexpectedEOF)
	}
	var left int
	switch in := r.input.(type) {
	case *bytes.Reader:
		left = in.Len()
	case *bytes.Buffer:
		left = in.Len()
	default:
		return nil
	}
	if n > left/size {
		return fmt.Errorf("%d items of %d bytes exceed the %d bytes left: %w", n, size, left, io.ErrUnexpectedEOF)
	}
	return nil
}

// Buffered returns the bytes the input has already read ahead, without
// consuming them, or nil when the input can't expose them. The slice is valid
// until the next read; consume what was used with Discard.
func (r *Reader) Buffered() []byte {
	switch in := r.input.(type) {
	case *bufio.Reader:
		b, _ := in.Peek(in.Buffered())
		return b
	case *compressReader:
		return in.data[in.pos:]
	}
	return nil
}

// Discard consumes n bytes of those Buffered returned.
func (r *Reader) Discard(n int) {
	switch in := r.input.(type) {
	case *bufio.Reader:
		_, _ = in.Discard(n)
	case *compressReader:
		in.pos += int64(n)
	}
}

// Uvarint read variable uint64 value
func (r *Reader) Uvarint() (uint64, error) {
	return binary.ReadUvarint(r)
}

// Int32 read Int32 value
func (r *Reader) Int32() (int32, error) {
	v, err := r.Uint32()
	if err != nil {
		return 0, err
	}
	return int32(v), nil
}

// Uint32 read Uint32 value
func (r *Reader) Uint32() (uint32, error) {
	if _, err := io.ReadFull(r.input, r.scratch[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(r.scratch[:4]), nil
}

// Uint64 read Uint64 value
func (r *Reader) Uint64() (uint64, error) {
	if _, err := io.ReadFull(r.input, r.scratch[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(r.scratch[:8]), nil
}

// FixedString read FixedString value
func (r *Reader) FixedString(strlen int) ([]byte, error) {
	if err := r.CheckLen(strlen, 1); err != nil {
		return nil, err
	}
	buf := make([]byte, strlen)

	_, err := io.ReadFull(r, buf)
	return buf, err
}

// String read String value
func (r *Reader) String() (string, error) {
	str, err := r.ByteString()
	if err != nil {
		return "", err
	}
	return string(str), nil
}

// ByteString read string value as []byte
func (r *Reader) ByteString() ([]byte, error) {
	strLen, err := r.Uvarint()
	if err != nil {
		return nil, err
	}
	if strLen == 0 {
		return []byte{}, nil
	}
	n := Len(strLen)
	if err := r.CheckLen(n, 1); err != nil {
		return nil, err
	}
	return r.readString(nil, n)
}

// readString reads n bytes into buf, or a new slice when they do not fit. One
// past maxStringChunk grows as its bytes arrive, so a corrupt length can't
// allocate much more than the input holds.
func (r *Reader) readString(buf []byte, n int) ([]byte, error) {
	if cap(buf) < n {
		buf = make([]byte, min(n, maxStringChunk))
	} else {
		buf = buf[:n]
	}
	if _, err := r.Read(buf); err != nil {
		return nil, err
	}
	for len(buf) < n {
		read := len(buf)
		more := min(n-read, read)
		buf = slices.Grow(buf, more)[:read+more]
		if _, err := r.Read(buf[read:]); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return buf, nil
}

// ReadBytes read bytes and append to the input
func (r *Reader) ReadBytes(input []byte) ([]byte, error) {
	strLen, err := r.Uvarint()
	if err != nil {
		return input, fmt.Errorf("read string length: %w", err)
	}
	if strLen == 0 {
		return input, nil
	}
	n := Len(strLen)
	if err := r.CheckLen(n, 1); err != nil {
		return input, fmt.Errorf("read string: %w", err)
	}
	input, err = r.readString(input, n)
	if err != nil {
		return nil, fmt.Errorf("read string: %w", err)
	}
	return input, nil
}

// ReadByte read a single byte
func (r *Reader) ReadByte() (byte, error) {
	if _, err := r.input.Read(r.scratch[:1]); err != nil {
		return 0, err
	}
	return r.scratch[0], nil
}

// Read  implement Read
func (r *Reader) Read(buf []byte) (int, error) {
	return io.ReadFull(r.input, buf)
}
