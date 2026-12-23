package readerwriter

import (
	"bytes"
	"encoding/binary"
	"io"
	"unsafe"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// Writer is a helper to write data into bytes.Buffer
type Writer struct {
	output *bytes.Buffer
	// Server is the server written to; nil for a file.
	Server  *shared.ServerInfo
	scratch [binary.MaxVarintLen64]byte
}

// RevisionWriter is a writer for the data of columns that tells them the
// protocol revision to lay it out by.
type RevisionWriter struct {
	io.Writer
	Revision uint64
}

// Revision returns the protocol revision of the data written to w: that of a
// *RevisionWriter, and 0, that of Native files, for any other writer.
func Revision(w io.Writer) uint64 {
	if rw, ok := w.(*RevisionWriter); ok {
		return rw.Revision
	}
	return 0
}

// NewWriter get new writer
func NewWriter() *Writer {
	return &Writer{
		output: &bytes.Buffer{},
	}
}

// OldDynamic reports whether the server written to, such as 24.8, knows only the
// first version of the serialization of Dynamic and JSON.
func (w *Writer) OldDynamic() bool {
	return w.Server != nil && w.Server.Revision < helper.DbmsMinRevisionWithV2DynamicAndJSONSerialization
}

// Uvarint write a variable uint64 value into writer
func (w *Writer) Uvarint(v uint64) {
	ln := binary.PutUvarint(w.scratch[:binary.MaxVarintLen64], v)
	w.Write(w.scratch[:ln])
}

// Int32 write Int32 value
func (w *Writer) Int32(v int32) {
	w.Uint32(uint32(v))
}

// Uint8 write Uint8 value
func (w *Writer) Uint8(v uint8) {
	w.output.WriteByte(v)
}

// Uint32 write Uint32 value
func (w *Writer) Uint32(v uint32) {
	w.scratch[0] = byte(v)
	w.scratch[1] = byte(v >> 8)
	w.scratch[2] = byte(v >> 16)
	w.scratch[3] = byte(v >> 24)
	w.Write(w.scratch[:4])
}

// Uint64 write Uint64 value
func (w *Writer) Uint64(v uint64) {
	w.scratch[0] = byte(v)
	w.scratch[1] = byte(v >> 8)
	w.scratch[2] = byte(v >> 16)
	w.scratch[3] = byte(v >> 24)
	w.scratch[4] = byte(v >> 32)
	w.scratch[5] = byte(v >> 40)
	w.scratch[6] = byte(v >> 48)
	w.scratch[7] = byte(v >> 56)
	w.Write(w.scratch[:8])
}

// String write string
func (w *Writer) String(v string) {
	str := str2Bytes(v)
	w.Uvarint(uint64(len(str)))
	w.Write(str)
}

// ByteString write []byte
func (w *Writer) ByteString(v []byte) {
	w.Uvarint(uint64(len(v)))
	w.Write(v)
}

// Write write raw []byte data
func (w *Writer) Write(b []byte) {
	w.output.Write(b)
}

// WriteTo implement WriteTo
func (w *Writer) WriteTo(wt io.Writer) (int64, error) {
	return w.output.WriteTo(wt)
}

// Reset reset all data
func (w *Writer) Reset() {
	w.output.Reset()
}

// Output get raw *bytes.Buffer
func (w *Writer) Output() *bytes.Buffer {
	return w.output
}

func str2Bytes(str string) []byte {
	return unsafe.Slice(unsafe.StringData(str), len(str))
}
