package readerwriter

// copy from https://github.com/ClickHouse/ch-go/blob/4cde4e4bec24211c0bcdc6f385f4212d0ad522d9/compress/writer.go
// some changes to compatible with chconn

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/go-faster/city"
	"github.com/vahid-sohrabloo/fastcompress/lz4"
	"github.com/vahid-sohrabloo/fastcompress/zstd"
)

type compressWriter struct {
	writer io.Writer
	// data uncompressed
	data []byte
	// data position
	pos int
	// data compressed
	zdata []byte
	// compression method
	method CompressMethod

	zstd *zstd.Encoder
}

// NewCompressWriter wrap the io.Writer
func NewCompressWriter(w io.Writer, method byte) io.Writer {
	p := &compressWriter{
		writer: w,
		method: CompressMethod(method),
		data:   make([]byte, maxDataSize),
	}
	return p
}

func (cw *compressWriter) Write(buf []byte) (int, error) {
	var n int
	for len(buf) > 0 {
		// Accumulate the data to be compressed.
		m := copy(cw.data[cw.pos:], buf)
		cw.pos += m
		buf = buf[m:]
		if cw.pos == len(cw.data) {
			err := cw.Flush()
			if err != nil {
				return n, err
			}
		}
		n += m
	}

	return n, nil
}

// Reset makes the writer write to w, and drops what was not flushed.
func (cw *compressWriter) Reset(w io.Writer) {
	cw.writer, cw.pos = w, 0
}

// Compress buf into Data.
func (cw *compressWriter) Flush() error {
	if cw.pos == 0 {
		return nil
	}
	maxSize := lz4.CompressBound(len(cw.data[:cw.pos]))
	cw.zdata = append(cw.zdata[:0], make([]byte, maxSize+headerSize)...)
	_ = cw.zdata[:headerSize]
	cw.zdata[hMethod] = byte(cw.method)

	var n int
	//nolint:exhaustive
	switch cw.method {
	case CompressLZ4:
		n = lz4.CompressDefault(cw.zdata[headerSize:], cw.data[:cw.pos])
		if n == 0 {
			return fmt.Errorf("lz4 compress error: %d bytes do not fit", cw.pos)
		}
	case CompressZSTD:
		if cw.zstd == nil {
			zw, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedDefault),
				zstd.WithEncoderConcurrency(1),
				zstd.WithLowerEncoderMem(true),
			)
			if err != nil {
				return fmt.Errorf("zstd new error: %v", err)
			}
			cw.zstd = zw
		}
		cw.zdata = cw.zstd.EncodeAll(cw.data[:cw.pos], cw.zdata[:headerSize])
		n = len(cw.zdata) - headerSize
	case CompressChecksum:
		n = copy(cw.zdata[headerSize:], cw.data[:cw.pos])
	}

	cw.zdata = cw.zdata[:n+headerSize]

	binary.LittleEndian.PutUint32(cw.zdata[hRawSize:], uint32(n+compressHeaderSize))
	binary.LittleEndian.PutUint32(cw.zdata[hDataSize:], uint32(cw.pos))
	h := city.CH128(cw.zdata[hMethod:])
	binary.LittleEndian.PutUint64(cw.zdata[0:8], h.Low)
	binary.LittleEndian.PutUint64(cw.zdata[8:16], h.High)

	_, err := cw.writer.Write(cw.zdata)
	cw.pos = 0
	return err
}
