package readerwriter

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"
)

// columnData returns n bytes shaped like one kind of column data.
func columnData(kind string, n int) []byte {
	rng := rand.New(rand.NewPCG(1, 2))
	b := make([]byte, 0, n+64)
	switch kind {
	case "uint64": // increasing ids
		for i := uint64(1 << 40); len(b) < n; i += uint64(rng.IntN(16)) {
			b = binary.LittleEndian.AppendUint64(b, i)
		}
	case "string": // length-prefixed URLs
		hosts := []string{"example.com", "shop.example.org", "news.example.net", "cdn.example.io"}
		for len(b) < n {
			s := fmt.Sprintf("https://%s/path/%d/item?id=%d&ref=%x", hosts[rng.IntN(len(hosts))], rng.IntN(500), rng.IntN(1e6), rng.Uint32())
			b = binary.AppendUvarint(b, uint64(len(s)))
			b = append(b, s...)
		}
	case "float64": // noisy measurements
		for len(b) < n {
			b = binary.LittleEndian.AppendUint64(b, uint64(1000+rng.NormFloat64()*50)<<32|uint64(rng.Uint32()>>20))
		}
	case "random":
		for len(b) < n {
			b = binary.LittleEndian.AppendUint64(b, rng.Uint64())
		}
	}
	return b[:n]
}

var columnKinds = []string{"uint64", "string", "float64", "random"}

var compressMethods = []struct {
	name   string
	method CompressMethod
}{
	{"lz4", CompressLZ4},
	{"zstd", CompressZSTD},
	{"checksum", CompressChecksum},
}

// flushEvery is the block size the tests write: ClickHouse's default
// max_compress_block_size.
const flushEvery = 1 << 20

func compressAll(tb testing.TB, method CompressMethod, data []byte) []byte {
	var buf bytes.Buffer
	w := NewCompressWriter(&buf, byte(method)).(*compressWriter)
	for len(data) > 0 {
		n := min(len(data), flushEvery)
		if _, err := w.Write(data[:n]); err != nil {
			tb.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			tb.Fatal(err)
		}
		data = data[n:]
	}
	return buf.Bytes()
}

func TestCompressRoundTrip(t *testing.T) {
	for _, m := range compressMethods {
		for _, kind := range columnKinds {
			// Empty, one byte, a partial block, exactly one block, and
			// several blocks.
			for _, n := range []int{0, 1, 1000, flushEvery, 2*flushEvery + 12345} {
				data := columnData(kind, n)
				// The reader has no clean end of stream; read what was written.
				got := make([]byte, n)
				if _, err := io.ReadFull(NewCompressReader(bytes.NewReader(compressAll(t, m.method, data))), got); err != nil {
					t.Fatalf("%s/%s/%d: %v", m.name, kind, n, err)
				}
				if !bytes.Equal(got, data) {
					t.Fatalf("%s/%s/%d: round trip differs", m.name, kind, n)
				}
			}
		}
	}
}

// The writer flushes by itself when its buffer is full. A full block of
// data that does not compress grows, and the reader must still take it.
func TestCompressRoundTripFullBlocks(t *testing.T) {
	for _, m := range compressMethods {
		for _, kind := range columnKinds {
			data := columnData(kind, 2*maxDataSize+12345)
			var buf bytes.Buffer
			w := NewCompressWriter(&buf, byte(m.method)).(*compressWriter)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(data))
			if _, err := io.ReadFull(NewCompressReader(&buf), got); err != nil {
				t.Fatalf("%s/%s: %v", m.name, kind, err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("%s/%s: round trip differs", m.name, kind)
			}
		}
	}
}

func BenchmarkCompressWriter(b *testing.B) {
	for _, m := range compressMethods[:2] {
		for _, kind := range columnKinds {
			data := columnData(kind, 8*maxDataSize)
			b.Run(m.name+"/"+kind, func(b *testing.B) {
				w := NewCompressWriter(io.Discard, byte(m.method)).(*compressWriter)
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				for b.Loop() {
					for d := data; len(d) > 0; d = d[flushEvery:] {
						if _, err := w.Write(d[:flushEvery]); err != nil {
							b.Fatal(err)
						}
						if err := w.Flush(); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.ReportMetric(float64(len(compressAll(b, m.method, data)))/float64(len(data))*100, "%size")
			})
		}
	}
}

func BenchmarkCompressReader(b *testing.B) {
	for _, m := range compressMethods[:2] {
		for _, kind := range columnKinds {
			data := columnData(kind, 8*maxDataSize)
			comp := compressAll(b, m.method, data)
			b.Run(m.name+"/"+kind, func(b *testing.B) {
				src := bytes.NewReader(comp)
				r := NewCompressReader(src)
				buf := make([]byte, 64<<10)
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				for b.Loop() {
					src.Reset(comp)
					for n := 0; n < len(data); {
						k, err := r.Read(buf)
						if err != nil {
							b.Fatal(err)
						}
						n += k
					}
				}
			})
		}
	}
}

// A frame that is cut is not the end of the data, which is only between two frames.
func TestCompressCut(t *testing.T) {
	for _, m := range compressMethods {
		var b bytes.Buffer
		w := NewCompressWriter(&b, byte(m.method))
		if _, err := w.Write([]byte("some data")); err != nil {
			t.Fatal(err)
		}
		if err := w.(interface{ Flush() error }).Flush(); err != nil {
			t.Fatal(err)
		}
		for size := range b.Len() + 1 {
			_, err := io.ReadAll(NewCompressReader(bytes.NewReader(b.Bytes()[:size])))
			if whole := size == 0 || size == b.Len(); whole && err != nil && !errors.Is(err, io.EOF) ||
				!whole && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("%s: %d of %d bytes: %v", m.name, size, b.Len(), err)
			}
		}
	}
}
