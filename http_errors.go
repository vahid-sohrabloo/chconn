package chconn

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/chconn-drivers/chconn/v4/internal/readerwriter"
)

const (
	// maxErrorText is the most that is read of the text of an error.
	maxErrorText = 1 << 20
	// tailSize is how much is kept of a response from a server that doesn't mark its errors.
	tailSize = 32 << 10
	// maxForeignText is how much is kept of an answer that is not from ClickHouse.
	maxForeignText = 1024
	// explainTime is how long the end of a result that can't be read is waited for.
	explainTime = time.Second
)

// HTTPStatusError is an answer that is not from ClickHouse, such as the page of a proxy.
type HTTPStatusError struct {
	StatusCode int
	// Body is the start of the answer.
	Body string
}

func (e *HTTPStatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("http: the answer is not from ClickHouse: HTTP status %d", e.StatusCode)
	}
	return fmt.Sprintf("http: the answer is not from ClickHouse: HTTP status %d: %s", e.StatusCode, e.Body)
}

var (
	// Code: 60. DB::Exception:
	errorStart = regexp.MustCompile(`Code: (\d+)\. (DB::[\w:]+): `)
	// . (UNKNOWN_TABLE) (version 26.8.47.5 (official build))
	errorEnd = regexp.MustCompile(`\.? \([A-Z0-9_]+\)( \(version [^\n]*\))?\s*$`)
)

// serverError returns the error that text starts with, as it is over TCP, or nil.
func serverError(text []byte) error {
	m := errorStart.FindSubmatchIndex(text)
	if len(m) == 0 || m[0] != 0 {
		return nil
	}
	code, err := strconv.ParseInt(string(text[m[2]:m[3]]), 10, 32)
	if err != nil {
		return nil
	}
	message := text[m[1]:]
	if end := errorEnd.FindIndex(message); end != nil {
		message = message[:end[0]]
	}
	return &ChError{
		Code:    ChErrorType(code),
		Name:    string(text[m[4]:m[5]]),
		Message: strings.TrimSpace(string(message)),
	}
}

// responseError returns the error of a response that is not a result.
func (c *httpClient) responseError(status int, body []byte) error {
	if err := serverError(body); err != nil {
		return err
	}
	text := bytes.TrimSpace(body)
	if len(text) >= maxForeignText {
		text = append(text[:maxForeignText:maxForeignText], "..."...)
	}
	return &HTTPStatusError{StatusCode: status, Body: strings.ToValidUTF8(string(text), "?")}
}

// requestError leaves the address out of err, as it has the parameters of the query.
func (c *httpClient) requestError(err error) error {
	if e, ok := errors.AsType[*url.Error](err); ok {
		err = e.Err
	}
	return c.errorf("%w", err)
}

// bodyReader reads the body of a response up to an error of the server in it. An error
// that comes after the start of the result is at its end:
//
//	\r\n__exception__\r\n<tag>\r\n<message><length of the message> <tag>\r\n__exception__\r\n
//
// where a header has the tag. Servers before 25.11 only add the message, so for them the
// end of the body is kept, to find it there when the data can't be read.
type bodyReader struct {
	client *httpClient
	r      io.Reader
	cancel context.CancelFunc // of the request
	tag    string
	marker []byte
	held   []byte // read, and maybe the start of the marker
	tail   []byte
	err    error  // of the server
	status int    // of an answer that can be from a proxy
	head   []byte // the start of such an answer
	silent bool   // it has no header of ClickHouse, so it is not an empty result either
}

func (c *httpClient) newBodyReader(resp *http.Response, cancel context.CancelFunc) *bodyReader {
	b := &bodyReader{client: c, r: resp.Body, cancel: cancel, tag: resp.Header.Get("X-ClickHouse-Exception-Tag")}
	if b.tag != "" {
		b.marker = []byte("\r\n__exception__\r\n" + b.tag + "\r\n")
	} else if resp.Header.Get("X-ClickHouse-Query-Id") == "" {
		b.status, b.silent = resp.StatusCode, true
		for name := range resp.Header {
			b.silent = b.silent && !strings.HasPrefix(name, "X-Clickhouse-")
		}
		b.r = io.TeeReader(b.r, (*headWriter)(b))
	}
	if c.config.compress != CompressNone {
		b.r = uncompressed{readerwriter.NewCompressReader(bufio.NewReader(b.r))}
	}
	return b
}

// headWriter keeps the start of an answer as it came.
type headWriter bodyReader

func (h *headWriter) Write(p []byte) (int, error) {
	if len(h.head) < maxForeignText {
		h.head = append(h.head, p[:min(len(p), maxForeignText-len(h.head))]...)
	}
	return len(p), nil
}

// uncompressed gives the plain io.EOF of a reader.
type uncompressed struct{ io.Reader }

func (r uncompressed) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		err = io.EOF
	}
	return n, err
}

// Read needs a p that is longer than the marker.
func (b *bodyReader) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if b.marker == nil {
		n, err := b.r.Read(p)
		b.keep(p[:n])
		if err == io.EOF && b.silent && len(b.head) == 0 {
			b.err = b.client.responseError(b.status, nil)
			err = b.err
		}
		return n, err
	}
	if len(p) <= len(b.marker) {
		return 0, io.ErrShortBuffer
	}
	for {
		n := copy(p, b.held)
		m, err := b.r.Read(p[n:])
		n += m
		if i := bytes.Index(p[:n], b.marker); i >= 0 {
			b.err = b.readError(p[i+len(b.marker) : n])
			return i, b.err
		}
		if err != nil {
			b.held = nil
			return n, err
		}
		held := startOfMarker(p[:n], b.marker)
		b.held = append(b.held[:0], p[n-held:n]...)
		if n > held {
			return n - held, nil
		}
	}
}

// startOfMarker returns how many bytes at the end of p can be the start of marker.
func startOfMarker(p, marker []byte) int {
	end := p[max(0, len(p)-len(marker)+1):]
	for {
		i := bytes.IndexByte(end, marker[0])
		if i < 0 {
			return 0
		}
		end = end[i:]
		if bytes.HasPrefix(marker, end) {
			return len(end)
		}
		end = end[1:]
	}
}

// readError reads the rest of an error, whose first bytes are start.
func (b *bodyReader) readError(start []byte) error {
	text := bytes.Clone(start)
	// The server drops the connection after it, so the error says nothing.
	rest, _ := io.ReadAll(io.LimitReader(b.r, maxErrorText))
	text = append(text, rest...)
	if message, ok := bytes.CutSuffix(text, []byte(" "+b.tag+"\r\n__exception__\r\n")); ok {
		text = message
		for digits := 1; digits <= 10 && digits < len(message); digits++ {
			if n := len(message) - digits; string(message[n:]) == strconv.Itoa(n) {
				text = message[:n]
				break
			}
		}
	}
	if err := serverError(text); err != nil {
		return err
	}
	return b.client.errorf("the result ends with an error: %s", bytes.TrimSpace(text))
}

func (b *bodyReader) keep(p []byte) {
	if len(p) >= tailSize {
		b.tail = append(b.tail[:0], p[len(p)-tailSize:]...)
		return
	}
	if len(b.tail)+len(p) > 2*tailSize {
		b.tail = append(b.tail[:0], b.tail[len(b.tail)-tailSize:]...)
	}
	b.tail = append(b.tail, p...)
}

// appended returns the error at the end of a body that has no marker, once it was read.
func (b *bodyReader) appended() error {
	end := errorEnd.FindSubmatchIndex(b.tail)
	if end == nil {
		return nil
	}
	starts := errorStart.FindAllIndex(b.tail, -1)
	if starts == nil {
		if end[2] < 0 { // without the version, the text can be data
			return nil
		}
		return b.client.errorf("the result ends with an error: ...%s", bytes.TrimSpace(b.tail[max(0, end[0]-1024):]))
	}
	return serverError(b.tail[starts[len(starts)-1][0]:])
}

// explain returns why the result could not be read: the error of the server if there is
// one, then that of ctx, then err.
func (b *bodyReader) explain(ctx context.Context, err error) error {
	if b.err != nil {
		return b.err
	}
	if ctx.Err() != nil {
		return b.client.errorf("%w (%w)", ctx.Err(), err)
	}
	if b.marker == nil {
		timer := time.AfterFunc(explainTime, b.cancel)                                       // the query can still run
		io.CopyBuffer(struct{ io.Writer }{io.Discard}, io.LimitReader(b, maxErrorText), nil) //nolint:errcheck // err says more
		timer.Stop()
		if appended := b.appended(); appended != nil {
			return appended
		}
	}
	if _, ok := errors.AsType[*ColumnNumberReadError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*ColumnNotFoundError](err); ok {
		return err
	}
	if b.status != 0 {
		return b.client.responseError(b.status, b.head)
	}
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return b.client.errorf("read the result: %w", err)
}
