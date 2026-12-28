package chconn

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync/atomic"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
	"github.com/vahid-sohrabloo/chconn/v3/internal/httphook"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

var errAborted = errors.New("the insert was not finished")

// Insert inserts the columns as one block, and resets them when it succeeds. The query is
// as over TCP, such as INSERT INTO t (a, b) VALUES.
//
// The server is asked for the columns of the table first, so an insert is two requests.
func (c *httpClient) Insert(ctx context.Context, query string, columns ...column.ColumnCore) error {
	return c.InsertWithOption(ctx, query, nil, columns...)
}

// InsertWithOption is Insert with options.
func (c *httpClient) InsertWithOption(
	ctx context.Context, query string, options *QueryOptions, columns ...column.ColumnCore,
) error {
	stmt, err := c.InsertStreamWithOption(ctx, query, options)
	if err != nil {
		return err
	}
	defer stmt.Close()
	if err := stmt.Write(ctx, columns...); err != nil {
		return err
	}
	if err := stmt.Flush(ctx); err != nil {
		return err
	}
	for _, col := range columns {
		col.Reset()
	}
	return nil
}

// InsertStream starts an insert of many blocks. The blocks are sent as they are written,
// and the server can store some of them before the insert ends or fails.
func (c *httpClient) InsertStream(ctx context.Context, query string) (InsertStmt, error) {
	return c.InsertStreamWithOption(ctx, query, nil)
}

// InsertStreamWithOption is InsertStream with options. OnProgress is called once, at the end,
// when there were rows.
func (c *httpClient) InsertStreamWithOption(
	ctx context.Context, query string, options *QueryOptions,
) (InsertStmt, error) {
	if options == nil {
		options = &QueryOptions{}
	}
	ctx, cancel := context.WithCancel(ctx)
	if err := c.conn.acquire(cancel); err != nil {
		cancel()
		return nil, err
	}
	s, err := c.startInsert(ctx, query, options)
	if err != nil {
		cancel()
		c.conn.release(err)
		return nil, err
	}
	s.conn, s.cancel = c.conn, cancel
	return s, nil
}

func (c *httpClient) startInsert(ctx context.Context, query string, options *QueryOptions) (*httpInsertStmt, error) {
	insert, err := parseInsert(query)
	if err != nil {
		return nil, c.misuse("%w", err)
	}
	header, timezone, err := c.describe(ctx, insert, options)
	if err != nil {
		return nil, err
	}
	if len(header) == 0 {
		return nil, c.errorf("the table has no column that an insert can have")
	}
	// Data is read as that of a file, whatever client_protocol_version says.
	block := blockio.New(nil, &shared.ServerInfo{Timezone: timezone})
	block.ColumnsHeader = header
	block.NumColumns = uint64(len(header))
	return &httpInsertStmt{client: c, ctx: ctx, sql: insert.sql, options: *options, block: block}, nil
}

// limitsResult reports whether a setting limits the rows of a result. With 0 it lifts the limit of a profile.
func limitsResult(name, value string) bool {
	switch name {
	case "max_result_rows", "max_result_bytes", "limit", "offset":
		return value != "0"
	}
	return false
}

// describe returns the columns that the insert is for.
func (c *httpClient) describe(
	ctx context.Context, insert *insertQuery, options *QueryOptions,
) (header []column.ColumnHeader, timezone string, err error) {
	names, types, kinds := column.NewString(), column.NewString(), column.NewString()
	columns := []column.ColumnCore{names, types, kinds}
	for range 4 {
		columns = append(columns, column.NewString())
	}
	s := &httpSelectStmt{ctx: ctx, columns: columns}
	ctx, s.cancel = context.WithCancel(ctx)
	defer s.Close()
	// The limits of results are not for the columns of the table.
	unlimited := &httpClient{config: c.config, conn: c.conn}
	unlimited.closed.Store(c.closed.Load())
	unlimited.config.Settings = maps.Clone(c.config.Settings)
	maps.DeleteFunc(unlimited.config.Settings, limitsResult)
	settings := slices.DeleteFunc(slices.Clone(options.Settings), func(s Setting) bool { return limitsResult(s.Name, s.Value) })
	unlimited.startSelect(ctx, s, "DESCRIBE TABLE "+insert.table, &QueryOptions{
		Settings: append(settings,
			Setting{Name: "describe_compact_output", Value: "0"},
			Setting{Name: "print_pretty_type_names", Value: "0"},
			Setting{Name: "describe_include_subcolumns", Value: "0"}),
		Parameters: options.Parameters,
	}, false)
	byName := make(map[string]column.ColumnHeader)
	for s.Next() {
		for i := range s.RowsInBlock() {
			h := column.ColumnHeader{Name: []byte(names.Row(i)), ChType: []byte(types.Row(i))}
			byName[string(h.Name)] = h
			if kind := kinds.Row(i); insert.columns == nil && (kind == "" || kind == "DEFAULT") {
				header = append(header, h)
			}
		}
	}
	if s.err != nil {
		return nil, "", s.err
	}
	for _, name := range insert.columns {
		h, ok := byName[name]
		if !ok {
			return nil, "", &ColumnNotFoundError{Column: name}
		}
		header = append(header, h)
	}
	return header, s.server.Timezone, nil
}

// httpInsertStmt is an InsertStmt. Its request starts with the first block.
type httpInsertStmt struct {
	client  *httpClient
	conn    *httpConn // to give back at the end, or nil
	ctx     context.Context
	cancel  context.CancelFunc
	sql     string
	options QueryOptions
	block   *blockio.Block
	columns []column.ColumnCore // of Append

	body   *io.PipeWriter // nil before the first block
	out    bodyWriter
	writer *readerwriter.Writer
	done   chan struct{} // closed when there is a result
	result insertResult
	closed bool
}

// bodyWriter collects what is written to a body, and maybe compresses it.
type bodyWriter interface {
	io.Writer
	Flush() error
	Reset(w io.Writer)
}

// wholeReader knows whether r was read to its end.
type wholeReader struct {
	r     io.Reader
	ended atomic.Bool
}

func (w *wholeReader) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	if err == io.EOF {
		w.ended.Store(true)
	}
	return n, err
}

type insertResult struct {
	progress *Progress
	err      error
}

func (s *httpInsertStmt) begin() error {
	body, w := io.Pipe()
	data := &wholeReader{r: body}
	req, err := s.client.request(s.ctx, s.sql, data, &s.options)
	if err != nil {
		return err
	}
	s.body, s.writer, s.done = w, readerwriter.NewWriter(), make(chan struct{})
	if out, ok := s.client.writers.Get().(bodyWriter); ok {
		out.Reset(w)
		s.out = out
	} else if method := s.client.config.Compress; method != byte(CompressNone) {
		s.out = readerwriter.NewCompressWriter(w, method).(bodyWriter)
	} else {
		s.out = bufio.NewWriterSize(w, httphook.BufferSize)
	}
	// The transport waits for a read of the body, also when the request is canceled.
	context.AfterFunc(s.ctx, func() { body.CloseWithError(errAborted) })
	go func() {
		s.result = s.client.insert(s.ctx, s.cancel, req)
		if s.result.err == nil && !data.ended.Load() {
			s.result.err = s.client.errorf("the insert was answered before all of its data was read")
		}
		// Whatever is still written, the server doesn't read.
		body.CloseWithError(errors.Join(errAborted, s.result.err))
		close(s.done)
	}()
	return nil
}

// insert sends an insert and reads the answer of the server.
func (c *httpClient) insert(ctx context.Context, cancel context.CancelFunc, req *http.Request) (result insertResult) {
	resp, err := c.do(req)
	if err != nil {
		result.err = err
		return result
	}
	defer resp.Body.Close()
	body := c.newBodyReader(resp, cancel)
	result.progress = progress(resp)
	n, err := io.Copy(io.Discard, body)
	switch {
	case err != nil:
		result.err = body.explain(ctx, err)
	case n > 0 && body.status != 0: // the page of a proxy
		result.err = c.responseError(body.status, body.head)
	default:
		result.err = body.appended()
		if result.err == nil && n > 0 { // an insert has no result
			result.err = c.errorf("the insert was answered with %q", bytes.TrimSpace(body.tail))
		}
	}
	return result
}

func (s *httpInsertStmt) Write(ctx context.Context, columns ...column.ColumnCore) error {
	err := s.write(ctx, columns)
	if err != nil {
		s.end(err)
	}
	return err
}

func (s *httpInsertStmt) write(ctx context.Context, columns []column.ColumnCore) error {
	if s.closed {
		return s.client.errorf("%w", errAborted)
	}
	if len(columns) != len(s.block.ColumnsHeader) {
		return &ColumnNumberWriteError{WriteColumn: len(columns), NeedColumn: s.block.NumColumns}
	}
	if len(columns[0].Name()) != 0 {
		ordered, missing := s.block.Reorder(slices.Clone(columns))
		if ordered == nil {
			return &ColumnNotFoundError{Column: string(missing)}
		}
		columns = ordered
	}
	rows := columns[0].NumRow()
	for i, col := range columns {
		header := s.block.ColumnsHeader[i]
		if err := col.SetColumnHeader(header); err != nil {
			return fmt.Errorf("column %s (index %d): %w", string(header.Name), i, err)
		}
		if err := col.ValidateInsert(); err != nil {
			return fmt.Errorf("column %s (index %d): %w", string(header.Name), i, err)
		}
		if col.NumRow() != rows {
			return &NumberWriteError{
				FirstNumRow: rows, NumRow: col.NumRow(), Column: string(header.Name),
				FirstColumn: string(s.block.ColumnsHeader[0].Name),
			}
		}
	}
	if rows == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return s.client.errorf("%w", err)
	}
	if s.body == nil {
		if err := s.begin(); err != nil {
			return err
		}
	}
	defer context.AfterFunc(ctx, s.cancel)()
	s.writer.Uvarint(s.block.NumColumns)
	s.writer.Uvarint(uint64(rows))
	_, err := s.writer.WriteTo(s.out)
	if err == nil {
		err = s.block.WriteColumns(&readerwriter.RevisionWriter{Writer: s.out}, columns...)
	}
	if err != nil {
		return s.failed(ctx, err)
	}
	return nil
}

// failed returns why the body could not be written: mostly as the server has answered.
func (s *httpInsertStmt) failed(ctx context.Context, err error) error {
	ofColumn := !errors.Is(err, errAborted) && !errors.Is(err, io.ErrClosedPipe)
	s.body.CloseWithError(errAborted)
	if ofColumn {
		s.cancel() // there is no answer to wait for
	}
	<-s.done
	if ctx.Err() != nil {
		return s.client.errorf("%w", ctx.Err())
	}
	if ofColumn {
		return s.client.errorf("%w", err)
	}
	if s.result.err != nil {
		return s.result.err
	}
	return s.client.errorf("write the data: %w", err)
}

func (s *httpInsertStmt) Append(values ...any) error {
	if s.closed {
		return s.client.errorf("%w", errAborted)
	}
	if s.columns == nil {
		columns, err := s.block.NewColumns()
		if err != nil {
			return fmt.Errorf("could not get columns for insert statement: %w", err)
		}
		s.columns = columns
	}
	if len(values) != len(s.columns) {
		return &ColumnNumberWriteError{WriteColumn: len(values), NeedColumn: s.block.NumColumns}
	}
	if i, err := blockio.AppendRow(s.columns, values); err != nil {
		return fmt.Errorf("could not append value at index %d: %w", i, err)
	}
	return nil
}

func (s *httpInsertStmt) Flush(ctx context.Context) error {
	err := s.flush(ctx)
	s.end(err)
	return err
}

func (s *httpInsertStmt) flush(ctx context.Context) error {
	if s.columns != nil {
		if err := s.Write(ctx, s.columns...); err != nil {
			return err
		}
		s.columns = nil
	}
	if s.closed {
		return s.client.errorf("%w", errAborted)
	}
	for _, c := range []context.Context{ctx, s.ctx} {
		if err := c.Err(); err != nil {
			return s.client.errorf("%w", err)
		}
	}
	if s.body == nil { // no rows
		return nil
	}
	defer context.AfterFunc(ctx, s.cancel)()
	if err := s.out.Flush(); err != nil {
		return s.failed(ctx, err)
	}
	s.client.writers.Put(s.out)
	s.body.Close()
	<-s.done
	if s.result.err != nil {
		if ctx.Err() != nil {
			return s.client.errorf("%w", ctx.Err())
		}
		return s.result.err
	}
	if s.options.OnProgress != nil {
		s.options.OnProgress(s.result.progress)
	}
	return nil
}

// Close ends an insert that Flush did not: the server gets no end of the data, and refuses
// what it has not stored yet.
func (s *httpInsertStmt) Close() { s.end(nil) }

func (s *httpInsertStmt) end(err error) {
	if s.closed {
		return
	}
	s.closed = true
	if s.body != nil {
		s.body.CloseWithError(errAborted)
		s.cancel()
		<-s.done
	}
	s.cancel()
	s.conn.release(err)
}
