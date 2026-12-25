package chhttp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync/atomic"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

var errAborted = errors.New("chhttp: the insert was not finished")

// Insert inserts the columns as one block, and resets them when it succeeds. The query is
// as over TCP, such as INSERT INTO t (a, b) VALUES.
//
// The server is asked for the columns of the table first, so an insert is two requests.
func (c *Client) Insert(ctx context.Context, query string, columns ...column.ColumnCore) error {
	return c.InsertWithOption(ctx, query, nil, columns...)
}

// InsertWithOption is Insert with options.
func (c *Client) InsertWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore,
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
func (c *Client) InsertStream(ctx context.Context, query string) (chconn.InsertStmt, error) {
	return c.InsertStreamWithOption(ctx, query, nil)
}

// InsertStreamWithOption is InsertStream with options. OnProgress is called once, at the end,
// when there were rows.
func (c *Client) InsertStreamWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions,
) (chconn.InsertStmt, error) {
	if options == nil {
		options = &chconn.QueryOptions{}
	}
	insert, err := parseInsert(query)
	if err != nil {
		return nil, err
	}
	header, timezone, err := c.describe(ctx, insert, options)
	if err != nil {
		return nil, err
	}
	if len(header) == 0 {
		return nil, errors.New("chhttp: the table has no column that an insert can have")
	}
	// Data is read as that of a file, whatever client_protocol_version says.
	block := blockio.New(nil, &shared.ServerInfo{Timezone: timezone})
	block.ColumnsHeader = header
	block.NumColumns = uint64(len(header))
	s := &insertStmt{client: c, sql: insert.sql, options: *options, block: block}
	s.ctx, s.cancel = context.WithCancel(ctx)
	return s, nil
}

// describe returns the columns that the insert is for.
func (c *Client) describe(
	ctx context.Context, insert *insertQuery, options *chconn.QueryOptions,
) (header []column.ColumnHeader, timezone string, err error) {
	names, types, kinds := column.NewString(), column.NewString(), column.NewString()
	columns := []column.ColumnCore{names, types, kinds}
	for range 4 {
		columns = append(columns, column.NewString())
	}
	s := c.selectStmt(ctx, "DESCRIBE TABLE "+insert.table, &chconn.QueryOptions{
		Settings: append(slices.Clone(options.Settings),
			chconn.Setting{Name: "describe_compact_output", Value: "0"},
			chconn.Setting{Name: "print_pretty_type_names", Value: "0"},
			chconn.Setting{Name: "describe_include_subcolumns", Value: "0"}),
		Parameters: options.Parameters,
	}, columns, false)
	defer s.Close()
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
			return nil, "", &chconn.ColumnNotFoundError{Column: name}
		}
		header = append(header, h)
	}
	return header, s.server.Timezone, nil
}

// insertStmt is a chconn.InsertStmt. Its request starts with the first block.
type insertStmt struct {
	client  *Client
	ctx     context.Context
	cancel  context.CancelFunc
	sql     string
	options chconn.QueryOptions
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
	progress *chconn.Progress
	err      error
}

func (s *insertStmt) begin() error {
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
	} else if method := s.client.config.Compress; method != chconn.CompressNone {
		s.out = readerwriter.NewCompressWriter(w, byte(method)).(bodyWriter)
	} else {
		s.out = bufio.NewWriterSize(w, bufferSize)
	}
	go func() {
		s.result = s.client.insert(s.ctx, s.cancel, req)
		if s.result.err == nil && !data.ended.Load() {
			s.result.err = errors.New("chhttp: the insert was answered before all of its data was read")
		}
		// Whatever is still written, the server doesn't read.
		body.CloseWithError(errors.Join(errAborted, s.result.err))
		close(s.done)
	}()
	return nil
}

// insert sends an insert and reads the answer of the server.
func (c *Client) insert(ctx context.Context, cancel context.CancelFunc, req *http.Request) (result insertResult) {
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
		result.err = responseError(body.status, body.head)
	default:
		result.err = body.appended()
	}
	return result
}

func (s *insertStmt) Write(ctx context.Context, columns ...column.ColumnCore) error {
	err := s.write(ctx, columns)
	if err != nil {
		s.Close()
	}
	return err
}

func (s *insertStmt) write(ctx context.Context, columns []column.ColumnCore) error {
	if s.closed {
		return errAborted
	}
	if len(columns) != len(s.block.ColumnsHeader) {
		return &chconn.ColumnNumberWriteError{WriteColumn: len(columns), NeedColumn: s.block.NumColumns}
	}
	if len(columns[0].Name()) != 0 {
		ordered, missing := s.block.Reorder(slices.Clone(columns))
		if ordered == nil {
			return &chconn.ColumnNotFoundError{Column: string(missing)}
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
			return &chconn.NumberWriteError{
				FirstNumRow: rows, NumRow: col.NumRow(), Column: string(header.Name),
				FirstColumn: string(s.block.ColumnsHeader[0].Name),
			}
		}
	}
	if rows == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("chhttp: %w", err)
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
func (s *insertStmt) failed(ctx context.Context, err error) error {
	ofColumn := !errors.Is(err, errAborted) && !errors.Is(err, io.ErrClosedPipe)
	s.body.CloseWithError(errAborted)
	if ofColumn {
		s.cancel() // there is no answer to wait for
	}
	<-s.done
	if ctx.Err() != nil {
		return fmt.Errorf("chhttp: %w", ctx.Err())
	}
	if ofColumn {
		return fmt.Errorf("chhttp: %w", err)
	}
	if s.result.err != nil {
		return s.result.err
	}
	return fmt.Errorf("chhttp: write the data: %w", err)
}

func (s *insertStmt) Append(values ...any) error {
	if s.closed {
		return errAborted
	}
	if s.columns == nil {
		columns, err := s.block.NewColumns()
		if err != nil {
			return fmt.Errorf("could not get columns for insert statement: %w", err)
		}
		s.columns = columns
	}
	if len(values) != len(s.columns) {
		return &chconn.ColumnNumberWriteError{WriteColumn: len(values), NeedColumn: s.block.NumColumns}
	}
	if i, err := blockio.AppendRow(s.columns, values); err != nil {
		return fmt.Errorf("could not append value at index %d: %w", i, err)
	}
	return nil
}

func (s *insertStmt) Flush(ctx context.Context) error {
	defer s.Close()
	if s.columns != nil {
		if err := s.Write(ctx, s.columns...); err != nil {
			return err
		}
		s.columns = nil
	}
	if s.closed {
		return errAborted
	}
	for _, c := range []context.Context{ctx, s.ctx} {
		if err := c.Err(); err != nil {
			return fmt.Errorf("chhttp: %w", err)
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
			return fmt.Errorf("chhttp: %w", ctx.Err())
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
func (s *insertStmt) Close() {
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
}
