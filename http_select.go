package chconn

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// The most that Close reads of a result that is not wanted, to keep the connection.
const (
	drainTime = 20 * time.Millisecond
	drainSize = 64 << 10
)

// httpSelectStmt reads the result of a query. It is a SelectStmt.
type httpSelectStmt struct {
	conn    *httpConn // to give back at the end, or nil
	ctx     context.Context
	cancel  context.CancelFunc
	raw     io.ReadCloser
	body    *bodyReader
	buffer  *bufio.Reader
	server  *shared.ServerInfo
	block   *blockio.Block
	columns []column.ColumnCore
	byName  bool // the columns have names to find them by
	started bool // the columns are those of the result
	ahead   bool // a block was read that Next did not return
	ended   bool // all of the result was read
	closed  bool
	foreign bool // there was a result that is not Native
	err     error
}

func (c *httpClient) selectStmt(
	ctx context.Context, query string, options *QueryOptions, columns []column.ColumnCore, anyFormat bool,
) *httpSelectStmt {
	s := &httpSelectStmt{ctx: ctx, columns: slices.Clone(columns)}
	ctx, s.cancel = context.WithCancel(ctx)
	if err := c.conn.acquire(s.cancel); err != nil {
		s.err = err
		s.Close()
		return s
	}
	s.conn = c.conn
	c.startSelect(ctx, s, query, options, anyFormat)
	return s
}

// startSelect sends the query of s, and reads the first block of its result.
func (c *httpClient) startSelect(ctx context.Context, s *httpSelectStmt, query string, options *QueryOptions, anyFormat bool) {
	resp, err := c.send(ctx, query, options)
	if err != nil {
		s.err = err
		s.Close()
		return
	}
	s.raw = resp.Body
	s.body = c.newBodyReader(resp, s.cancel)
	s.buffer = bufio.NewReader(s.body) // the data of a column passes it by
	// The server gives what it returns nothing for, such as a CREATE, no format or its own.
	if format := resp.Header.Get("X-ClickHouse-Format"); format != "" && !strings.EqualFold(format, "Native") {
		if anyFormat {
			s.discard()
			return
		}
		if _, err := s.buffer.Peek(1); err != io.EOF {
			s.err = c.errorf("the result is %s, not Native: the query can't have a FORMAT", format)
			s.Close()
			return
		}
	}
	reader := readerwriter.NewReader(s.buffer)
	reader.SetRevision(httpRevision)
	s.server = &shared.ServerInfo{Revision: httpRevision, Timezone: resp.Header.Get("X-ClickHouse-Timezone")}
	s.block = blockio.New(reader, s.server)
	s.ahead = s.read()
}

// discard reads a result that is not Native to its end.
func (s *httpSelectStmt) discard() {
	n, err := io.Copy(io.Discard, s.buffer)
	if err != nil {
		s.err = s.body.explain(s.ctx, err)
	} else {
		s.ended = true
		s.err = s.body.appended()
	}
	s.foreign = n > 0
	s.Close()
}

func (s *httpSelectStmt) Next() bool {
	if s.closed {
		return false
	}
	if s.ahead {
		s.ahead = false
		return true
	}
	return !s.closed && s.read()
}

// read reads the next block that has rows.
func (s *httpSelectStmt) read() bool {
	for {
		s.block.Reset()
		_, err := s.buffer.Peek(1)
		if err == io.EOF {
			s.ended = true
			s.Close()
			return false
		}
		if err == nil {
			err = s.readBlock()
		}
		if err != nil {
			s.err = s.body.explain(s.ctx, err)
			s.Close()
			return false
		}
		if s.block.NumRows > 0 {
			return true
		}
	}
}

func (s *httpSelectStmt) readBlock() error {
	if err := s.block.ReadInfo(); err != nil {
		return err
	}
	if n := len(s.columns); n != 0 && uint64(n) != s.block.NumColumns {
		return &ColumnNumberReadError{Read: n, Available: s.block.NumColumns}
	}
	if s.block.NumRows == 0 {
		return s.block.ReadColumnsHeader()
	}
	if s.started {
		return s.block.ReadColumns(s.columns...)
	}
	columns, err := s.block.ReadColumnsFunc(s.pick)
	if err != nil {
		return err
	}
	s.columns, s.started = columns, true
	return nil
}

// pick returns the column for the header at i of the first block. Columns that have names
// are found by them, as over TCP.
func (s *httpSelectStmt) pick(i int, header *column.ColumnHeader) (column.ColumnCore, error) {
	if len(s.columns) == 0 {
		return column.ColumnByType(header.ChType, 0, false, false, s.server.Timezone)
	}
	if i == 0 {
		s.byName = len(s.columns[0].Name()) != 0
	}
	if s.byName {
		at := slices.IndexFunc(s.columns[i:], func(c column.ColumnCore) bool { return bytes.Equal(c.Name(), header.Name) })
		if at < 0 {
			return nil, &ColumnNotFoundError{Column: string(header.Name)}
		}
		s.columns[i], s.columns[i+at] = s.columns[i+at], s.columns[i]
	}
	return s.columns[i], nil
}

func (s *httpSelectStmt) Err() error { return s.err }

// Fail ends the statement with an error, for its Rows.
func (s *httpSelectStmt) Fail(err error) { s.err = err }

func (s *httpSelectStmt) RowsInBlock() int {
	if s.block == nil {
		return 0
	}
	return int(s.block.NumRows)
}

func (s *httpSelectStmt) Columns() []column.ColumnCore { return s.columns }

// Close ends the request, and with that the query if the server has the setting
// cancel_http_readonly_queries_on_client_close. The connection is kept when little is left
// of the result.
func (s *httpSelectStmt) Close() {
	if s.closed {
		return
	}
	s.closed = true
	defer func() { s.conn.release(s.err) }()
	if s.raw == nil {
		s.cancel()
		return
	}
	if s.err == nil && !s.ended {
		// The result is not wanted, but the error of the server is, when it has come already.
		timer := time.AfterFunc(drainTime, s.cancel)
		if s.body.marker == nil {
			rest, _ := io.ReadAll(io.LimitReader(s.buffer, drainSize))
			if start := errorStart.FindIndex(rest); len(start) != 0 && start[0] == 0 { // and not in the data
				s.err = serverError(rest)
			}
		} else {
			io.CopyN(io.Discard, s.body, drainSize) //nolint:errcheck // the body has the error of the server
		}
		timer.Stop()
		if s.body.err != nil {
			s.err = s.body.err
		}
	}
	s.cancel()
	s.raw.Close()
}

func (s *httpSelectStmt) Rows() Rows { return s.rows() }

func (s *httpSelectStmt) rows() *baseRows {
	if s.conn == nil {
		return newRows(s, nil)
	}
	return newRows(s, s.conn)
}

func (s *httpSelectStmt) Iter() iter.Seq2[int, error] { return blockio.Iter(s) }

func (s *httpSelectStmt) RowIter() iter.Seq2[int, error] { return blockio.RowIter(s) }
