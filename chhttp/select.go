package chhttp

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/internal/rowshook"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// The most that Close reads of a result that is not wanted, to keep the connection.
const (
	drainTime = 20 * time.Millisecond
	drainSize = 64 << 10
)

// selectStmt reads the result of a query. It is a chconn.SelectStmt.
type selectStmt struct {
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
	err     error
}

func (c *Client) selectStmt(
	ctx context.Context, query string, options *chconn.QueryOptions, columns []column.ColumnCore, anyFormat bool,
) *selectStmt {
	s := &selectStmt{ctx: ctx, columns: slices.Clone(columns)}
	ctx, s.cancel = context.WithCancel(ctx)
	resp, err := c.send(ctx, query, options)
	if err != nil {
		s.err = err
		s.Close()
		return s
	}
	s.raw = resp.Body
	s.body = c.newBodyReader(resp, s.cancel)
	s.buffer = bufio.NewReader(s.body) // the data of a column passes it by
	// The server gives what it returns nothing for, such as a CREATE, no format or its own.
	if format := resp.Header.Get("X-ClickHouse-Format"); format != "" && !strings.EqualFold(format, "Native") {
		if anyFormat {
			s.discard()
			return s
		}
		if _, err := s.buffer.Peek(1); err != io.EOF {
			s.err = fmt.Errorf("chhttp: the result is %s, not Native: the query can't have a FORMAT", format)
			s.Close()
			return s
		}
	}
	reader := readerwriter.NewReader(s.buffer)
	reader.SetRevision(revision)
	s.server = &shared.ServerInfo{Revision: revision, Timezone: resp.Header.Get("X-ClickHouse-Timezone")}
	s.block = blockio.New(reader, s.server)
	s.ahead = s.read()
	return s
}

// discard reads a result that is not Native to its end.
func (s *selectStmt) discard() {
	if _, err := io.Copy(io.Discard, s.buffer); err != nil {
		s.err = s.body.explain(s.ctx, err)
	} else {
		s.ended = true
		s.err = s.body.appended()
	}
	s.Close()
}

func (s *selectStmt) Next() bool {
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
func (s *selectStmt) read() bool {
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

func (s *selectStmt) readBlock() error {
	if err := s.block.ReadInfo(); err != nil {
		return err
	}
	if n := len(s.columns); n != 0 && uint64(n) != s.block.NumColumns {
		return &chconn.ColumnNumberReadError{Read: n, Available: s.block.NumColumns}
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
func (s *selectStmt) pick(i int, header *column.ColumnHeader) (column.ColumnCore, error) {
	if len(s.columns) == 0 {
		return column.ColumnByType(header.ChType, 0, false, false, s.server.Timezone)
	}
	if i == 0 {
		s.byName = len(s.columns[0].Name()) != 0
	}
	if s.byName {
		at := slices.IndexFunc(s.columns[i:], func(c column.ColumnCore) bool { return bytes.Equal(c.Name(), header.Name) })
		if at < 0 {
			return nil, &chconn.ColumnNotFoundError{Column: string(header.Name)}
		}
		s.columns[i], s.columns[i+at] = s.columns[i+at], s.columns[i]
	}
	return s.columns[i], nil
}

func (s *selectStmt) Err() error { return s.err }

// Fail ends the statement with an error, for its Rows.
func (s *selectStmt) Fail(err error) { s.err = err }

func (s *selectStmt) RowsInBlock() int {
	if s.block == nil {
		return 0
	}
	return int(s.block.NumRows)
}

func (s *selectStmt) Columns() []column.ColumnCore { return s.columns }

// Close ends the request, and with that the query if the server has the setting
// cancel_http_readonly_queries_on_client_close. The connection is kept when little is left
// of the result.
func (s *selectStmt) Close() {
	if s.closed {
		return
	}
	s.closed = true
	if s.raw == nil {
		s.cancel()
		return
	}
	if s.err == nil && !s.ended {
		timer := time.AfterFunc(drainTime, s.cancel)
		io.CopyN(io.Discard, s.body, drainSize) //nolint:errcheck // the result is not wanted
		timer.Stop()
		s.err = s.body.err // of the server, when it has come already
	}
	s.cancel()
	s.raw.Close()
}

func (s *selectStmt) Rows() chconn.Rows { return rowshook.New(s).(chconn.Rows) }

func (s *selectStmt) Iter() iter.Seq2[int, error] { return blockio.Iter(s) }

func (s *selectStmt) RowIter() iter.Seq2[int, error] { return blockio.RowIter(s) }
