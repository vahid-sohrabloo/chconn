package chconn

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
)

// InsertStmt is a interface for insert stream statement
type InsertStmt interface {
	// Write writes a columns (a block of data) to the clickhouse server
	// after each write you need to reset the columns. it will not reset automatically
	Write(ctx context.Context, columns ...column.ColumnCore) error
	// Append values of a row to the insert statement.
	Append(values ...any) error
	// Flush flushes the data to the clickhouse server and close the statement
	Flush(ctx context.Context) error
	// Close close the statement and release the connection
	// close will be called automatically after Flush
	Close()
}

type insertStmt struct {
	block        *block
	conn         *conn
	columns      []column.ColumnCore
	query        string
	queryOptions *QueryOptions
	clientInfo   *ClientInfo
	hasError     bool
	closed       bool
	finishInsert bool
}

func (s *insertStmt) Flush(ctx context.Context) error {
	defer s.Close()
	if s.columns != nil {
		err := s.Write(ctx, s.columns...)
		if err != nil {
			s.hasError = true
			return err
		}

		for _, col := range s.columns {
			col.Reset()
		}

		s.columns = nil
	}

	s.finishInsert = true

	if ctx != context.Background() {
		select {
		case <-ctx.Done():
			// The server still waits for the end of the insert.
			s.hasError = true
			return newContextAlreadyDoneError(ctx)
		default:
		}
		s.conn.contextWatcher.Watch(ctx)
		defer s.conn.contextWatcher.Unwatch()
	}

	err := s.conn.sendEmptyBlock()

	if err != nil {
		s.hasError = true
		return s.writeError(ctx, err)
	}

	var res any
	res, err = s.conn.receiveAndProcessData(s.queryOptions)

	if err != nil {
		s.hasError = true
		return err
	}

	if res == nil {
		return nil
	}

	s.hasError = true
	return &unexpectedPacket{expected: "serverData", actual: res}
}

// Close close the statement and release the connection
// If Next is called and returns false and there are no further blocks,
// the Rows are closed automatically and it will suffice to check the result of Err.
// Close is idempotent and does not affect the result of Err.
func (s *insertStmt) Close() {
	if !s.closed {
		s.closed = true
		s.conn.reader.SetCompress(false)
		s.conn.contextWatcher.Unwatch()
		s.conn.unlock()
		if s.hasError || !s.finishInsert {
			s.conn.Close()
		}
	}
}

// reasonTimeout is how long a write that failed waits for what the server has sent.
const reasonTimeout = time.Second

// writeError returns the error of a write that failed. A server that refuses a block sends its
// exception and closes the connection, and a failed write can be the first sign of it.
func (s *insertStmt) writeError(ctx context.Context, err error) error {
	var netErr net.Error
	// The context is checked after the deadline is set, as its end sets one that has passed.
	if errors.As(err, &netErr) && !netErr.Timeout() &&
		s.conn.conn.SetReadDeadline(time.Now().Add(reasonTimeout)) == nil && ctx.Err() == nil {
		var chErr *ChError
		if _, errRead := s.conn.receiveAndProcessData(emptyQueryOptions); errors.As(errRead, &chErr) {
			return chErr
		}
	}
	return &InsertError{
		err:        err,
		remoteAddr: s.conn.RawConn().RemoteAddr(),
	}
}

func (s *insertStmt) Write(ctx context.Context, columns ...column.ColumnCore) error {
	if int(s.block.NumColumns) != len(columns) {
		return &InsertError{
			err: &ColumnNumberWriteError{
				WriteColumn: len(columns),
				NeedColumn:  s.block.NumColumns,
			},
			remoteAddr: s.conn.RawConn().RemoteAddr(),
		}
	}

	var err error
	if len(columns[0].Name()) != 0 {
		columns, err = s.block.reorderColumns(columns)
		if err != nil {
			s.hasError = true
			return &InsertError{
				err:        err,
				remoteAddr: s.conn.RawConn().RemoteAddr(),
			}
		}
	}
	for i, col := range columns {
		if err := col.SetColumnHeader(s.block.ColumnsHeader[i]); err != nil {
			s.hasError = true
			return fmt.Errorf("column %s (index %d): %w", string(col.Name()), i, err)
		}
		if errValidate := col.ValidateInsert(); errValidate != nil {
			s.hasError = true
			return fmt.Errorf("column %s (index %d): %w", string(col.Name()), i, errValidate)
		}
	}

	if columns[0].NumRow() == 0 {
		for _, col := range columns[1:] {
			if col.NumRow() != 0 {
				s.hasError = true
				return &InsertError{
					err: &NumberWriteError{
						FirstNumRow: 0, NumRow: col.NumRow(), Column: string(col.Name()), FirstColumn: string(columns[0].Name()),
					},
					remoteAddr: s.conn.RawConn().RemoteAddr(),
				}
			}
		}
		// Nothing to send: to the server a block of no rows ends the insert.
		return nil
	}

	if ctx != context.Background() {
		select {
		case <-ctx.Done():
			return newContextAlreadyDoneError(ctx)
		default:
		}
		s.conn.contextWatcher.Watch(ctx)
		defer s.conn.contextWatcher.Unwatch()
	}

	err = s.conn.sendData(s.block, columns[0].NumRow())
	if err != nil {
		s.hasError = true
		return s.writeError(ctx, err)
	}

	err = s.block.writeColumnsBuffer(columns...)
	if err != nil {
		s.hasError = true
		return s.writeError(ctx, err)
	}
	return nil
}

func (s *insertStmt) Append(values ...any) error {
	if s.columns == nil {
		columns, err := s.block.NewColumns()
		if err != nil {
			return fmt.Errorf("could not get columns for insert statement: %w", err)
		}
		s.columns = columns
	}

	if len(values) != len(s.columns) {
		return &InsertError{
			err: &ColumnNumberWriteError{
				WriteColumn: len(values),
				NeedColumn:  s.block.NumColumns,
			},
			remoteAddr: s.conn.RawConn().RemoteAddr(),
		}
	}

	if i, err := blockio.AppendRow(s.columns, values); err != nil {
		return fmt.Errorf("could not append value at index %d: %w", i, err)
	}
	return nil
}

// Insert send query for insert and commit columns
func (ch *conn) Insert(ctx context.Context, query string, columns ...column.ColumnCore) error {
	return ch.InsertWithOption(ctx, query, nil, columns...)
}

// Insert send query for insert and prepare insert stmt with setting option
func (ch *conn) InsertWithOption(
	ctx context.Context,
	query string,
	queryOptions *QueryOptions,
	columns ...column.ColumnCore,
) error {
	stmt, err := ch.InsertStreamWithOption(ctx, query, queryOptions)
	if err != nil {
		return err
	}

	if stmt == nil {
		ch.reader.SetCompress(false)
		ch.contextWatcher.Unwatch()
		ch.unlock()
		return nil
	}
	defer stmt.Close()
	err = stmt.Write(ctx, columns...)
	if err != nil {
		return err
	}
	err = stmt.Flush(ctx)
	if err != nil {
		return err
	}
	for _, col := range columns {
		col.Reset()
	}
	return nil
}

func (ch *conn) InsertStream(ctx context.Context, query string) (InsertStmt, error) {
	return ch.InsertStreamWithOption(ctx, query, nil)
}

// Insert send query for insert and prepare insert stmt with setting option
func (ch *conn) InsertStreamWithOption(
	ctx context.Context,
	query string,
	queryOptions *QueryOptions,
) (InsertStmt, error) {
	err := ch.lock()
	if err != nil {
		return nil, err
	}

	var hasError bool
	defer func() {
		if hasError {
			ch.Close()
		}
	}()

	if ctx != context.Background() {
		select {
		case <-ctx.Done():
			return nil, newContextAlreadyDoneError(ctx)
		default:
		}
		ch.contextWatcher.Watch(ctx)
		defer ch.contextWatcher.Unwatch()
	}

	if queryOptions == nil {
		queryOptions = emptyQueryOptions
	}

	err = ch.sendQueryWithOption(query, queryOptions.QueryID, queryOptions.Settings, queryOptions.Parameters)
	if err != nil {
		hasError = true
		return nil, preferContextOverNetTimeoutError(ctx, err)
	}
	var blockData *block
	var res any
	res, err = ch.receiveAndProcessData(queryOptions)
	if err != nil {
		hasError = true
		return nil, preferContextOverNetTimeoutError(ctx, err)
	}

	if res == nil {
		return nil, nil
	}

	if b, ok := res.(*block); ok {
		blockData = b
	} else {
		hasError = true
		return nil, &unexpectedPacket{expected: "serverData", actual: res}
	}

	err = blockData.readColumnsHeader()
	if err != nil {
		hasError = true
		return nil, preferContextOverNetTimeoutError(ctx, err)
	}

	s := &insertStmt{
		conn:         ch,
		query:        query,
		block:        blockData,
		queryOptions: queryOptions,
		clientInfo:   nil,
	}

	return s, nil
}
