package format

import (
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

const maxColumns = 1 << 20

// NativeWriter writes columns in ClickHouse Native binary format to an io.Writer.
type NativeWriter struct {
	w            io.Writer
	headerWriter *readerwriter.Writer
	columns      []column.ColumnCore
}

// NewNativeWriter creates a new NativeWriter that writes to w.
func NewNativeWriter(w io.Writer) *NativeWriter {
	return &NativeWriter{
		w:            w,
		headerWriter: readerwriter.NewWriter(),
	}
}

// WriteBlock writes pre-populated columns as one Native block.
// All columns must have the same number of rows.
// A column whose Go type is not the one of its SetType is written as it is when the data is
// laid out the same, such as a uint32 for a DateTime. Otherwise it is an error.
func (n *NativeWriter) WriteBlock(columns ...column.ColumnCore) error {
	if len(columns) == 0 {
		return nil
	}

	numRows := columns[0].NumRow()
	for i := 1; i < len(columns); i++ {
		if columns[i].NumRow() != numRows {
			return fmt.Errorf("native: column %q has %d rows, expected %d",
				string(columns[i].Name()), columns[i].NumRow(), numRows)
		}
	}
	for _, col := range columns {
		// As in an insert: the columns inside have to know the type, too.
		if len(col.Type()) > 0 {
			err := col.SetColumnHeader(column.ColumnHeader{Name: col.Name(), ChType: col.Type()})
			var otherType *column.ErrInvalidType
			if err != nil && (!errors.As(err, &otherType) || !otherType.SameLayout()) {
				return fmt.Errorf("native: column %q: %w", string(col.Name()), err)
			}
		}
		if err := col.ValidateInsert(); err != nil {
			return fmt.Errorf("native: column %q: %w", string(col.Name()), err)
		}
	}

	// Write block header: NumColumns, NumRows
	n.headerWriter.Reset()
	n.headerWriter.Uvarint(uint64(len(columns)))
	n.headerWriter.Uvarint(uint64(numRows))
	if _, err := n.headerWriter.WriteTo(n.w); err != nil {
		return fmt.Errorf("native: write block header: %w", err)
	}

	// Write each column
	for _, col := range columns {
		n.headerWriter.Reset()
		n.headerWriter.ByteString(col.Name())
		n.headerWriter.ByteString(helper.QuoteSkips(col.Type()))
		// A column of no rows has no data, not even a serialization prefix.
		if numRows > 0 {
			col.HeaderWriter(n.headerWriter)
		}
		if _, err := n.headerWriter.WriteTo(n.w); err != nil {
			return fmt.Errorf("native: write column %q header: %w", string(col.Name()), err)
		}
		if numRows == 0 {
			continue
		}
		if _, err := col.WriteTo(n.w); err != nil {
			return fmt.Errorf("native: write column %q data: %w", string(col.Name()), err)
		}
	}

	return nil
}

// SetColumns defines the schema for Append mode.
// Column objects are auto-created via column.ColumnByType.
func (n *NativeWriter) SetColumns(headers []column.ColumnHeader) error {
	columns := make([]column.ColumnCore, len(headers))
	for i, h := range headers {
		col, err := column.ColumnByType(h.ChType, 0, false, false, "")
		if err != nil {
			return fmt.Errorf("native: create column %q (type %s): %w", string(h.Name), string(h.ChType), err)
		}
		if err := col.SetColumnHeader(h); err != nil {
			return fmt.Errorf("native: set column header %q: %w", string(h.Name), err)
		}
		columns[i] = col
	}
	n.columns = columns
	return nil
}

// Append adds one row of values. Requires SetColumns to be called first.
func (n *NativeWriter) Append(values ...any) error {
	if n.columns == nil {
		return fmt.Errorf("native: SetColumns must be called before Append")
	}
	if len(values) != len(n.columns) {
		return fmt.Errorf("native: expected %d values, got %d", len(n.columns), len(values))
	}
	if i, err := blockio.AppendRow(n.columns, values); err != nil {
		return fmt.Errorf("native: append to column %q: %w", string(n.columns[i].Name()), err)
	}
	return nil
}

// Flush writes accumulated rows as a block and resets columns.
func (n *NativeWriter) Flush() error {
	if n.columns == nil {
		return fmt.Errorf("native: SetColumns must be called before Flush")
	}
	if err := n.WriteBlock(n.columns...); err != nil {
		return err
	}
	for _, col := range n.columns {
		col.Reset()
	}
	return nil
}

// Columns returns the current column objects for direct typed access.
func (n *NativeWriter) Columns() []column.ColumnCore {
	return n.columns
}

// NativeReader reads ClickHouse Native binary format from an io.Reader.
type NativeReader struct {
	headerWriter *readerwriter.Writer
}

// NewNativeReader creates a new NativeReader.
func NewNativeReader() *NativeReader {
	return &NativeReader{
		headerWriter: readerwriter.NewWriter(),
	}
}

// ReadBlock reads one Native block from r, returning populated columns.
// Returns io.EOF when no more data is available, and io.ErrUnexpectedEOF when
// the data ends inside a block or does not hold what its counts and offsets
// claim, as in a corrupt block.
func (n *NativeReader) ReadBlock(r io.Reader, serverInfo *shared.ServerInfo) ([]column.ColumnCore, error) {
	_, columns, err := n.ReadBlockColumns(r, serverInfo, nil)
	return columns, err
}

// ReadBlockColumns reads one Native block from r like ReadBlock, but returns
// only the columns keep accepts, and the block's row count. A nil keep accepts
// every column. Native does not store column lengths, so a refused column is
// still decoded, then dropped: only one refused column is held at a time.
// Returns io.EOF when no more data is available, and io.ErrUnexpectedEOF when
// the data ends inside a block or does not hold what its counts and offsets
// claim, as in a corrupt block.
func (n *NativeReader) ReadBlockColumns(
	r io.Reader,
	serverInfo *shared.ServerInfo,
	keep func(name, chType string) bool,
) (int, []column.ColumnCore, error) {
	if serverInfo == nil {
		serverInfo = shared.EmptyServerInfo()
	}

	reader := readerwriter.NewReader(r)

	numColumns, err := reader.Uvarint()
	if err != nil {
		// If the reader is at EOF, return io.EOF
		return 0, nil, fmt.Errorf("native: read num columns: %w", err)
	}

	if numColumns > maxColumns {
		return 0, nil, fmt.Errorf("native: implausible column count %d", numColumns)
	}

	numRows, err := reader.Uvarint()
	if err != nil {
		return 0, nil, fmt.Errorf("native: read num rows: %w", midBlock(err))
	}
	if numRows > math.MaxInt {
		return 0, nil, fmt.Errorf("native: implausible row count %d", numRows)
	}

	var columns []column.ColumnCore
	if keep == nil {
		columns = make([]column.ColumnCore, 0, numColumns)
	}
	for range numColumns {
		name, err := reader.ByteString()
		if err != nil {
			return 0, nil, fmt.Errorf("native: read column name: %w", midBlock(err))
		}

		chType, err := reader.ByteString()
		if err != nil {
			return 0, nil, fmt.Errorf("native: read column type: %w", midBlock(err))
		}

		col, err := column.ColumnByType(chType, 0, false, false, serverInfo.Timezone)
		if err != nil {
			return 0, nil, fmt.Errorf("native: create column %q (type %s): %w", string(name), string(chType), err)
		}

		if err := col.SetColumnHeader(column.ColumnHeader{
			Name:   name,
			ChType: chType,
		}); err != nil {
			return 0, nil, fmt.Errorf("native: set column header %q: %w", string(name), err)
		}

		// A column of no rows has no data, not even a serialization prefix.
		if numRows > 0 {
			if err := col.ReadHeader(reader, serverInfo); err != nil {
				return 0, nil, fmt.Errorf("native: read header for column %q: %w", string(name), midBlock(err))
			}
			if err := col.ReadRaw(readerwriter.Len(numRows)); err != nil {
				return 0, nil, fmt.Errorf("native: read data for column %q: %w", string(name), midBlock(err))
			}
			if got := col.NumRow(); got != int(numRows) {
				return 0, nil, fmt.Errorf("native: column %q has %d rows, want %d: %w", string(name), got, numRows, io.ErrUnexpectedEOF)
			}
		}

		if keep == nil || keep(string(name), string(chType)) {
			columns = append(columns, col)
		}
	}

	return int(numRows), columns, nil
}

// resetAfter empties columns whose read failed, which hold a part of the block
// over the last one. At the end of the data they keep the last block.
func resetAfter(err error, columns []column.ColumnCore) {
	if err == nil || errors.Is(err, io.EOF) {
		return
	}
	for _, col := range columns {
		col.Reset()
	}
}

// midBlock turns an end of input inside a block into io.ErrUnexpectedEOF, so
// only an end at a block boundary reads as io.EOF.
func midBlock(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// ReadBlockInto reads one block into pre-existing columns.
// The column names and types from the stream must match the provided columns.
// Returns io.EOF when no more data is available, and io.ErrUnexpectedEOF when
// the data ends inside a block or does not hold what its counts and offsets
// claim, as in a corrupt block.
func (n *NativeReader) ReadBlockInto(
	r io.Reader, serverInfo *shared.ServerInfo, columns ...column.ColumnCore,
) (err error) {
	defer func() { resetAfter(err, columns) }()
	if serverInfo == nil {
		serverInfo = shared.EmptyServerInfo()
	}

	reader := readerwriter.NewReader(r)

	numColumns, err := reader.Uvarint()
	if err != nil {
		return fmt.Errorf("native: read num columns: %w", err)
	}

	if numColumns > maxColumns {
		return fmt.Errorf("native: implausible column count %d", numColumns)
	}

	if int(numColumns) != len(columns) {
		return fmt.Errorf("native: expected %d columns, got %d in stream", len(columns), numColumns)
	}

	numRows, err := reader.Uvarint()
	if err != nil {
		return fmt.Errorf("native: read num rows: %w", midBlock(err))
	}
	if numRows > math.MaxInt {
		return fmt.Errorf("native: implausible row count %d", numRows)
	}

	for i, col := range columns {
		name, err := reader.ByteString()
		if err != nil {
			return fmt.Errorf("native: read column %d name: %w", i, midBlock(err))
		}

		chType, err := reader.ByteString()
		if err != nil {
			return fmt.Errorf("native: read column %d type: %w", i, midBlock(err))
		}

		if err := col.SetColumnHeader(column.ColumnHeader{
			Name:   name,
			ChType: chType,
		}); err != nil {
			return fmt.Errorf("native: set column header %q: %w", string(name), err)
		}

		if numRows == 0 {
			col.Reset()
		} else {
			if err := col.ReadHeader(reader, serverInfo); err != nil {
				return fmt.Errorf("native: read header for column %q: %w", string(name), midBlock(err))
			}
			if err := col.ReadRaw(readerwriter.Len(numRows)); err != nil {
				return fmt.Errorf("native: read data for column %q: %w", string(name), midBlock(err))
			}
			if got := col.NumRow(); got != int(numRows) {
				return fmt.Errorf("native: column %q has %d rows, want %d: %w", string(name), got, numRows, io.ErrUnexpectedEOF)
			}
		}
	}

	return nil
}

// Read streams all blocks from a SelectStmt to w in Native binary format.
// This is the export path: SELECT → Native binary file.
func (n *NativeReader) Read(stmt chconn.SelectStmt, w io.Writer) error {
	writer := NewNativeWriter(w)
	for stmt.Next() {
		columns := stmt.Columns()
		if err := writer.WriteBlock(columns...); err != nil {
			return err
		}
	}
	return stmt.Err()
}
