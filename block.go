package chconn

import (
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/blockio"
)

// block is a block of a connection: after the name of a table, and compressed on
// its own.
type block struct {
	*blockio.Block
	c *conn
}

func newBlock(ch *conn) *block {
	return &block{Block: blockio.New(ch.reader, ch.serverInfo), c: ch}
}

func (b *block) read() error {
	if _, err := b.c.reader.ByteString(); err != nil { // temporary table
		return &readError{"block: temporary table", err}
	}
	b.c.reader.SetCompress(b.c.compress)
	// NOTE: compression is intentionally left active after read() returns.
	// The caller (readColumnsHeader or readColumnsData) continues reading from
	// the same compressed frame, and is responsible for calling SetCompress(false).
	return b.ReadInfo()
}

func (b *block) readColumnsHeader() error {
	// block.read() left compression active; we continue reading from the same
	// compressed frame, then turn compression off when done.
	defer b.c.reader.SetCompress(false)
	return b.ReadColumnsHeader()
}

func (b *block) readColumnsData(columns ...column.ColumnCore) error {
	b.c.reader.SetCompress(b.c.compress)
	defer b.c.reader.SetCompress(false)
	return b.ReadColumns(columns...)
}

func (b *block) reorderColumns(columns []column.ColumnCore) ([]column.ColumnCore, error) {
	columns, missing := b.Reorder(columns)
	if columns == nil {
		return nil, &ColumnNotFoundError{Column: string(missing)}
	}
	return columns, nil
}

func (b *block) writeHeader(numRows int) error {
	b.WriteInfo(b.c.writer, numRows)
	if _, err := b.c.writer.WriteTo(b.c.writerToCompress); err != nil {
		return &writeError{"write block info", err}
	}
	if err := b.c.flushCompress(); err != nil {
		return &writeError{"flush block info", err}
	}
	return nil
}

func (b *block) writeColumnsBuffer(columns ...column.ColumnCore) error {
	numRows := columns[0].NumRow()
	for i, column := range b.ColumnsHeader {
		if numRows != columns[i].NumRow() {
			return &NumberWriteError{
				FirstNumRow: numRows,
				NumRow:      columns[i].NumRow(),
				Column:      string(column.Name),
				FirstColumn: string(b.ColumnsHeader[0].Name),
			}
		}
	}
	if err := b.WriteColumns(&b.c.columnWriter, columns...); err != nil {
		return err
	}
	if err := b.c.flushCompress(); err != nil {
		return &writeError{"block: flush block data", err}
	}
	return nil
}
