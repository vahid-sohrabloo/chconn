package chconn

import (
	"bytes"
	"fmt"
	"math"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// Column contains details of ClickHouse column

type block struct {
	c             *conn
	ColumnsHeader []column.ColumnHeader
	NumRows       uint64
	NumColumns    uint64
	info          blockInfo
	headerWriter  *readerwriter.Writer
	// dataHeaders are the column headers of the last data block read, by
	// position; nameBuf and typeBuf hold the name and type read before they
	// are compared with those of the column.
	dataHeaders []column.ColumnHeader
	nameBuf     []byte
	typeBuf     []byte
}

// The most columns and rows a block from the server may claim. Anything past
// them is not a block.
const (
	maxBlockColumns = 1 << 20
	maxBlockRows    = min(math.MaxInt, 1<<40)
)

func newBlock(ch *conn) *block {
	return &block{
		c:            ch,
		headerWriter: readerwriter.NewWriter(),
	}
}

func (b *block) reset() {
	b.headerWriter.Reset()
	b.ColumnsHeader = b.ColumnsHeader[:0]
	b.NumRows = 0
	b.NumColumns = 0
}

func (b *block) read() error {
	if _, err := b.c.reader.ByteString(); err != nil { // temporary table
		return &readError{"block: temporary table", err}
	}
	b.c.reader.SetCompress(b.c.compress)
	// NOTE: compression is intentionally left active after read() returns.
	// The caller (readColumnsHeader or readColumnsData) continues reading from
	// the same compressed frame, and is responsible for calling SetCompress(false).

	var err error
	err = b.info.read(b.c.reader)
	if err != nil {
		return err
	}

	b.NumColumns, err = b.c.reader.Uvarint()
	if err != nil {
		return &readError{"block: read NumColumns", err}
	}

	if b.NumColumns > maxBlockColumns {
		return &readError{"block: read NumColumns", fmt.Errorf("implausible column count %d", b.NumColumns)}
	}

	b.NumRows, err = b.c.reader.Uvarint()
	if err != nil {
		return &readError{"block: read NumRows", err}
	}
	if b.NumRows > maxBlockRows {
		return &readError{"block: read NumRows", fmt.Errorf("implausible row count %d", b.NumRows)}
	}
	return nil
}

func readColumnHeader(r *readerwriter.Reader, serverInfo *shared.ServerInfo) (column.ColumnHeader, error) {
	var err error
	c := column.ColumnHeader{}
	c.Name, err = r.ReadBytes(c.Name)
	if err != nil {
		return c, fmt.Errorf("read column name: %w", err)
	}

	c.ChType, err = r.ReadBytes(c.ChType)
	if err != nil {
		return c, fmt.Errorf("read column type: %w", err)
	}

	if serverInfo.Revision >= helper.DbmsMinProtocolWithCustomSerialization {
		hasCustomSerialization, err := r.ReadByte()
		if err != nil {
			return c, fmt.Errorf("read custom serialization: %w", err)
		}
		if hasCustomSerialization == 1 {
			if err := c.ReadSerializationKinds(r); err != nil {
				return c, fmt.Errorf("column %q: %w", string(c.Name), err)
			}
		}
	}

	return c, nil
}

func (b *block) readColumnsHeader() error {
	// block.read() left compression active; we continue reading from the same
	// compressed frame, then turn compression off when done.
	defer b.c.reader.SetCompress(false)
	b.ColumnsHeader = make([]column.ColumnHeader, b.NumColumns)

	for i := uint64(0); i < b.NumColumns; i++ {
		col, err := readColumnHeader(b.c.reader, b.c.serverInfo)
		if err != nil {
			return err
		}
		b.ColumnsHeader[i] = col
	}
	return nil
}

// readDataColumnHeader reads the header of col in a data block into h, which
// holds the header of the column at the same position in the block before.
// A name or a type that did not change is the one col already holds, so the
// blocks of a query read their headers without allocating, and col sees no
// memory that is reused.
func (b *block) readDataColumnHeader(h *column.ColumnHeader, col column.ColumnCore) error {
	var err error
	h.Name, h.ChType = nil, nil
	if b.nameBuf, err = b.c.reader.ReadBytes(b.nameBuf[:0]); err != nil {
		return fmt.Errorf("read column name: %w", err)
	}
	h.Name = sameBytes(col.Name(), b.nameBuf)
	if b.typeBuf, err = b.c.reader.ReadBytes(b.typeBuf[:0]); err != nil {
		return fmt.Errorf("read column type: %w", err)
	}
	h.ChType = sameBytes(col.Type(), b.typeBuf)
	h.ClearSerializationKinds()
	if b.c.serverInfo.Revision >= helper.DbmsMinProtocolWithCustomSerialization {
		hasCustomSerialization, err := b.c.reader.ReadByte()
		if err != nil {
			return fmt.Errorf("read custom serialization: %w", err)
		}
		if hasCustomSerialization == 1 {
			if err := h.ReadSerializationKinds(b.c.reader); err != nil {
				return fmt.Errorf("column %q: %w", string(h.Name), err)
			}
		}
	}
	return nil
}

func resetColumns(columns []column.ColumnCore) {
	for _, col := range columns {
		col.Reset()
	}
}

// sameBytes returns held when it holds read, and a copy of read otherwise; nil
// for nothing read, as before.
func sameBytes(held, read []byte) []byte {
	if len(read) == 0 {
		return nil
	}
	if bytes.Equal(held, read) {
		return held
	}
	return bytes.Clone(read)
}

func (b *block) readColumnsData(needValidateData bool, columns ...column.ColumnCore) (err error) {
	defer func() {
		if err != nil {
			// Part of this block over the last one.
			resetColumns(columns)
		}
	}()
	b.c.reader.SetCompress(b.c.compress)
	defer b.c.reader.SetCompress(false)
	if cap(b.dataHeaders) < len(columns) {
		b.dataHeaders = make([]column.ColumnHeader, len(columns))
	}
	b.dataHeaders = b.dataHeaders[:len(columns)]
	for i, col := range columns {
		colHeader := &b.dataHeaders[i]
		err := b.readDataColumnHeader(colHeader, col)
		if err != nil {
			return fmt.Errorf("read column header %q: %w", string(colHeader.Name), err)
		}
		err = col.SetColumnHeader(*colHeader)
		if err != nil {
			return fmt.Errorf("read column header %q: %w", string(colHeader.Name), err)
		}
		err = col.ReadHeader(b.c.reader, b.c.serverInfo)
		if err != nil {
			return fmt.Errorf("read column header \"%s\": %w", string(col.Name()), err)
		}

		if b.NumRows == 0 {
			continue
		}
		err = col.ReadRaw(readerwriter.Len(b.NumRows))
		if err != nil {
			return fmt.Errorf("read data %q: %w", col.Name(), err)
		}
	}
	return nil
}

func (b *block) reorderColumns(columns []column.ColumnCore) ([]column.ColumnCore, error) {
	for i, c := range b.ColumnsHeader {
		// check if already sorted
		if bytes.Equal(columns[i].Name(), b.ColumnsHeader[i].Name) {
			continue
		}
		index, col := findColumn(columns, c.Name)
		if col == nil {
			return nil, &ColumnNotFoundError{
				Column: string(c.Name),
			}
		}
		columns[index] = columns[i]
		columns[i] = col
	}
	return columns, nil
}

func findColumn(columns []column.ColumnCore, name []byte) (int, column.ColumnCore) {
	for i, col := range columns {
		if bytes.Equal(col.Name(), name) {
			return i, col
		}
	}
	return 0, nil
}

func (b *block) writeHeader(numRows int) error {
	b.info.write(b.c.writer)
	// NumColumns
	b.c.writer.Uvarint(b.NumColumns)
	// NumRows
	b.c.writer.Uvarint(uint64(numRows))
	_, err := b.c.writer.WriteTo(b.c.writerToCompress)
	if err != nil {
		return &writeError{"write block info", err}
	}
	err = b.c.flushCompress()
	if err != nil {
		return &writeError{"flush block info", err}
	}

	return nil
}

func (b *block) writeColumnsBuffer(columns ...column.ColumnCore) error {
	numRows := columns[0].NumRow()
	b.headerWriter.Server = b.c.serverInfo
	for i, column := range b.ColumnsHeader {
		if numRows != columns[i].NumRow() {
			return &NumberWriteError{
				FirstNumRow: numRows,
				NumRow:      columns[i].NumRow(),
				Column:      string(column.Name),
				FirstColumn: string(b.ColumnsHeader[0].Name),
			}
		}
		b.headerWriter.Reset()
		b.headerWriter.ByteString(column.Name)
		b.headerWriter.ByteString(helper.QuoteSkips(column.ChType))

		if b.c.serverInfo.Revision >= helper.DbmsMinProtocolWithCustomSerialization {
			b.headerWriter.Uint8(0)
		}

		columns[i].HeaderWriter(b.headerWriter)
		if _, err := b.headerWriter.WriteTo(b.c.writerToCompress); err != nil {
			return &writeError{"block: write header block data for column " + string(column.Name), err}
		}
		if _, err := columns[i].WriteTo(&b.c.columnWriter); err != nil {
			return &writeError{"block: write block data for column " + string(column.Name), err}
		}
	}
	err := b.c.flushCompress()
	if err != nil {
		return &writeError{"block: flush block data", err}
	}
	return nil
}

func (b *block) getColumnsByChType() ([]column.ColumnCore, error) {
	columns := make([]column.ColumnCore, len(b.ColumnsHeader))
	for i, col := range b.ColumnsHeader {
		columnByType, err := column.ColumnByType(col.ChType, 0, false, false, b.c.serverInfo.Timezone)
		if err != nil {
			return nil, err
		}
		err = columnByType.SetColumnHeader(col)
		if err != nil {
			return nil, fmt.Errorf("set column header %q: %w", string(col.Name), err)
		}
		columns[i] = columnByType
	}
	return columns, nil
}

type blockInfo struct {
	isOverflows uint8
	bucketNum   int32
}

func (info *blockInfo) read(r *readerwriter.Reader) error {
	for {
		fieldID, err := r.Uvarint()
		if err != nil {
			return &readError{"blockInfo: read field id", err}
		}
		if fieldID == 0 {
			break
		}
		switch fieldID {
		case 1:
			if info.isOverflows, err = r.ReadByte(); err != nil {
				return &readError{"blockInfo: read isOverflows", err}
			}
		case 2:
			if info.bucketNum, err = r.Int32(); err != nil {
				return &readError{"blockInfo: read bucketNum", err}
			}
		case 3:
			// out_of_order_buckets: vector<Int32> — read count then skip values
			count, err := r.Uvarint()
			if err != nil {
				return &readError{"blockInfo: read out_of_order_buckets count", err}
			}
			for range count {
				if _, err := r.Int32(); err != nil {
					return &readError{"blockInfo: read out_of_order_buckets value", err}
				}
			}
		default:
			return fmt.Errorf("blockInfo: unknown field id %d", fieldID)
		}
	}
	return nil
}

func (info *blockInfo) write(w *readerwriter.Writer) {
	w.Uvarint(1)
	w.Uint8(info.isOverflows)
	w.Uvarint(2)

	if info.bucketNum == 0 {
		info.bucketNum = -1
	}
	w.Int32(info.bucketNum)
	w.Uvarint(0)
}
