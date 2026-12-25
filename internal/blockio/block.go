// Package blockio reads and writes blocks of columns as the server sends them, over
// any connection.
package blockio

import (
	"bytes"
	"fmt"
	"math"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

// Block is one block of columns. It is used again for the next.
type Block struct {
	reader        *readerwriter.Reader
	server        *shared.ServerInfo
	ColumnsHeader []column.ColumnHeader
	NumRows       uint64
	NumColumns    uint64
	info          info
	headerWriter  *readerwriter.Writer
	// DataHeaders are the column headers of the last data block read, by
	// position; nameBuf and typeBuf hold the name and type read before they
	// are compared with those of the column.
	DataHeaders []column.ColumnHeader
	nameBuf     []byte
	typeBuf     []byte
}

// The most columns and rows a block from the server may claim. Anything past
// them is not a block.
const (
	maxBlockColumns = 1 << 20
	maxBlockRows    = min(math.MaxInt, 1<<40)
)

// New returns a Block that is read from reader.
func New(reader *readerwriter.Reader, server *shared.ServerInfo) *Block {
	return &Block{
		reader:       reader,
		server:       server,
		headerWriter: readerwriter.NewWriter(),
	}
}

// Reset forgets the block read last.
func (b *Block) Reset() {
	b.headerWriter.Reset()
	b.ColumnsHeader = b.ColumnsHeader[:0]
	b.NumRows = 0
	b.NumColumns = 0
}

// ReadInfo reads what comes before the columns.
func (b *Block) ReadInfo() error {
	var err error
	err = b.info.read(b.reader)
	if err != nil {
		return err
	}

	b.NumColumns, err = b.reader.Uvarint()
	if err != nil {
		return fmt.Errorf("block: read NumColumns (%w)", err)
	}

	if b.NumColumns > maxBlockColumns {
		return fmt.Errorf("block: read NumColumns (implausible column count %d)", b.NumColumns)
	}

	b.NumRows, err = b.reader.Uvarint()
	if err != nil {
		return fmt.Errorf("block: read NumRows (%w)", err)
	}
	if b.NumRows > maxBlockRows {
		return fmt.Errorf("block: read NumRows (implausible row count %d)", b.NumRows)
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

// ReadColumnsHeader reads the names and types of a block without rows.
func (b *Block) ReadColumnsHeader() error {
	b.ColumnsHeader = make([]column.ColumnHeader, b.NumColumns)

	for i := uint64(0); i < b.NumColumns; i++ {
		col, err := readColumnHeader(b.reader, b.server)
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
func (b *Block) readDataColumnHeader(h *column.ColumnHeader, col column.ColumnCore) error {
	var err error
	h.Name, h.ChType = nil, nil
	if b.nameBuf, err = b.reader.ReadBytes(b.nameBuf[:0]); err != nil {
		return fmt.Errorf("read column name: %w", err)
	}
	h.Name = sameBytes(col.Name(), b.nameBuf)
	if b.typeBuf, err = b.reader.ReadBytes(b.typeBuf[:0]); err != nil {
		return fmt.Errorf("read column type: %w", err)
	}
	h.ChType = sameBytes(col.Type(), b.typeBuf)
	h.ClearSerializationKinds()
	if b.server.Revision >= helper.DbmsMinProtocolWithCustomSerialization {
		hasCustomSerialization, err := b.reader.ReadByte()
		if err != nil {
			return fmt.Errorf("read custom serialization: %w", err)
		}
		if hasCustomSerialization == 1 {
			if err := h.ReadSerializationKinds(b.reader); err != nil {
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

// ReadColumns reads the columns of a block. The columns are empty after an error.
func (b *Block) ReadColumns(columns ...column.ColumnCore) (err error) {
	defer func() {
		if err != nil {
			// Part of this block over the last one.
			resetColumns(columns)
		}
	}()
	if cap(b.DataHeaders) < len(columns) {
		b.DataHeaders = make([]column.ColumnHeader, len(columns))
	}
	b.DataHeaders = b.DataHeaders[:len(columns)]
	for i, col := range columns {
		colHeader := &b.DataHeaders[i]
		err := b.readDataColumnHeader(colHeader, col)
		if err != nil {
			return fmt.Errorf("read column header %q: %w", string(colHeader.Name), err)
		}
		if err := b.readColumn(col, colHeader); err != nil {
			return err
		}
	}
	return nil
}

// ReadColumnsFunc is ReadColumns for the first block of a client that gets no header
// before it: pick returns the column to read for each header.
func (b *Block) ReadColumnsFunc(
	pick func(i int, header *column.ColumnHeader) (column.ColumnCore, error),
) (columns []column.ColumnCore, err error) {
	defer func() {
		if err != nil {
			resetColumns(columns)
		}
	}()
	for i := range int(b.NumColumns) {
		header, err := readColumnHeader(b.reader, b.server)
		if err != nil {
			return columns, err
		}
		col, err := pick(i, &header)
		if err != nil {
			return columns, err
		}
		columns = append(columns, col)
		if err := b.readColumn(col, &header); err != nil {
			return columns, err
		}
	}
	return columns, nil
}

// readColumn reads the data of col, whose header was read.
func (b *Block) readColumn(col column.ColumnCore, header *column.ColumnHeader) error {
	if err := col.SetColumnHeader(*header); err != nil {
		return fmt.Errorf("read column header %q: %w", string(header.Name), err)
	}
	if err := col.ReadHeader(b.reader, b.server); err != nil {
		return fmt.Errorf("read column header \"%s\": %w", string(col.Name()), err)
	}
	if b.NumRows == 0 {
		return nil
	}
	if err := col.ReadRaw(readerwriter.Len(b.NumRows)); err != nil {
		return fmt.Errorf("read data %q: %w", col.Name(), err)
	}
	return nil
}

// Reorder puts the columns in the order of ColumnsHeader, by name. missing is the
// name that none of them has.
func (b *Block) Reorder(columns []column.ColumnCore) (ordered []column.ColumnCore, missing []byte) {
	for i, c := range b.ColumnsHeader {
		// check if already sorted
		if bytes.Equal(columns[i].Name(), b.ColumnsHeader[i].Name) {
			continue
		}
		index, col := findColumn(columns, c.Name)
		if col == nil {
			return nil, c.Name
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

// WriteInfo writes what comes before the columns of a block of numRows rows.
func (b *Block) WriteInfo(w *readerwriter.Writer, numRows int) {
	b.info.write(w)
	w.Uvarint(b.NumColumns)
	w.Uvarint(uint64(numRows))
}

// WriteColumns writes the columns, which are those of ColumnsHeader.
func (b *Block) WriteColumns(w *readerwriter.RevisionWriter, columns ...column.ColumnCore) error {
	b.headerWriter.Server = b.server
	for i, column := range b.ColumnsHeader {
		b.headerWriter.Reset()
		b.headerWriter.ByteString(column.Name)
		b.headerWriter.ByteString(helper.QuoteSkips(column.ChType))

		if b.server.Revision >= helper.DbmsMinProtocolWithCustomSerialization {
			b.headerWriter.Uint8(0)
		}

		columns[i].HeaderWriter(b.headerWriter)
		if _, err := b.headerWriter.WriteTo(w.Writer); err != nil {
			return fmt.Errorf("block: write header block data for column %s (%w)", string(column.Name), err)
		}
		if _, err := columns[i].WriteTo(w); err != nil {
			return fmt.Errorf("block: write block data for column %s (%w)", string(column.Name), err)
		}
	}
	return nil
}

// NewColumns returns new columns for the types in ColumnsHeader.
func (b *Block) NewColumns() ([]column.ColumnCore, error) {
	columns := make([]column.ColumnCore, len(b.ColumnsHeader))
	for i, col := range b.ColumnsHeader {
		columnByType, err := column.ColumnByType(col.ChType, 0, false, false, b.server.Timezone)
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

type info struct {
	isOverflows uint8
	bucketNum   int32
}

func (info *info) read(r *readerwriter.Reader) error {
	for {
		fieldID, err := r.Uvarint()
		if err != nil {
			return fmt.Errorf("blockInfo: read field id (%w)", err)
		}
		if fieldID == 0 {
			break
		}
		switch fieldID {
		case 1:
			if info.isOverflows, err = r.ReadByte(); err != nil {
				return fmt.Errorf("blockInfo: read isOverflows (%w)", err)
			}
		case 2:
			if info.bucketNum, err = r.Int32(); err != nil {
				return fmt.Errorf("blockInfo: read bucketNum (%w)", err)
			}
		case 3:
			// out_of_order_buckets: vector<Int32> — read count then skip values
			count, err := r.Uvarint()
			if err != nil {
				return fmt.Errorf("blockInfo: read out_of_order_buckets count (%w)", err)
			}
			for range count {
				if _, err := r.Int32(); err != nil {
					return fmt.Errorf("blockInfo: read out_of_order_buckets value (%w)", err)
				}
			}
		default:
			return fmt.Errorf("blockInfo: unknown field id %d", fieldID)
		}
	}
	return nil
}

func (info *info) write(w *readerwriter.Writer) {
	w.Uvarint(1)
	w.Uint8(info.isOverflows)
	w.Uvarint(2)

	if info.bucketNum == 0 {
		info.bucketNum = -1
	}
	w.Int32(info.bucketNum)
	w.Uvarint(0)
}
