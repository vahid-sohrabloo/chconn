package chconn

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
)

func TestBlockImpossibleCounts(t *testing.T) {
	read := func(columns, rows uint64) error {
		data := []byte{0, 0} // no temporary table, no block info
		data = binary.AppendUvarint(data, columns)
		data = binary.AppendUvarint(data, rows)
		b := newBlock(&conn{reader: readerwriter.NewReader(bufioReader(data))})
		if err := b.read(); err != nil {
			return err
		}
		return b.readColumnsHeader()
	}
	require.NoError(t, read(0, 1))
	require.ErrorContains(t, read(math.MaxUint64, 1), "implausible column count")
	require.ErrorContains(t, read(1<<20+1, 1), "implausible column count")
	require.ErrorContains(t, read(1, math.MaxUint64), "implausible row count")
	require.ErrorContains(t, read(1, 1<<40+1), "implausible row count")
}

func TestServerInfoImpossibleRules(t *testing.T) {
	data := binary.AppendUvarint(nil, 1<<62)
	err := readServerInfoExtended(&shared.ServerInfo{}, readerwriter.NewReader(bufioReader(data)),
		helper.DbmsMinProtocolVersionWithPasswordComplexityRules)
	require.ErrorContains(t, err, "password complexity rules")
}

func bufioReader(data []byte) *bufio.Reader { return bufio.NewReader(bytes.NewReader(data)) }
