package chconn

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// brokenPipe is a connection that the server closes when broken is set: it takes no more data, and
// what the server sent before, which is in broken, can be read.
type brokenPipe struct {
	net.Conn
	broken *bytes.Reader
}

func (c *brokenPipe) Write(b []byte) (int, error) {
	if c.broken != nil {
		return 0, &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}
	}
	return c.Conn.Write(b)
}

func (c *brokenPipe) Read(b []byte) (int, error) {
	if c.broken != nil {
		return c.broken.Read(b)
	}
	return c.Conn.Read(b)
}

// A server that refuses a block sends its exception and closes the connection, so the client can
// see that a write fails before it reads the reason.
func TestInsertReasonOfFailedWrite(t *testing.T) {
	config, err := ParseConfig(os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	dial := config.DialFunc
	var pipe *brokenPipe
	config.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		pipe = &brokenPipe{Conn: c}
		return pipe, nil
	}
	refused := []byte("\x02\xd5\x01\x00\x00\x0dDB::Exception\x08not_five\x00\x00")

	for _, compress := range []CompressMethod{CompressNone, CompressLZ4} {
		config.Compress = compress
		for _, atEnd := range []bool{false, true} {
			for _, sent := range [][]byte{refused, nil} {
				conn, err := ConnectConfig(t.Context(), config)
				require.NoError(t, err)
				stmt, err := conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt8') VALUES")
				require.NoError(t, err)
				n := column.New[uint8]()
				n.Append(5)
				require.NoError(t, stmt.Write(t.Context(), n))
				pipe.broken = bytes.NewReader(sent)
				if atEnd {
					err = stmt.Flush(t.Context())
				} else {
					err = stmt.Write(t.Context(), n)
				}
				if sent != nil {
					var chErr *ChError
					require.ErrorAs(t, err, &chErr)
					require.Equal(t, ChErrorType(469), chErr.Code)
					require.Equal(t, "not_five", chErr.Message)
				} else {
					require.ErrorIs(t, err, syscall.EPIPE)
					require.NotErrorIs(t, err, io.EOF)
				}
				stmt.Close()
				require.True(t, conn.IsClosed())
			}
		}
	}
}
