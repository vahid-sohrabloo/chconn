package chconn

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The settings of the address are those of every query, unless the query has its own.
func TestRuntimeParams(t *testing.T) {
	config, err := ParseConfig(testAddress(t))
	require.NoError(t, err)
	config.RuntimeParams["max_threads"] = "3"
	config.RuntimeParams["max_block_size"] = "1234"
	c, err := ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	defer c.Close()
	const query = "SELECT toUInt64(getSetting('max_threads')), toUInt64(getSetting('max_block_size'))"
	for _, own := range []Settings{nil, {{Name: "max_threads", Value: "2"}}} {
		var threads, size uint64
		require.NoError(t, c.QueryRowWithOption(t.Context(), query, &QueryOptions{Settings: own}).Scan(&threads, &size))
		require.Equal(t, uint64(3-len(own)), threads)
		require.Equal(t, uint64(1234), size)
	}

	// A wrong one doesn't matter to a query that has its own, and one without a name is refused.
	// Over HTTP a connect is a query.
	config.RuntimeParams["max_threads"] = "many"
	wrong, err := ConnectConfig(t.Context(), config)
	if config.HTTP {
		require.Error(t, err)
		wrong = c
	} else {
		require.NoError(t, err)
		defer wrong.Close()
	}
	require.NoError(t, wrong.ExecWithOption(t.Context(), "SELECT 1", &QueryOptions{Settings: Settings{{Name: "max_threads", Value: "2"}}}))
	config.RuntimeParams = map[string]string{"": "1"}
	_, err = ConnectConfig(t.Context(), config)
	require.ErrorContains(t, err, "no name")
}

// A connect that fails closes its socket.
func TestConnectErrorClosesSocket(t *testing.T) {
	config, err := ParseConfig(os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	dial := config.DialFunc
	var socket *closeRecorder
	ctx, cancel := context.WithCancel(t.Context())
	config.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil { // such as for the next address of the host
			return nil, err
		}
		socket = &closeRecorder{Conn: c}
		return socket, nil
	}
	config.User = "no_such_user"
	_, err = ConnectConfig(ctx, config)
	require.Error(t, err)
	require.True(t, socket.closed)

	config.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil { // such as for the next address of the host
			return nil, err
		}
		socket = &closeRecorder{Conn: c}
		cancel()
		return socket, nil
	}
	_, err = ConnectConfig(ctx, config)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, socket.closed)
}

type closeRecorder struct {
	net.Conn
	closed bool
}

func (c *closeRecorder) Close() error {
	c.closed = true
	return c.Conn.Close()
}

// ValidateConnect is asked about each server, and the next one is tried when it refuses.
func TestValidateConnect(t *testing.T) {
	config, err := ParseConfig(testAddress(t))
	require.NoError(t, err)
	config.Fallbacks = []*FallbackConfig{{Host: config.Host, Port: config.Port, TLSConfig: config.TLSConfig, HTTP: config.HTTP}}
	lookup := config.LookupFunc
	config.LookupFunc = func(ctx context.Context, host string) ([]string, error) { // one for each host
		ips, err := lookup(ctx, host)
		return ips[:min(len(ips), 1)], err
	}
	errRefused := errors.New("refused")
	var asked []Conn
	config.ValidateConnect = func(ctx context.Context, c Conn) error {
		asked = append(asked, c)
		if len(asked) == 1 {
			return errRefused
		}
		return c.Ping(ctx)
	}
	c, err := ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	defer c.Close()
	require.Len(t, asked, 2)
	require.True(t, asked[0].IsClosed())
	require.Same(t, asked[1], c)

	config.ValidateConnect = func(context.Context, Conn) error { return errRefused }
	_, err = ConnectConfig(t.Context(), config)
	require.ErrorIs(t, err, errRefused)
}
