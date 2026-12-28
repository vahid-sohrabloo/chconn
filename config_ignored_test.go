package chconn

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The settings of the address are those of every query, unless the query has its own.
func TestRuntimeParams(t *testing.T) {
	config, err := ParseConfig(os.Getenv("CHX_TEST_TCP_CONN_STRING"))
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
}

// ValidateConnect is asked about each server, and the next one is tried when it refuses.
func TestValidateConnect(t *testing.T) {
	config, err := ParseConfig(os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	config.Fallbacks = []*FallbackConfig{{Host: config.Host, Port: config.Port, TLSConfig: config.TLSConfig}}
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
