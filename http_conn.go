package chconn

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/chconn-drivers/chconn/v4/shared"
)

const (
	httpBufferSize = 32 << 10
	// httpIdleTimeout is shorter than the time a server keeps an idle connection, 10 seconds
	// or more, so that a query is not sent on one that it is closing.
	httpIdleTimeout = 5 * time.Second
)

// httpConn is a Conn over HTTP. It keeps one connection to the server for its queries, and
// opens it again when the server has closed it.
type httpConn struct {
	*httpClient
	connState
	config     *Config
	serverInfo *shared.ServerInfo
	cancel     context.CancelFunc // of the query that is running
}

var _ Conn = (*httpConn)(nil)

func connectHTTP(ctx context.Context, config *Config, host *FallbackConfig) (Conn, error) {
	if config.ReaderFunc != nil || config.WriterFunc != nil {
		return nil, &connectError{config: config, msg: "ReaderFunc and WriterFunc can't be used over HTTP"}
	}
	address := &url.URL{Scheme: schemeHTTP, Host: host.address, Path: "/" + strings.TrimPrefix(config.HTTPPath, "/")}
	if host.TLSConfig != nil {
		address.Scheme = schemeHTTPS
	}
	client, err := newHTTPClient(&httpClientConfig{
		url:       address,
		database:  config.Database,
		user:      config.User,
		password:  config.Password,
		quotaKey:  config.QuotaKey,
		userAgent: config.ClientName,
		compress:  config.Compress,
		settings:  config.RuntimeParams,
		http:      &http.Client{Transport: httpTransport(config, host)},
	})
	if err != nil {
		return nil, &connectError{config: config, msg: "invalid config", err: err}
	}
	c := &httpConn{httpClient: client, config: config, serverInfo: &shared.ServerInfo{Name: "ClickHouse", Revision: httpRevision}}
	client.conn = c
	c.status = connStatusIdle
	if err := c.readServerInfo(ctx); err != nil {
		c.Close()
		if chErr, ok := errors.AsType[*ChError](err); ok {
			return nil, chErr
		}
		return nil, &connectError{config: config, msg: "request error", err: err}
	}
	return c, nil
}

// httpTransport returns a transport that connects to host as over TCP, whatever the address
// of a request is.
func httpTransport(config *Config, host *FallbackConfig) *http.Transport {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		if config.ConnectTimeout != 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, config.ConnectTimeout)
			defer cancel()
		}
		network, address := NetworkAddress(host.Host, host.Port)
		conn, err := config.DialFunc(ctx, network, address)
		if err != nil || host.TLSConfig == nil {
			return conn, err
		}
		tlsConn := tls.Client(conn, host.TLSConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, err
		}
		return tlsConn, nil
	}
	transport := &http.Transport{ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second}
	if t, ok := http.DefaultTransport.(*http.Transport); ok { // which a program can replace
		transport = t.Clone()
	}
	transport.Proxy = nil // DialFunc says how the server is reached
	transport.DialContext, transport.DialTLSContext = dial, dial
	transport.DisableCompression = true
	transport.IdleConnTimeout = httpIdleTimeout
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 1
	transport.ReadBufferSize = max(httpBufferSize, config.MinReadBufferSize)
	transport.WriteBufferSize = httpBufferSize
	return transport
}

// readServerInfo asks for what the server says in its hello over TCP.
func (ch *httpConn) readServerInfo(ctx context.Context) error {
	info := ch.serverInfo
	return ch.QueryRow(ctx, `SELECT toUInt64(splitByChar('.', version())[1]), toUInt64(splitByChar('.', version())[2]),
		toUInt64(splitByChar('.', version())[3]), serverTimezone(), displayName()`).
		Scan(&info.MajorVersion, &info.MinorVersion, &info.ServerVersionPatch, &info.Timezone, &info.ServerDisplayName)
}

// acquire starts a query, which cancel ends.
func (ch *httpConn) acquire(cancel context.CancelFunc) error {
	if err := ch.lock(); err != nil {
		return err
	}
	ch.cancel = cancel
	return nil
}

// release ends a query. As over TCP, one that ends with an error closes the connection,
// except when OnError keeps it for an error of the server, or when nothing was sent.
func (ch *httpConn) release(err error) {
	if ch == nil { // the query is a part of another one
		return
	}
	ch.cancel = nil
	if _, unsent := errors.AsType[*misuseError](err); err != nil && !unsent {
		chErr, ok := errors.AsType[*ChError](err)
		if !ok || ch.config.OnError == nil || ch.config.OnError(ch, chErr) {
			ch.Close()
		}
	}
	ch.unlock()
}

// RawConn returns nil: the connection is that of an http.Transport.
func (ch *httpConn) RawConn() net.Conn { return nil }

// ServerInfo returns what the server said when the connection was made. Its Revision is that
// of the blocks, as the server doesn't tell its own over HTTP.
func (ch *httpConn) ServerInfo() *shared.ServerInfo { return ch.serverInfo }

func (ch *httpConn) Close() error {
	if ch.status == connStatusClosed {
		return nil
	}
	ch.status = connStatusClosed
	if ch.cancel != nil {
		ch.cancel()
	}
	ch.httpClient.config.http.CloseIdleConnections()
	return nil
}

func (ch *httpConn) Ping(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := ch.acquire(cancel); err != nil {
		return err
	}
	err := ch.httpClient.Ping(ctx)
	ch.release(err)
	return err
}
