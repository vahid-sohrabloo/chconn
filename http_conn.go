package chconn

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3/internal/httphook"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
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
	address := &url.URL{Scheme: schemeHTTP, Host: host.address, Path: "/"}
	if host.TLSConfig != nil {
		address.Scheme = schemeHTTPS
	}
	if path := strings.Trim(config.HTTPPath, "/"); path != "" {
		address.Path = "/" + path + "/"
	}
	client, err := newHTTPClient(&httphook.Config{
		Name:      "http",
		URL:       address,
		Database:  config.Database,
		User:      config.User,
		Password:  config.Password,
		QuotaKey:  config.QuotaKey,
		UserAgent: config.ClientName,
		Compress:  byte(config.Compress),
		Settings:  config.RuntimeParams,
		HTTP:      &http.Client{Transport: httpTransport(config, host)},
		StatusError: func(status int, body string) error {
			return &HTTPStatusError{StatusCode: status, Body: body}
		},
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
	if config.ValidateConnect != nil {
		if err := config.ValidateConnect(ctx, c); err != nil {
			c.Close()
			return nil, &connectError{config: config, msg: "ValidateConnect error", err: err}
		}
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
	transport := httphook.Transport()
	transport.Proxy = nil // DialFunc says how the server is reached
	transport.DialContext, transport.DialTLSContext = dial, dial
	transport.MaxIdleConnsPerHost = 1
	transport.ReadBufferSize = max(transport.ReadBufferSize, config.MinReadBufferSize)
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
	if ch == nil {
		return nil
	}
	if err := ch.lock(); err != nil {
		return err
	}
	ch.cancel = cancel
	return nil
}

// release ends a query. As over TCP, one that ends with an error closes the connection,
// except when OnError keeps it for an error of the server.
func (ch *httpConn) release(err error) {
	if ch == nil {
		return
	}
	ch.cancel = nil
	if err != nil {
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
	ch.httpClient.Close()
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
