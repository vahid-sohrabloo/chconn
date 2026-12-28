// Package httphook lets the package chhttp use the HTTP client of the package chconn,
// without an exported function for it.
package httphook

import (
	"errors"
	"net/http"
	"net/url"
	"time"
)

const (
	// BufferSize is the size of the buffers of a connection.
	BufferSize = 32 << 10
	// idleTimeout is shorter than the time a server keeps an idle connection, 10 seconds
	// or more, so that a query is not sent on one that it is closing.
	idleTimeout = 5 * time.Second
)

// ErrClosed is the error of a query on a closed client.
var ErrClosed = errors.New("chhttp: the client is closed")

// Config is how a client reaches the server.
type Config struct {
	Name           string // that errors start with
	URL            *url.URL
	Database       string
	User, Password string
	QuotaKey       string
	UserAgent      string
	Compress       byte
	Settings       map[string]string // of every query
	HTTP           *http.Client
	Shared         bool // HTTP is not only for this client
	// StatusError returns the error for an answer that is not from ClickHouse.
	StatusError func(status int, body string) error
}

// New is set by the package chconn. It returns a client with the methods of chhttp.Client.
var New func(config *Config) (any, error)

// Transport returns a transport for the requests of a client.
func Transport() *http.Transport {
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second}
	if t, ok := http.DefaultTransport.(*http.Transport); ok { // which a program can replace
		transport = t.Clone()
	}
	transport.DisableCompression = true
	transport.IdleConnTimeout = idleTimeout
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 64
	transport.ReadBufferSize = BufferSize
	transport.WriteBufferSize = BufferSize
	return transport
}
