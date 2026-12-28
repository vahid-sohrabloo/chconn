// Package chhttp is a client for the HTTP interface of ClickHouse.
//
// Deprecated: use [chconn.Connect] or chpool.New with the same address, such as
// http://host:8123. They have the same methods, and more.
package chhttp

import (
	"context"
	"net/http"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/httphook"
)

// ErrClosed is the error of a query on a closed Client.
var ErrClosed = httphook.ErrClosed

// StatusError is an answer that is not from ClickHouse, such as the page of a proxy.
//
// Deprecated: [chconn.Conn] returns a [chconn.HTTPStatusError].
type StatusError struct {
	StatusCode int
	// Body is the start of the answer.
	Body string
}

func (e *StatusError) Error() string {
	return "ch" + (*chconn.HTTPStatusError)(e).Error()
}

// client is that of the package chconn.
type client interface {
	chconn.Querier
	ExecWithOption(ctx context.Context, query string, options *chconn.QueryOptions) error
	SelectWithOption(
		ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore,
	) (chconn.SelectStmt, error)
	QueryRowWithOption(ctx context.Context, query string, options *chconn.QueryOptions, args ...chconn.Parameter) chconn.Row
	InsertWithOption(ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore) error
	InsertStreamWithOption(ctx context.Context, query string, options *chconn.QueryOptions) (chconn.InsertStmt, error)
	Ping(ctx context.Context) error
	Close()
}

// Client sends queries over HTTP. It is safe for concurrent use, and keeps its connections
// open for the next queries.
//
// The parameters and the settings of a query are in its address, which servers and proxies
// may write to their logs, and so is the query of an Insert, but not its data. Other queries
// and the password of the Client are not.
//
// The queries don't share a session, so a temporary table or a SET is gone after its query.
//
// Deprecated: use [chconn.Conn], or chpool.Pool for concurrent use.
type Client struct {
	c client
}

var _ chconn.Querier = (*Client)(nil)

// New returns a Client for an address such as those of ParseConfig. It doesn't connect: Ping
// tells whether the server can be reached.
//
// Deprecated: use [chconn.Connect] or chpool.New.
func New(dsn string) (*Client, error) {
	config, err := ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return NewWithConfig(config)
}

// NewWithConfig returns a Client for config.
//
// Deprecated: use [chconn.ConnectConfig] or chpool.NewWithConfig.
func NewWithConfig(config *Config) (*Client, error) {
	u, err := config.address()
	if err != nil {
		return nil, err
	}
	hook := &httphook.Config{
		Name:      "chhttp",
		URL:       u,
		Database:  config.Database,
		User:      config.User,
		Password:  config.Password,
		UserAgent: "chconn",
		Compress:  byte(config.Compress),
		Settings:  make(map[string]string, len(config.Settings)),
		HTTP:      config.HTTPClient,
		Shared:    config.HTTPClient != nil,
		StatusError: func(status int, body string) error {
			return &StatusError{StatusCode: status, Body: body}
		},
	}
	for _, s := range config.Settings {
		hook.Settings[s.Name] = s.Value
	}
	if hook.HTTP == nil {
		hook.HTTP = &http.Client{Transport: httphook.Transport()}
	}
	c, err := httphook.New(hook)
	if err != nil {
		return nil, err
	}
	return &Client{c: c.(client)}, nil
}

// Close closes the idle connections. It doesn't stop the queries that are running, and
// no new one can start.
func (c *Client) Close() { c.c.Close() }

// Ping checks that the server can be reached. It doesn't check the user.
func (c *Client) Ping(ctx context.Context) error { return c.c.Ping(ctx) }

// Exec runs a query and ignores its result.
func (c *Client) Exec(ctx context.Context, query string) error {
	return c.c.ExecWithOption(ctx, query, nil)
}

// ExecWithOption is Exec with options.
func (c *Client) ExecWithOption(ctx context.Context, query string, options *chconn.QueryOptions) error {
	return c.c.ExecWithOption(ctx, query, options)
}

// Select runs a query and reads its result into columns, or into new ones for its types
// when there are none. The first block is read before it returns.
//
// A result without rows has no blocks, so new columns are not made for it.
func (c *Client) Select(ctx context.Context, query string, columns ...column.ColumnCore) (chconn.SelectStmt, error) {
	return c.c.SelectWithOption(ctx, query, nil, columns...)
}

// SelectWithOption is Select with options.
//
// OnProgress is called once, when the result starts. The server sends no profile over
// HTTP, so OnProfile and OnProfileEvent are errors.
func (c *Client) SelectWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore,
) (chconn.SelectStmt, error) {
	return c.c.SelectWithOption(ctx, query, options, columns...)
}

// Query runs a query and returns its rows. Rows are never nil, and Rows.Conn is.
func (c *Client) Query(ctx context.Context, query string, args ...chconn.Parameter) (chconn.Rows, error) {
	return c.c.QueryWithOption(ctx, query, nil, args...)
}

// QueryWithOption is Query with options.
func (c *Client) QueryWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, args ...chconn.Parameter,
) (chconn.Rows, error) {
	return c.c.QueryWithOption(ctx, query, options, args...)
}

// QueryRow runs a query and returns its first row. Its Scan returns the error of the query,
// or chconn.ErrNoRows.
func (c *Client) QueryRow(ctx context.Context, query string, args ...chconn.Parameter) chconn.Row {
	return c.c.QueryRowWithOption(ctx, query, nil, args...)
}

// QueryRowWithOption is QueryRow with options.
func (c *Client) QueryRowWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, args ...chconn.Parameter,
) chconn.Row {
	return c.c.QueryRowWithOption(ctx, query, options, args...)
}

// Insert inserts the columns as one block, and resets them when it succeeds. The query is
// as over TCP, such as INSERT INTO t (a, b) VALUES.
//
// The server is asked for the columns of the table first, so an insert is two requests.
func (c *Client) Insert(ctx context.Context, query string, columns ...column.ColumnCore) error {
	return c.c.InsertWithOption(ctx, query, nil, columns...)
}

// InsertWithOption is Insert with options.
func (c *Client) InsertWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore,
) error {
	return c.c.InsertWithOption(ctx, query, options, columns...)
}

// InsertStream starts an insert of many blocks. The blocks are sent as they are written,
// and the server can store some of them before the insert ends or fails.
func (c *Client) InsertStream(ctx context.Context, query string) (chconn.InsertStmt, error) {
	return c.c.InsertStreamWithOption(ctx, query, nil)
}

// InsertStreamWithOption is InsertStream with options. OnProgress is called once, at the end,
// when there were rows.
func (c *Client) InsertStreamWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions,
) (chconn.InsertStmt, error) {
	return c.c.InsertStreamWithOption(ctx, query, options)
}
