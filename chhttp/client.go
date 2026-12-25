// Package chhttp is a client for the HTTP interface of ClickHouse, for servers that can't
// be reached over TCP. It reads the same columns as the package chconn, which is the one
// to use where the port of the TCP protocol can be reached.
package chhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/internal/rowshook"
)

// revision is the version of the protocol that blocks are laid out by. It is the last
// one that every server lays them out the same for: a response doesn't tell the version
// of its server, and the next requests can go to another one.
const revision = helper.DbmsMinRevisionWithStringSizeStream - 1

// idleTimeout is shorter than the time a server keeps an idle connection, 10 seconds
// or more, so that a query is not sent on one that it is closing.
const idleTimeout = 5 * time.Second

// ErrClosed is the error of a query on a closed Client.
var ErrClosed = errors.New("chhttp: the client is closed")

// Client sends queries over HTTP. It is safe for concurrent use, and keeps its connections
// open for the next queries.
//
// The parameters and the settings of a query are in its address, which servers and proxies
// may write to their logs, and so is the query of an Insert, but not its data. Other queries
// and the password of the Client are not.
//
// The queries don't share a session, so a temporary table or a SET is gone after its query.
type Client struct {
	config  Config
	url     *url.URL
	http    *http.Client
	closed  atomic.Bool
	writers sync.Pool // the bodyWriters of inserts, as their buffers are large
}

var _ chconn.Querier = (*Client)(nil)

// New returns a Client for an address, as ParseConfig reads it. It doesn't connect: Ping
// tells whether the server can be reached.
func New(dsn string) (*Client, error) {
	config, err := ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return NewWithConfig(config)
}

// NewWithConfig returns a Client for config.
func NewWithConfig(config *Config) (*Client, error) {
	u, err := config.address()
	if err != nil {
		return nil, err
	}
	if err := checkSettings(config.Settings); err != nil {
		return nil, err
	}
	switch config.Compress {
	case chconn.CompressNone, chconn.CompressChecksum, chconn.CompressLZ4, chconn.CompressZSTD:
	default:
		return nil, fmt.Errorf("chhttp: unknown compression method %#x", byte(config.Compress))
	}
	c := &Client{config: *config, url: u}
	c.config.Settings = slices.Clone(config.Settings)
	if config.HTTPClient != nil {
		client := *config.HTTPClient
		c.http = &client
	} else {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.DisableCompression = true
		transport.IdleConnTimeout = idleTimeout
		transport.MaxIdleConns = 0
		transport.MaxIdleConnsPerHost = 64
		transport.ReadBufferSize = bufferSize
		transport.WriteBufferSize = bufferSize
		c.http = &http.Client{Transport: transport}
	}
	// Another host would get the password.
	c.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return c, nil
}

// Close closes the idle connections. It doesn't stop the queries that are running, and
// no new one can start.
func (c *Client) Close() {
	c.closed.Store(true)
	if c.config.HTTPClient == nil {
		c.http.CloseIdleConnections()
	}
}

// Ping checks that the server can be reached. It doesn't check the user.
func (c *Client) Ping(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url.JoinPath("ping").String(), http.NoBody)
	if err != nil {
		return requestError(err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return requestError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorText))
	if err != nil && resp.StatusCode == http.StatusOK {
		return requestError(err)
	}
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "Ok." {
		return responseError(resp.StatusCode, body)
	}
	return nil
}

// Exec runs a query and ignores its result.
func (c *Client) Exec(ctx context.Context, query string) error {
	return c.ExecWithOption(ctx, query, nil)
}

// ExecWithOption is Exec with options.
func (c *Client) ExecWithOption(ctx context.Context, query string, options *chconn.QueryOptions) error {
	s := c.selectStmt(ctx, query, options, nil, true)
	for s.Next() {
	}
	return s.err
}

// Select runs a query and reads its result into columns, or into new ones for its types
// when there are none. The first block is read before it returns.
//
// A result without rows has no blocks, so new columns are not made for it.
func (c *Client) Select(ctx context.Context, query string, columns ...column.ColumnCore) (chconn.SelectStmt, error) {
	return c.SelectWithOption(ctx, query, nil, columns...)
}

// SelectWithOption is Select with options.
//
// OnProgress is called once, when the result starts. The server sends no profile over
// HTTP, so OnProfile and OnProfileEvent are errors.
func (c *Client) SelectWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, columns ...column.ColumnCore,
) (chconn.SelectStmt, error) {
	s := c.selectStmt(ctx, query, options, columns, false)
	return s, s.err
}

// Query runs a query and returns its rows. Rows are never nil, and Rows.Conn is.
func (c *Client) Query(ctx context.Context, query string, args ...chconn.Parameter) (chconn.Rows, error) {
	return c.QueryWithOption(ctx, query, nil, args...)
}

// QueryWithOption is Query with options.
func (c *Client) QueryWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, args ...chconn.Parameter,
) (chconn.Rows, error) {
	s := c.selectStmt(ctx, query, withArgs(options, args), nil, false)
	return s.Rows(), s.err
}

// QueryRow runs a query and returns its first row. Its Scan returns the error of the query,
// or chconn.ErrNoRows.
func (c *Client) QueryRow(ctx context.Context, query string, args ...chconn.Parameter) chconn.Row {
	return c.QueryRowWithOption(ctx, query, nil, args...)
}

// QueryRowWithOption is QueryRow with options.
func (c *Client) QueryRowWithOption(
	ctx context.Context, query string, options *chconn.QueryOptions, args ...chconn.Parameter,
) chconn.Row {
	return rowshook.NewRow(c.selectStmt(ctx, query, withArgs(options, args), nil, false)).(chconn.Row)
}

func withArgs(options *chconn.QueryOptions, args []chconn.Parameter) *chconn.QueryOptions {
	var o chconn.QueryOptions
	if options != nil {
		o = *options
	}
	if len(args) > 0 {
		o.Parameters = chconn.NewParameters(args...)
	}
	return &o
}

// send sends a query as the body of a request, and returns the response when it is not an
// error.
func (c *Client) send(ctx context.Context, query string, options *chconn.QueryOptions) (*http.Response, error) {
	if options == nil {
		options = &chconn.QueryOptions{}
	}
	req, err := c.request(ctx, query, nil, options)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	if options.OnProgress != nil {
		options.OnProgress(progress(resp))
	}
	return resp, nil
}

// request returns a request whose body is a query, or the data for it.
func (c *Client) request(
	ctx context.Context, query string, data io.Reader, options *chconn.QueryOptions,
) (*http.Request, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if options.OnProfile != nil || options.OnProfileEvent != nil {
		return nil, errors.New("chhttp: the server sends no profile over HTTP: OnProfile and OnProfileEvent can't be set")
	}
	u := *c.url
	params, err := c.params(query, options)
	if err != nil {
		return nil, err
	}
	body := data
	if data == nil {
		body = strings.NewReader(query)
	} else {
		params.Set("query", query)
	}
	if c.config.Compress != chconn.CompressNone {
		params.Set("compress", "1")
		if data != nil {
			params.Set("decompress", "1")
		}
	}
	u.RawQuery = params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, requestError(err)
	}
	c.authorize(req)
	return req, nil
}

// do returns the response to req when it is not an error.
func (c *Client) do(req *http.Request) (*http.Response, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, requestError(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorText)) // what came of it says enough
		if c.config.Compress != chconn.CompressNone {
			// An error that comes while the query runs is compressed, after what there was of the result.
			text, _ := io.ReadAll(io.LimitReader(readerwriter.NewCompressReader(bytes.NewReader(body)), 8*maxErrorText))
			if serverError(text) != nil {
				body = text
			} else if at := errorStart.FindAllIndex(text, -1); at != nil {
				body = text[at[len(at)-1][0]:]
			}
		}
		return nil, responseError(resp.StatusCode, body)
	}
	return resp, nil
}

// isHeaderValue reports whether a header can have s: it loses the spaces around it, and has
// no control characters.
func isHeaderValue(s string) bool {
	return strings.TrimSpace(s) == s && !strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == 0x7f })
}

func (c *Client) authorize(req *http.Request) {
	req.Header.Set("User-Agent", "chconn")
	user := c.config.User
	if user == "" {
		user = "default"
	}
	if !isHeaderValue(user) || !isHeaderValue(c.config.Password) {
		req.SetBasicAuth(user, c.config.Password)
		return
	}
	req.Header.Set("X-ClickHouse-User", user)
	if c.config.Password != "" {
		req.Header.Set("X-ClickHouse-Key", c.config.Password)
	}
}

// params returns the parameters of the address of a query.
func (c *Client) params(query string, options *chconn.QueryOptions) (url.Values, error) {
	if err := checkSettings(options.Settings); err != nil {
		return nil, err
	}
	params := url.Values{
		"default_format":          {"Native"},
		"client_protocol_version": {fmt.Sprint(revision)},
	}
	for _, settings := range []chconn.Settings{c.config.Settings, options.Settings} {
		for _, s := range settings {
			params.Set(s.Name, s.Value)
		}
	}
	if c.config.Database != "" {
		params.Set("database", c.config.Database)
	}
	if options.QueryID != "" {
		params.Set("query_id", options.QueryID)
	}
	if options.Parameters != nil {
		for _, p := range options.Parameters.Params() {
			params.Set("param_"+p.Name, helper.ParameterText(query, p.Name, unquote(p.Value)))
		}
	}
	return params, nil
}

// checkSettings refuses the names that the server doesn't read as settings.
func checkSettings(settings chconn.Settings) error {
	for _, s := range settings {
		switch s.Name {
		case "", "user", "password", "query", "database", "query_id", "compress", "decompress", "default_format",
			"client_protocol_version", "quota_key", "session_id", "session_timeout", "session_check", "role":
			return fmt.Errorf("chhttp: %q is not a setting", s.Name)
		}
		if strings.HasPrefix(s.Name, "param_") {
			return fmt.Errorf("chhttp: %q is not a setting: use Parameters", s.Name)
		}
	}
	return nil
}

// unquote returns the text of a parameter, which TCP sends as a string in quotes.
func unquote(s string) string {
	if len(s) < 2 || s[0] != '\'' || s[len(s)-1] != '\'' {
		return s
	}
	s = s[1 : len(s)-1]
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 == len(s) {
			b.WriteByte(s[i])
			continue
		}
		i++
		if s[i] == 'x' && i+2 < len(s) {
			if char, err := strconv.ParseUint(s[i+1:i+3], 16, 8); err == nil {
				b.WriteByte(byte(char))
				i += 2
				continue
			}
		}
		b.WriteByte(helper.Unescape(s[i]))
	}
	return b.String()
}

// progress returns what the server had done when the response started.
func progress(resp *http.Response) *chconn.Progress {
	var summary struct {
		ReadRows     uint64 `json:"read_rows,string"`
		ReadBytes    uint64 `json:"read_bytes,string"`
		TotalRows    uint64 `json:"total_rows_to_read,string"`
		WrittenRows  uint64 `json:"written_rows,string"`
		WrittenBytes uint64 `json:"written_bytes,string"`
		ElapsedNS    uint64 `json:"elapsed_ns,string"`
	}
	//nolint:errcheck // it stays empty when a proxy took the header away
	json.Unmarshal([]byte(resp.Header.Get("X-ClickHouse-Summary")), &summary)
	return &chconn.Progress{
		ReadRows:     summary.ReadRows,
		ReadBytes:    summary.ReadBytes,
		TotalRows:    summary.TotalRows,
		WriterRows:   summary.WrittenRows,
		WrittenBytes: summary.WrittenBytes,
		ElapsedNS:    summary.ElapsedNS,
	}
}
