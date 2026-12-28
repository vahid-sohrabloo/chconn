package chconn

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/httphook"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// httpRevision is the version of the protocol that blocks are laid out by. It is the last
// one that every server lays them out the same for: a response doesn't tell the version
// of its server, and the next requests can go to another one.
const httpRevision = helper.DbmsMinRevisionWithStringSizeStream - 1

const databaseParam = "database"

// httpClient sends queries over HTTP. It is that of an httpConn, or of a chhttp.Client,
// which is safe for concurrent use.
type httpClient struct {
	config  httphook.Config
	conn    *httpConn // nil for a chhttp.Client
	closed  atomic.Bool
	writers sync.Pool // the bodyWriters of inserts, as their buffers are large
}

func init() { //nolint:gochecknoinits // the package chhttp can't use what is not exported
	httphook.New = func(config *httphook.Config) (any, error) { return newHTTPClient(config) }
}

func newHTTPClient(config *httphook.Config) (*httpClient, error) {
	c := &httpClient{config: *config}
	c.config.Settings = maps.Clone(config.Settings)
	for name := range c.config.Settings {
		if err := c.checkSetting(name); err != nil {
			return nil, err
		}
	}
	switch CompressMethod(config.Compress) {
	case CompressNone, CompressChecksum, CompressLZ4, CompressZSTD:
	default:
		return nil, c.errorf("unknown compression method %#x", config.Compress)
	}
	client := *config.HTTP
	// Another host would get the password.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.config.HTTP = &client
	return c, nil
}

func (c *httpClient) errorf(format string, args ...any) error {
	return fmt.Errorf(c.config.Name+": "+format, args...)
}

// misuseError is an error of a query that was not sent, so its connection is as before.
type misuseError struct{ error }

func (e *misuseError) Unwrap() error { return e.error }

func (c *httpClient) misuse(format string, args ...any) error {
	return &misuseError{c.errorf(format, args...)}
}

// Close closes the idle connections. It doesn't stop the queries that are running, and
// no new one can start.
func (c *httpClient) Close() {
	c.closed.Store(true)
	if !c.config.Shared {
		c.config.HTTP.CloseIdleConnections()
	}
}

// Ping checks that the server can be reached. It doesn't check the user.
func (c *httpClient) Ping(ctx context.Context) error {
	if c.closed.Load() {
		return httphook.ErrClosed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.config.URL.JoinPath("ping").String(), http.NoBody) //nolint:gosec // as in do
	if err != nil {
		return c.requestError(err)
	}
	resp, err := c.config.HTTP.Do(req) //nolint:gosec // as in do
	if err != nil {
		return c.requestError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorText))
	if err != nil && resp.StatusCode == http.StatusOK {
		return c.requestError(err)
	}
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "Ok." {
		return c.responseError(resp.StatusCode, body)
	}
	return nil
}

// Exec runs a query and ignores its result.
func (c *httpClient) Exec(ctx context.Context, query string) error {
	return c.ExecWithOption(ctx, query, nil)
}

// ExecWithOption is Exec with options.
func (c *httpClient) ExecWithOption(ctx context.Context, query string, options *QueryOptions) error {
	s := c.selectStmt(ctx, query, options, nil, true)
	for s.Next() {
	}
	if s.err == nil && s.foreign && inserts(query) { // an insert has no result
		return c.errorf("the insert was answered with %q", bytes.TrimSpace(s.body.tail))
	}
	return s.err
}

// Select runs a query and reads its result into columns, or into new ones for its types
// when there are none. The first block is read before it returns.
//
// A result without rows has no blocks, so new columns are not made for it.
func (c *httpClient) Select(ctx context.Context, query string, columns ...column.ColumnCore) (SelectStmt, error) {
	return c.SelectWithOption(ctx, query, nil, columns...)
}

// SelectWithOption is Select with options.
//
// OnProgress is called once, when the result starts. The server sends no profile over
// HTTP, so OnProfile and OnProfileEvent are errors.
func (c *httpClient) SelectWithOption(
	ctx context.Context, query string, options *QueryOptions, columns ...column.ColumnCore,
) (SelectStmt, error) {
	s := c.selectStmt(ctx, query, options, columns, false)
	return s, s.err
}

// Query runs a query and returns its rows. Rows are never nil.
func (c *httpClient) Query(ctx context.Context, query string, args ...Parameter) (Rows, error) {
	return c.QueryWithOption(ctx, query, nil, args...)
}

// QueryWithOption is Query with options.
func (c *httpClient) QueryWithOption(
	ctx context.Context, query string, options *QueryOptions, args ...Parameter,
) (Rows, error) {
	s := c.selectStmt(ctx, query, withArgs(options, args), nil, false)
	return s.rows(), s.err
}

// QueryRow runs a query and returns its first row. Its Scan returns the error of the query,
// or ErrNoRows.
func (c *httpClient) QueryRow(ctx context.Context, query string, args ...Parameter) Row {
	return c.QueryRowWithOption(ctx, query, nil, args...)
}

// QueryRowWithOption is QueryRow with options.
func (c *httpClient) QueryRowWithOption(
	ctx context.Context, query string, options *QueryOptions, args ...Parameter,
) Row {
	return (*connRow)(c.selectStmt(ctx, query, withArgs(options, args), nil, false).rows())
}

func withArgs(options *QueryOptions, args []Parameter) *QueryOptions {
	var o QueryOptions
	if options != nil {
		o = *options
	}
	if len(args) > 0 {
		o.Parameters = NewParameters(args...)
	}
	return &o
}

// send sends a query as the body of a request, and returns the response when it is not an
// error.
func (c *httpClient) send(ctx context.Context, query string, options *QueryOptions) (*http.Response, error) {
	if options == nil {
		options = &QueryOptions{}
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
func (c *httpClient) request(
	ctx context.Context, query string, data io.Reader, options *QueryOptions,
) (*http.Request, error) {
	if c.closed.Load() {
		return nil, httphook.ErrClosed
	}
	if options.OnProfile != nil || options.OnProfileEvent != nil {
		return nil, c.misuse("the server sends no profile over HTTP: OnProfile and OnProfileEvent can't be set")
	}
	u := *c.config.URL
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
	if c.config.Compress != byte(CompressNone) {
		params.Set("compress", "1")
		if data != nil {
			params.Set("decompress", "1")
		}
	}
	u.RawQuery = params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, c.requestError(err)
	}
	c.authorize(req)
	return req, nil
}

// do returns the response to req when it is not an error.
func (c *httpClient) do(req *http.Request) (*http.Response, error) {
	resp, err := c.config.HTTP.Do(req) //nolint:gosec // the address is that of the config
	if err != nil {
		return nil, c.requestError(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorText)) // what came of it says enough
		if c.config.Compress != byte(CompressNone) {
			// An error that comes while the query runs is compressed, after what there was of the result.
			text, _ := io.ReadAll(io.LimitReader(readerwriter.NewCompressReader(bytes.NewReader(body)), 8*maxErrorText))
			if serverError(text) != nil {
				body = text
			} else if at := errorStart.FindAllIndex(text, -1); at != nil {
				body = text[at[len(at)-1][0]:]
			}
		}
		return nil, c.responseError(resp.StatusCode, body)
	}
	if resp.ProtoMajor == 1 && resp.ContentLength < 0 && len(resp.TransferEncoding) == 0 {
		resp.Body.Close()
		return nil, c.errorf("the answer has no length and is not chunked, so it can be cut without a sign of it")
	}
	return resp, nil
}

// isHeaderValue reports whether a header can have s: it loses the spaces around it, and has
// no control characters.
func isHeaderValue(s string) bool {
	return strings.TrimSpace(s) == s && !strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == 0x7f })
}

func (c *httpClient) authorize(req *http.Request) {
	req.Header.Set("User-Agent", c.config.UserAgent)
	if c.config.QuotaKey != "" {
		req.Header.Set("X-ClickHouse-Quota", c.config.QuotaKey)
	}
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
func (c *httpClient) params(query string, options *QueryOptions) (url.Values, error) {
	params := url.Values{
		"default_format":          {"Native"},
		"client_protocol_version": {fmt.Sprint(httpRevision)},
	}
	for name, value := range c.config.Settings {
		params.Set(name, value)
	}
	for _, s := range options.Settings {
		if err := c.checkSetting(s.Name); err != nil {
			return nil, err
		}
		params.Set(s.Name, s.Value)
	}
	if c.config.Database != "" {
		params.Set(databaseParam, c.config.Database)
	}
	if options.QueryID != "" {
		params.Set("query_id", options.QueryID)
	}
	if options.Parameters != nil {
		for _, p := range options.Parameters.Params() {
			params.Set("param_"+p.Name, helper.ParameterText(query, p.Name, unquoteParameter(p.Value)))
		}
	}
	return params, nil
}

// checkSetting refuses the names that the server doesn't read as settings.
func (c *httpClient) checkSetting(name string) error {
	switch name {
	case "", "user", "password", "query", databaseParam, "query_id", "compress", "decompress", "default_format",
		"client_protocol_version", "quota_key", "session_id", "session_timeout", "session_check", "role":
		return c.misuse("%q is not a setting", name)
	}
	if strings.HasPrefix(name, "param_") {
		return c.misuse("%q is not a setting: use Parameters", name)
	}
	return nil
}

// unquoteParameter returns the text of a parameter, which TCP sends as a string in quotes.
func unquoteParameter(s string) string {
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
func progress(resp *http.Response) *Progress {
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
	return &Progress{
		ReadRows:     summary.ReadRows,
		ReadBytes:    summary.ReadBytes,
		TotalRows:    summary.TotalRows,
		WriterRows:   summary.WrittenRows,
		WrittenBytes: summary.WrittenBytes,
		ElapsedNS:    summary.ElapsedNS,
	}
}
