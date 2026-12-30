package chconn

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/column"
)

// The tests that are the same over HTTP: testAddress gives them the other address.
func TestOverHTTP(t *testing.T) {
	tests := map[string]func(*testing.T){
		"TestAppendRefusedRow":                         TestAppendRefusedRow,
		"TestStringParameterText":                      TestStringParameterText,
		"TestConnect":                                  TestConnect,
		"TestEndOfStream":                              TestEndOfStream,
		"TestException":                                TestException,
		"TestPing":                                     TestPing,
		"TestCompressInsert":                           TestCompressInsert,
		"TestInsertIntoSelect":                         TestInsertIntoSelect,
		"TestInsertEmptyColumns":                       TestInsertEmptyColumns,
		"TestInsertCancelBeforeFlush":                  TestInsertCancelBeforeFlush,
		"TestRuntimeParams":                            TestRuntimeParams,
		"TestValidateConnect":                          TestValidateConnect,
		"TestExecReturnBlock":                          TestExecReturnBlock,
		"TestSelectParameters":                         TestSelectParameters,
		"TestQueryIterScalar":                          TestQueryIterScalar,
		"TestQueryIterStruct":                          TestQueryIterStruct,
		"TestQueryIterBreak":                           TestQueryIterBreak,
		"TestQueryIterWith":                            TestQueryIterWith,
		"TestQueryAll":                                 TestQueryAll,
		"TestQueryAllStruct":                           TestQueryAllStruct,
		"TestQueryAllWithParams":                       TestQueryAllWithParams,
		"TestQueryOne":                                 TestQueryOne,
		"TestQueryOneNotFound":                         TestQueryOneNotFound,
		"TestQueryExactlyOne":                          TestQueryExactlyOne,
		"TestQueryExactlyOneNotFound":                  TestQueryExactlyOneNotFound,
		"TestQueryExactlyOneTooMany":                   TestQueryExactlyOneTooMany,
		"TestRowScanner":                               TestRowScanner,
		"TestRowScannerErrorIsFatalToRows":             TestRowScannerErrorIsFatalToRows,
		"TestForEachRow":                               TestForEachRow,
		"TestForEachRowScanError":                      TestForEachRowScanError,
		"TestForEachRowAbort":                          TestForEachRowAbort,
		"TestCollectRows":                              TestCollectRows,
		"TestCollectOneRow":                            TestCollectOneRow,
		"TestCollectOneRowNotFound":                    TestCollectOneRowNotFound,
		"TestCollectOneRowIgnoresExtraRows":            TestCollectOneRowIgnoresExtraRows,
		"TestCollectExactlyOneRow":                     TestCollectExactlyOneRow,
		"TestCollectExactlyOneRowNotFound":             TestCollectExactlyOneRowNotFound,
		"TestCollectExactlyOneRowExtraRows":            TestCollectExactlyOneRowExtraRows,
		"TestRowTo":                                    TestRowTo,
		"TestRowToAddrOf":                              TestRowToAddrOf,
		"TestRowToMap":                                 TestRowToMap,
		"TestRowToStructByPos":                         TestRowToStructByPos,
		"TestRowToStructByPosIgnoredField":             TestRowToStructByPosIgnoredField,
		"TestRowToStructByPosEmbeddedStruct":           TestRowToStructByPosEmbeddedStruct,
		"TestRowToStructByPosMultipleEmbeddedStruct":   TestRowToStructByPosMultipleEmbeddedStruct,
		"TestRowToStructByPosEmbeddedUnexportedStruct": TestRowToStructByPosEmbeddedUnexportedStruct,
		"TestRowToStructByPosEmbeddedPointerToStruct":  TestRowToStructByPosEmbeddedPointerToStruct,
		"TestRowToAddrOfStructPos":                     TestRowToAddrOfStructPos,
		"TestRowToStructByName":                        TestRowToStructByName,
		"TestRowToStructByNameEmbeddedStruct":          TestRowToStructByNameEmbeddedStruct,
		"TestRowToStructByNameLax":                     TestRowToStructByNameLax,
		"TestRowToStructByNameLaxEmbeddedStruct":       TestRowToStructByNameLaxEmbeddedStruct,
		"TestRowToAutoStruct":                          TestRowToAutoStruct,
		"TestRowToAutoMap":                             TestRowToAutoMap,
		"TestRowToByPos":                               TestRowToByPos,
		"TestRowToLax":                                 TestRowToLax,
		"TestScanNullRows":                             TestScanNullRows,
		"TestScanNilPointer":                           TestScanNilPointer,
		"TestSelectStmtIter":                           TestSelectStmtIter,
		"TestSelectStmtRowIter":                        TestSelectStmtRowIter,
		"TestSelectStmtRowIterBreak":                   TestSelectStmtRowIterBreak,
	}
	for _, name := range slices.Sorted(maps.Keys(tests)) {
		t.Run(name, tests[name])
	}
}

func TestHTTPAddress(t *testing.T) {
	type host struct {
		http, tls bool
		port      uint16
	}
	plain, secure, native := host{true, false, 8123}, host{true, true, 8443}, host{false, false, 9000}
	for address, want := range map[string][]host{
		"http://h":                            {plain},
		"http://h/db":                         {plain},
		"http://u:p@h:9999/?sslmode=disable":  {{true, false, 9999}},
		"http://h:8443":                       {{true, false, 8443}},
		"https://h":                           {secure},
		"https://h:443/db/":                   {{true, true, 443}},
		"https://h?sslmode=require":           {secure},
		"clickhouse://h:8123":                 {plain},
		"clickhouse://h:8123?sslmode=require": {{true, true, 8123}},
		"clickhouse://h:8443":                 {secure},
		"clickhouse://h:8443?sslmode=disable": {{true, false, 8443}},
		"clickhouse://h:9000":                 {native},
		"clickhouse://h":                      {native},
		"host=h port=8123":                    {plain},
		"host=h port=8443":                    {secure},
		"host=h":                              {native},
		"http://a:8123,b:8124":                {plain, {true, false, 8124}},
		"http://a,b":                          {plain, plain},
		"clickhouse://a:9000,b:8123,c:8443":   {native, plain, secure},
	} {
		config, err := ParseConfig(address)
		require.NoError(t, err, address)
		got := []host{{config.HTTP, config.TLSConfig != nil, config.Port}}
		for _, f := range config.Fallbacks {
			got = append(got, host{f.HTTP, f.TLSConfig != nil, f.Port})
		}
		require.Equal(t, want, got, address)
	}

	config, err := ParseConfig("https://us%40er:p%3Aw@h/my_db/?http_path=/click/house&max_threads=2&compress=zstd")
	require.NoError(t, err)
	require.Equal(t, []string{"us@er", "p:w", "my_db", "/click/house"},
		[]string{config.User, config.Password, config.Database, config.HTTPPath})
	require.Equal(t, map[string]string{"max_threads": "2"}, config.RuntimeParams)
	require.Equal(t, CompressZSTD, config.Compress)
	require.Equal(t, "h", config.TLSConfig.ServerName)
	require.False(t, config.TLSConfig.InsecureSkipVerify)

	for _, address := range []string{
		"http://u:secret@h/a/b", "http://u:secret@h?sslmode=require", "https://u:secret@h?sslmode=disable",
		"http://u:secret@h?compress=gzip", "http://h?password=secret&sslmode=require",
		"http://h:port?password=secret", "http://u:secret@h:port", "http://u:secret@h o",
	} {
		_, err := ParseConfig(address)
		require.Error(t, err, address)
		require.NotContains(t, err.Error(), "secret")
		require.NotContains(t, err.Error(), "clickhouse://")
	}
}

// The scheme says more than the environment.
func TestHTTPAddressEnvironment(t *testing.T) {
	t.Setenv("CHPORT", "9000")
	t.Setenv("CHSSLMODE", "disable")
	config, err := ParseConfig("https://h")
	require.NoError(t, err)
	require.Equal(t, uint16(8443), config.Port)
	require.NotNil(t, config.TLSConfig)

	t.Setenv("CHSSLMODE", "require")
	config, err = ParseConfig("http://h")
	require.NoError(t, err)
	require.Equal(t, uint16(8123), config.Port)
	require.Nil(t, config.TLSConfig)

	t.Setenv("CHPORT", "8123")
	t.Setenv("CHSSLMODE", "")
	config, err = ParseConfig("")
	require.NoError(t, err)
	require.True(t, config.HTTP)
}

// httpConfig returns the config of the server over HTTP, and counts its connections.
func httpConfig(t *testing.T) (config *Config, dials *atomic.Int32) {
	t.Helper()
	config, err := ParseConfig(os.Getenv("CHX_TEST_HTTP_CONN_STRING"))
	require.NoError(t, err)
	require.True(t, config.HTTP, "CHX_TEST_HTTP_CONN_STRING")
	dials = new(atomic.Int32)
	dial := config.DialFunc
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return dial(ctx, network, address)
	}
	return config, dials
}

func connectTo(t *testing.T, config *Config) Conn {
	t.Helper()
	conn, err := ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func requireQuery(t *testing.T, conn Conn) {
	t.Helper()
	var n uint8
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT 7").Scan(&n))
	require.Equal(t, uint8(7), n)
	require.False(t, conn.IsBusy())
	require.False(t, conn.IsClosed())
}

func TestHTTPConn(t *testing.T) {
	config, dials := httpConfig(t)
	config.RuntimeParams["max_block_size"] = "123"
	conn := connectTo(t, config)
	tcp, err := Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer tcp.Close()
	want := *tcp.ServerInfo()
	want.Revision, want.PasswordPatterns = httpRevision, nil
	require.Equal(t, &want, conn.ServerInfo())
	require.Nil(t, conn.RawConn())

	// One query at a time.
	n := column.New[uint64]()
	stmt, err := conn.Select(t.Context(), "SELECT number FROM numbers(1000)", n)
	require.NoError(t, err)
	require.True(t, stmt.Next())
	require.Equal(t, 123, stmt.RowsInBlock())
	require.True(t, conn.IsBusy())
	other, err := conn.Select(t.Context(), "SELECT 1")
	require.EqualError(t, err, "conn busy")
	other.Close()
	require.EqualError(t, conn.Exec(t.Context(), "SELECT 1"), "conn busy")
	require.EqualError(t, conn.QueryRow(t.Context(), "SELECT 1").Scan(nil), "conn busy")
	require.EqualError(t, conn.Insert(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES", n), "conn busy")
	require.EqualError(t, conn.Ping(t.Context()), "conn busy")
	require.True(t, conn.IsBusy())
	stmt.Close()
	require.NoError(t, stmt.Err())
	requireQuery(t, conn)

	require.NoError(t, conn.Ping(t.Context()))
	one := column.New[uint64]()
	one.Append(1)
	insert, err := conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	require.True(t, conn.IsBusy())
	require.NoError(t, insert.Write(t.Context(), one))
	require.NoError(t, insert.Flush(t.Context()))
	requireQuery(t, conn)
	rows, err := conn.Query(t.Context(), "SELECT number FROM numbers(3)")
	require.NoError(t, err)
	require.Equal(t, conn, rows.Conn())
	rows.Close()
	require.Equal(t, int32(1), dials.Load())

	// The connection is lost with a long result, but not the Conn.
	rows, err = conn.Query(t.Context(), "SELECT number FROM system.numbers")
	require.NoError(t, err)
	require.True(t, rows.Next())
	rows.Close()
	require.NoError(t, rows.Err())
	requireQuery(t, conn)

	// So it is with an insert that is left.
	insert, err = conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	require.NoError(t, insert.Write(t.Context(), one))
	insert.Close()
	requireQuery(t, conn)

	// Close ends the query that is running.
	stmt, err = conn.Select(t.Context(), "SELECT number FROM system.numbers", n)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	for stmt.Next() {
	}
	require.Error(t, stmt.Err())
	require.True(t, conn.IsClosed())
	require.EqualError(t, conn.Exec(t.Context(), "SELECT 1"), "conn closed")
	require.EqualError(t, conn.Ping(t.Context()), "conn closed")

	conn = connectTo(t, config)
	insert, err = conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.ErrorIs(t, insert.Write(t.Context(), one), context.Canceled)
	require.Error(t, insert.Flush(t.Context()))
}

func TestHTTPServerError(t *testing.T) {
	config, _ := httpConfig(t)
	conn := connectTo(t, config)
	var chErr *ChError
	require.ErrorAs(t, conn.Exec(t.Context(), "SELECT nope"), &chErr)
	require.True(t, conn.IsClosed()) // as over TCP

	var onError []error
	config.OnError = func(conn Conn, err error) bool {
		require.True(t, conn.IsBusy())
		onError = append(onError, err)
		return false
	}
	conn = connectTo(t, config)
	require.ErrorAs(t, conn.Exec(t.Context(), "SELECT nope"), &chErr)
	requireQuery(t, conn)
	require.ErrorAs(t, conn.Insert(t.Context(), "INSERT INTO no_such_table_http VALUES", column.New[uint8]()), &chErr)
	requireQuery(t, conn)
	// In the middle of a result.
	err := conn.ExecWithOption(t.Context(), "SELECT throwIf(number = 100000) FROM numbers(200000)",
		&QueryOptions{Settings: Settings{{Name: "max_block_size", Value: "1000"}}})
	require.ErrorAs(t, err, &chErr)
	requireQuery(t, conn)
	require.Len(t, onError, 3)
	require.Equal(t, error(chErr), onError[2])

	require.ErrorContains(t, conn.ExecWithOption(t.Context(), "SELECT 1", &QueryOptions{OnProfile: func(*Profile) {}}), "no profile over HTTP")
}

func TestHTTPConnectErrors(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"Authentication failed": func(c *Config) { c.User, c.Password = "nobody_http", "wrong secret" },
		"no_such_database":      func(c *Config) { c.Database = "no_such_database" },
		"no_such_setting":       func(c *Config) { c.RuntimeParams["no_such_setting"] = "1" },
		"is not a setting":      func(c *Config) { c.RuntimeParams["session_id"] = "1" },
		"ReaderFunc":            func(c *Config) { c.ReaderFunc = func(r io.Reader, _ Conn) io.Reader { return r } },
		"WriterFunc":            func(c *Config) { c.WriterFunc = func(w io.Writer) io.Writer { return w } },
		"AfterConnect error":    func(c *Config) { c.AfterConnect = func(context.Context, Conn) error { return errors.New("no") } },
		"ValidateConnect error": func(c *Config) { c.ValidateConnect = func(context.Context, Conn) error { return errors.New("no") } },
		"connection refused":    func(c *Config) { c.Port = 1 },
		"unknown compression":   func(c *Config) { c.Compress = 1 },
		"deadline exceeded": func(c *Config) {
			c.ConnectTimeout = time.Millisecond
			c.DialFunc = func(ctx context.Context, _, _ string) (net.Conn, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
		},
	} {
		config, _ := httpConfig(t)
		change(config)
		conn, err := ConnectConfig(t.Context(), config)
		require.ErrorContains(t, err, name)
		require.NotContains(t, err.Error(), "secret")
		require.Nil(t, conn)
	}

	config, _ := httpConfig(t)
	config.User, config.Password = "nobody_http", "wrong"
	_, err := ConnectConfig(t.Context(), config)
	var chErr *ChError
	require.ErrorAs(t, err, &chErr)
	require.Equal(t, ChErrorAuthenticationFailed, chErr.Code)
}

func TestHTTPFallback(t *testing.T) {
	config, _ := httpConfig(t)
	good := &FallbackConfig{Host: config.Host, Port: config.Port, HTTP: true}
	config.Port = 1
	config.Fallbacks = []*FallbackConfig{good}
	requireQuery(t, connectTo(t, config))

	// Over TCP first, then a server that ValidateConnect refuses.
	config.HTTP = false
	config.Fallbacks = []*FallbackConfig{good, good}
	var validated int
	config.ValidateConnect = func(_ context.Context, conn Conn) error {
		requireQuery(t, conn)
		validated++
		if validated == 1 {
			return errors.New("not this one")
		}
		return nil
	}
	requireQuery(t, connectTo(t, config))
	require.Equal(t, 2, validated)
}

// A server behind a path of a proxy, with a certificate and a name of its own.
func TestHTTPBehindProxy(t *testing.T) {
	direct, _ := httpConfig(t)
	proxy := proxyTo(t, direct)
	var last atomic.Pointer[http.Request]
	server := httptest.NewTLSServer(http.StripPrefix("/click/house", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		last.Store(r.Clone(context.Background()))
		proxy.ServeHTTP(w, r)
	})))
	defer server.Close()
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	require.NoError(t, err)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))

	parse := func(params string) *Config {
		config, err := ParseConfig("https://example.com:" + port + "/system?http_path=click/house&quota_key=q&client_name=me" + params)
		require.NoError(t, err)
		config.User, config.Password = direct.User, direct.Password
		config.LookupFunc = func(_ context.Context, host string) ([]string, error) {
			require.Equal(t, "example.com", host)
			return []string{"127.0.0.1"}, nil
		}
		return config
	}
	conn := connectTo(t, parse("&sslrootcert="+ca))
	require.NoError(t, conn.Ping(t.Context()))
	var database string
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT currentDatabase()").Scan(&database))
	require.Equal(t, "system", database)
	r := last.Load()
	require.Empty(t, r.URL.Path) // as written, without a slash at the end
	require.Equal(t, "example.com:"+port, r.Host)
	require.Equal(t, "example.com", r.TLS.ServerName)
	require.Equal(t, "q", r.Header.Get("X-ClickHouse-Quota"))
	require.Equal(t, "me", r.Header.Get("User-Agent"))
	require.False(t, strings.Contains(r.URL.RawQuery, "password"))

	// The server closes a connection that is idle.
	server.CloseClientConnections()
	time.Sleep(50 * time.Millisecond)
	requireQuery(t, conn)

	requireQuery(t, connectTo(t, parse("&sslmode=require&sslsni=0")))
	require.Empty(t, last.Load().TLS.ServerName)

	_, err = ConnectConfig(t.Context(), parse(""))
	require.ErrorContains(t, err, "certificate")

	config := parse("&sslmode=require")
	config.HTTPPath = ""
	_, err = ConnectConfig(t.Context(), config)
	var status *HTTPStatusError
	require.ErrorAs(t, err, &status)
	require.Equal(t, http.StatusNotFound, status.StatusCode)
}

// A port that is left out is the default one of its host, and not that of the next host.
func TestURLPortsOfHosts(t *testing.T) {
	for address, want := range map[string][]string{
		"clickhouse://a,b:8123,c:9001": {"a:9000 false", "b:8123 true", "c:9001 false"},
		"clickhouse://a,b:9001":        {"a:9001 false", "b:9001 false"},
		"clickhouse://a,b":             {"a:9000 false", "b:9000 false"},
		"http://a:80,b,c:81":           {"a:80 true", "b:8123 true", "c:81 true"},
		"clickhouse://a:08123":         {"a:8123 true"},
	} {
		config, err := ParseConfig(address)
		require.NoError(t, err)
		got := []string{fmt.Sprintf("%s:%d %t", config.Host, config.Port, config.HTTP)}
		for _, h := range config.Fallbacks {
			got = append(got, fmt.Sprintf("%s:%d %t", h.Host, h.Port, h.HTTP))
		}
		require.Equal(t, want, got, address)
	}
}

// proxyTo returns a proxy to the server. It has its own transport, as the Close of any
// httptest.Server closes connections of the default one. It reads the request before it sends it on:
// a ReverseProxy that gets the answer while it still reads the request can cut the answer.
func proxyTo(t *testing.T, config *Config) http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(
		&url.URL{Scheme: "http", Host: net.JoinHostPort(config.Host, fmt.Sprint(config.Port))})
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	proxy.Transport = transport
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
		proxy.ServeHTTP(w, r)
	})
}

// answers returns a Conn to a server that answers with these after the query of the connect.
func answers(t *testing.T, answer http.HandlerFunc) Conn {
	t.Helper()
	config, _ := httpConfig(t)
	proxy := proxyTo(t, config)
	var requests atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			proxy.ServeHTTP(w, r)
			return
		}
		answer(w, r)
	}))
	t.Cleanup(s.Close)
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	require.NoError(t, err)
	config.Host, config.Port = u.Hostname(), uint16(port)
	return connectTo(t, config)
}

// An empty answer without a header of ClickHouse is not an empty result, or an insert that is stored.
func TestHTTPEmptyForeignAnswer(t *testing.T) {
	var status *HTTPStatusError
	empty := func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) }
	require.ErrorAs(t, answers(t, empty).Exec(t.Context(), "SELECT 1"), &status)
	_, err := answers(t, empty).Select(t.Context(), "SELECT 1", column.New[uint8]())
	require.ErrorAs(t, err, &status)

	config, _ := httpConfig(t)
	n := column.New[uint8]()
	n.Append(1)
	err = answers(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("query") {
			empty(w, r)
			return
		}
		proxyTo(t, config).ServeHTTP(w, r)
	}).Insert(t.Context(), "INSERT INTO FUNCTION null('n UInt8') VALUES", n)
	require.ErrorAs(t, err, &status)
	require.Equal(t, 1, n.NumRow())
}

// A body that ends with the connection can be cut without a sign of it.
func TestHTTPBodyWithoutLength(t *testing.T) {
	conn := answers(t, func(w http.ResponseWriter, _ *http.Request) {
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		io.WriteString(c, "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: x\r\nConnection: close\r\n\r\n\x01\x01\x01n\x05UInt8\x07")
		c.Close()
	})
	require.ErrorContains(t, conn.Exec(t.Context(), "SELECT 1"), "can be cut")
}

// The limits of the results are for those of the user, not for the columns that an insert asks for.
func TestHTTPInsertWithResultLimits(t *testing.T) {
	config, _ := httpConfig(t)
	insert := func(settings ...Setting) {
		a, b := column.New[uint8](), column.New[uint8]()
		a.Append(1)
		b.Append(2)
		require.NoError(t, connectTo(t, config).InsertWithOption(t.Context(),
			"INSERT INTO FUNCTION null('a UInt8, b UInt8') VALUES", &QueryOptions{Settings: settings}, a, b), settings)
	}
	insert(Setting{Name: "max_result_bytes", Value: "1"})
	insert(Setting{Name: "max_result_rows", Value: "1"})
	insert(Setting{Name: "limit", Value: "1"})
	insert(Setting{Name: "offset", Value: "2"})
	config.RuntimeParams["max_result_rows"] = "1"
	insert()

	// Those of the profile of the user do not come back.
	var described url.Values
	proxy := proxyTo(t, config)
	err := answers(t, func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.Query().Has("query") {
			described = r.URL.Query()
		}
		proxy.ServeHTTP(w, r)
	}).InsertWithOption(t.Context(), "INSERT INTO FUNCTION null('a UInt8') VALUES",
		&QueryOptions{Settings: Settings{{Name: "max_result_rows", Value: "100"}}}, column.New[uint8]())
	require.NoError(t, err)
	require.Equal(t, []string{"0"}, described["max_result_rows"])
	require.NotContains(t, described, "limit")
}

// An insert has no result, so whatever is in its answer is an error.
func TestHTTPInsertUnknownError(t *testing.T) {
	config, _ := httpConfig(t)
	n := column.New[uint8]()
	n.Append(1)
	err := answers(t, func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.Query().Has("query") {
			proxyTo(t, config).ServeHTTP(w, r)
			return
		}
		io.Copy(io.Discard, r.Body)
		w.Header().Set("X-ClickHouse-Query-Id", "x")
		io.WriteString(w, "std::exception. Code: 1001, type: std::bad_alloc")
	}).Insert(t.Context(), "INSERT INTO FUNCTION null('n UInt8') VALUES", n)
	require.ErrorContains(t, err, "std::bad_alloc")

	for _, format := range []string{"Native", "TabSeparated"} {
		conn := answers(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-ClickHouse-Format", format)
			io.WriteString(w, "std::exception. Code: 1001, type: std::bad_alloc")
		})
		require.Error(t, conn.Exec(t.Context(), "INSERT INTO t SELECT 1"), format)
		require.Error(t, conn.Exec(t.Context(), "WITH (SELECT 1) AS x INSERT INTO t SELECT x"), format)
	}
	require.False(t, inserts("WITH 'INSERT' AS x SELECT x"))
	for _, query := range []string{
		"SELECT 'INSERT'", "WITH 1 AS insert SELECT insert", "WITH insert AS (SELECT 1) SELECT 1", "WITH 1 AS a, insert AS b SELECT 1",
		"WITH {insert:UInt64} AS n SELECT n", "WITH 1 AS insert, NOT insert AS x SELECT x",
	} {
		require.False(t, inserts(query), query)
	}
	for _, query := range []string{
		"/* a /* b */ c */ insert into t select 1", "WITH a AS (SELECT 1) INSERT INTO t SELECT 1", "WITH 1 AS `a` INSERT INTO t",
		"WITH 1 AS with INSERT INTO t SELECT 1",
	} {
		require.True(t, inserts(query), query)
	}
}

// blockStart is the start of a block of one column and one row.
const blockStart = "\x01\x00\x02\xff\xff\xff\xff\x00\x01\x01"

// A Close that comes before the end of the result still gives an error that has come already,
// also from a server that doesn't mark it.
func TestHTTPCloseAfterError(t *testing.T) {
	block := []byte(blockStart + "\x01n\x05UInt8\x00\x07")
	conn := answers(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-ClickHouse-Query-Id", "x")
		w.Write(append(block, "Code: 395. DB::Exception: late. (SOME_NAME) (version 24.8.14.39 (official build))\n"...))
	})
	var n uint8
	var chErr *ChError
	require.ErrorAs(t, conn.QueryRow(t.Context(), "SELECT 1").Scan(&n), &chErr)
}

// A value that reads as an error of a server that doesn't mark them is a value.
func TestHTTPCloseAfterErrorText(t *testing.T) {
	text := "Code: 395. DB::Exception: stored. (SOME_NAME) (version 24.8.14.39 (official build))"
	conn := answers(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-ClickHouse-Query-Id", "x")
		io.WriteString(w, blockStart+"\x01s\x06String\x00"+string(rune(len(text)))+text)
	})
	for range 2 {
		var s string
		require.NoError(t, conn.QueryRow(t.Context(), "SELECT 1").Scan(&s))
		require.Equal(t, text, s)
	}
}

// A program can wrap the default transport of net/http, such as for tracing.
func TestHTTPWrappedDefaultTransport(t *testing.T) {
	config, _ := httpConfig(t)
	transport := http.DefaultTransport
	defer func() { http.DefaultTransport = transport }()
	http.DefaultTransport = struct{ http.RoundTripper }{transport}
	require.NoError(t, connectTo(t, config).Ping(t.Context()))
}

// Closing a Conn ends an insert that waits for more data.
func TestHTTPCloseDuringInsert(t *testing.T) {
	config, _ := httpConfig(t)
	conn := connectTo(t, config)
	stmt, err := conn.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	n := column.New[uint64]()
	n.Append(1)
	require.NoError(t, stmt.Write(t.Context(), n))
	insert := stmt.(*httpInsertStmt)
	require.NoError(t, insert.out.Flush()) // so that the request waits for the next block
	require.NoError(t, conn.Close())
	select {
	case <-insert.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the request still runs")
	}
}

// A query that can't be sent leaves the connection as it is.
func TestHTTPMisuseKeepsConn(t *testing.T) {
	config, _ := httpConfig(t)
	conn := connectTo(t, config)
	require.Error(t, conn.ExecWithOption(t.Context(), "SELECT 1", &QueryOptions{OnProfile: func(*Profile) {}}))
	require.Error(t, conn.ExecWithOption(t.Context(), "SELECT 1", &QueryOptions{Settings: Settings{{Name: "query", Value: "1"}}}))
	_, err := conn.InsertStream(t.Context(), "SELECT 1")
	require.Error(t, err)
	require.False(t, conn.IsClosed())
	require.NoError(t, conn.Exec(t.Context(), "SELECT 1"))
}
