package chhttp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/chhttp"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// compressed returns a client for each method of compression.
func compressed(t *testing.T) map[string]*chhttp.Client {
	t.Helper()
	clients := make(map[string]*chhttp.Client)
	for _, method := range []string{"none", "checksum", "lz4", "zstd"} {
		client, err := chhttp.New(os.Getenv("CHX_TEST_HTTP_CONN_STRING") + "/?compress=" + method)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		clients[method] = client
	}
	return clients
}

func table(t *testing.T, client *chhttp.Client, name, columns string) string {
	t.Helper()
	name = "test_chhttp_" + name
	require.NoError(t, client.Exec(t.Context(), "DROP TABLE IF EXISTS "+name))
	options := settings("allow_suspicious_low_cardinality_types=1")
	if strings.Contains(columns, "Dynamic") {
		options = settings("allow_experimental_dynamic_type=1")
	}
	require.NoError(t, client.ExecWithOption(t.Context(), "CREATE TABLE "+name+" ("+columns+") ENGINE = MergeTree ORDER BY tuple()",
		options))
	t.Cleanup(func() { client.Exec(context.Background(), "DROP TABLE "+name) })
	return name
}

func rowsOf(t *testing.T, client *chhttp.Client, query string) (n uint64) {
	t.Helper()
	require.NoError(t, client.QueryRow(t.Context(), "SELECT count() FROM "+query).Scan(&n))
	return n
}

func TestInsert(t *testing.T) {
	for method, client := range compressed(t) {
		name := table(t, client, "insert", "a UInt64, `b c` String DEFAULT 'x', d DateTime, m UInt64 MATERIALIZED a + 1, l UInt64 ALIAS a")
		a, b, d := column.New[uint64](), column.NewString(), column.NewDate[types.DateTime]()
		fill := func(n int) {
			for i := range n {
				a.Append(uint64(i))
				b.Append(fmt.Sprint(i))
				d.Append(time.Unix(int64(i), 0))
			}
		}
		fill(1000)
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO "+name+" VALUES", a, b, d), method)
		require.Zero(t, a.NumRow())
		require.Equal(t, uint64(1000), rowsOf(t, client, name+" WHERE toString(a) = `b c` AND toUInt32(d) = a AND m = a + 1"))

		// By position in the list, then by name.
		d.Reset()
		fill(10)
		a.SetName(nil)
		b.SetName(nil)
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO "+name+" (`b c`, a) SETTINGS max_threads = 1 FORMAT Native;", b, a))
		a.SetName([]byte("a"))
		b.SetName([]byte("b c"))
		fill(10)
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO default."+name+" (`b c`, a)", a, b))
		require.Equal(t, uint64(1020), rowsOf(t, client, name+" WHERE toString(a) = `b c`"))

		stmt, err := client.InsertStream(t.Context(), "INSERT INTO "+name+" (a, `b c`) VALUES")
		require.NoError(t, err)
		for i := range 5 {
			require.NoError(t, stmt.Append(uint64(i), "appended"))
		}
		require.Error(t, stmt.Append(uint64(5), struct{}{})) // and the row is in none of the columns
		require.NoError(t, stmt.Flush(t.Context()))
		require.Error(t, stmt.Append(uint64(1), "late"))
		require.Equal(t, uint64(5), rowsOf(t, client, name+" WHERE `b c` = 'appended'"))

		// Many blocks, larger than any buffer.
		var progress *chconn.Progress
		options := &chconn.QueryOptions{OnProgress: func(p *chconn.Progress) { progress = p }}
		stmt, err = client.InsertStreamWithOption(t.Context(), "INSERT INTO "+name+" (a, `b c`) VALUES", options)
		require.NoError(t, err)
		for range 5 {
			a.Reset()
			b.Reset()
			fill(200000)
			require.NoError(t, stmt.Write(t.Context(), a, b))
		}
		require.NoError(t, stmt.Flush(t.Context()))
		require.Equal(t, uint64(1000000), progress.WriterRows)
		require.Equal(t, uint64(1001020), rowsOf(t, client, name+" WHERE toString(a) = `b c`"))

		// No rows, and a table function.
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO "+name+" VALUES",
			column.New[uint64](), column.NewString(), column.NewDate[types.DateTime]()))
		n := column.New[uint64]()
		n.Append(1)
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES", n))
	}
}

// The values of a table are the same after they went through columns of the client.
func TestInsertTypes(t *testing.T) {
	clients := compressed(t)
	for _, value := range testTypes {
		if value == "NULL" { // not for a table
			continue
		}
		client := clients["lz4"]
		require.NoError(t, client.Exec(t.Context(), "DROP TABLE IF EXISTS test_chhttp_types"))
		require.NoError(t, client.ExecWithOption(t.Context(),
			"CREATE TABLE test_chhttp_types ENGINE = Memory AS SELECT "+value+" AS v, number AS n FROM numbers(7)", testSettings))
		stmt, err := client.Select(t.Context(), "SELECT v, n + 7 AS n FROM test_chhttp_types ORDER BY n")
		require.NoError(t, err, value)
		insert, err := client.InsertStream(t.Context(), "INSERT INTO test_chhttp_types VALUES")
		require.NoError(t, err, value)
		for stmt.Next() {
			for i := range stmt.RowsInBlock() {
				require.NoError(t, insert.Append(stmt.Columns()[0].RowAny(i), stmt.Columns()[1].RowAny(i)), value)
			}
		}
		require.NoError(t, stmt.Err(), value)
		require.NoError(t, insert.Flush(t.Context()), value)
		query := "SELECT v FROM test_chhttp_types WHERE n %s 7 ORDER BY n"
		_, want := valuesOf(t, client, fmt.Sprintf(query, "<"))
		_, got := valuesOf(t, client, fmt.Sprintf(query, ">="))
		require.Len(t, got, 7, value)
		require.Equal(t, want, got, value)
	}
	require.NoError(t, clients["lz4"].Exec(t.Context(), "DROP TABLE IF EXISTS test_chhttp_types"))
}

func TestInsertErrors(t *testing.T) {
	for method, client := range compressed(t) {
		name := table(t, client, "errors", "a UInt64, CONSTRAINT small CHECK a < 1000000")
		a := column.New[uint64]()
		var chErr *chconn.ChError
		require.ErrorAs(t, client.Insert(t.Context(), "INSERT INTO no_such_table_chhttp VALUES", a), &chErr)
		require.Equal(t, chconn.ChErrorUnknownTable, chErr.Code)
		var notFound *chconn.ColumnNotFoundError
		require.ErrorAs(t, client.Insert(t.Context(), "INSERT INTO "+name+" (a, b) VALUES", a, a), &notFound)
		var number *chconn.ColumnNumberWriteError
		require.ErrorAs(t, client.Insert(t.Context(), "INSERT INTO "+name+" VALUES", a, a), &number)
		s := column.NewString()
		s.Append("x")
		require.Error(t, client.Insert(t.Context(), "INSERT INTO "+name+" VALUES", s))

		canceled, stop := context.WithCancel(t.Context())
		stop()
		stmt, err := client.InsertStream(t.Context(), "INSERT INTO "+name+" VALUES")
		require.NoError(t, err)
		require.NoError(t, stmt.Write(t.Context(), numbers(10)))
		require.ErrorIs(t, stmt.Flush(canceled), context.Canceled)
		require.Zero(t, rowsOf(t, client, name))

		// The server refuses a block while more of them are sent.
		stmt, err = client.InsertStreamWithOption(t.Context(), "INSERT INTO "+name+" VALUES", settings("min_insert_block_size_rows=1000"))
		require.NoError(t, err)
		for i := range 2000 {
			a.Reset()
			for j := range 10000 {
				a.Append(uint64(i*10000 + j))
			}
			if err = stmt.Write(t.Context(), a); err != nil {
				break
			}
		}
		if err == nil {
			err = stmt.Flush(t.Context())
		}
		require.ErrorAs(t, err, &chErr, method)
		require.Equal(t, chconn.ChErrorType(469), chErr.Code, method)
		require.Error(t, stmt.Write(t.Context(), a))

		// A column that can't be written says why.
		stmt, err = client.InsertStream(t.Context(), "INSERT INTO "+name+" VALUES")
		require.NoError(t, err)
		require.ErrorIs(t, stmt.Write(t.Context(), unwritable{numbers(1)}), errUnwritable)

		// What was not ended is not stored.
		before := rowsOf(t, client, name)
		stmt, err = client.InsertStream(t.Context(), "INSERT INTO "+name+" VALUES")
		require.NoError(t, err)
		require.NoError(t, stmt.Write(t.Context(), numbers(1000)))
		stmt.Close()
		require.Error(t, stmt.Flush(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		stmt, err = client.InsertStream(ctx, "INSERT INTO "+name+" VALUES")
		require.NoError(t, err)
		require.NoError(t, stmt.Write(ctx, numbers(1000)))
		cancel()
		require.ErrorIs(t, stmt.Flush(ctx), context.Canceled)
		require.Equal(t, before, rowsOf(t, client, name), method)
	}
}

var errUnwritable = errors.New("this column can't be written")

type unwritable struct{ *column.Base[uint64] }

func (unwritable) WriteTo(io.Writer) (int64, error) { return 0, errUnwritable }

func numbers(n int) *column.Base[uint64] {
	col := column.New[uint64]()
	for i := range n {
		col.Append(uint64(i))
	}
	return col
}

func TestInsertQueries(t *testing.T) {
	client := compressed(t)["none"]
	for _, query := range []string{
		"SELECT 1", "INSERT INTO", "INSERT INTO t VALUES (1)", "INSERT INTO t SELECT 1", "INSERT INTO t (a) SELECT 1",
		"INSERT INTO t FORMAT CSV",
		"INSERT INTO t (a + 1) VALUES", "INSERT INTO t (* EXCEPT(a)) VALUES", "INSERT INTO t (a", "INSERT INTO t VALUES; SELECT 1",
		"INSERT INTO t FROM INFILE 'a' FORMAT Native",
		"WITH 1 AS a INSERT INTO t VALUES", "INSERT INTO t (`a\\n`) VALUES", "INSERT INTO t FORMAT",
		"INSERT INTO t ({c:Identifier}) VALUES", "",
	} {
		_, err := client.InsertStream(t.Context(), query)
		require.ErrorContains(t, err, "chhttp: ", query)
		var chErr *chconn.ChError
		require.NotErrorAs(t, err, &chErr, query)
	}

	name := table(t, client, "queries", "`VALUES` UInt64, `it``s` UInt64, n Nested(k UInt64)")
	for _, query := range []string{
		"insert into " + name + " (`VALUES`)values", "/* INSERT /* */ */ INSERT INTO # x\n `" + name + "` (\n\"it`s\" -- VALUES )\n) VALUES ;  ",
		"INSERT INTO TABLE default . " + name + " (`it``s`) SETTINGS max_threads = 1, log_comment = 'VALUES (1)' -- end",
	} {
		require.NoError(t, client.Insert(t.Context(), query, numbers(1)), query)
	}
	list := column.New[uint64]().Array()
	list.Append([]uint64{1, 2})
	for _, column := range []string{"n.k", "`n.k`", "n.`k`"} {
		stmt, err := client.InsertStream(t.Context(), "INSERT INTO "+name+" ("+column+") VALUES")
		require.NoError(t, err, column)
		require.NoError(t, stmt.Write(t.Context(), list), column)
		require.NoError(t, stmt.Flush(t.Context()), column)
	}
	require.Equal(t, uint64(6), rowsOf(t, client, name))

	// The settings and the parameters of an insert are for both of its requests.
	options := &chconn.QueryOptions{Parameters: chconn.NewParameters(chconn.StringParameter("t", name))}
	require.NoError(t, client.InsertWithOption(t.Context(), "INSERT INTO {t:Identifier} (`VALUES`) VALUES", options, numbers(1)))
	require.Equal(t, uint64(7), rowsOf(t, client, name))
}

type transport func(*http.Request) (*http.Response, error)

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) { return t(req) }

// An answer that comes before the end of the data is not one to all of it.
func TestInsertAnsweredEarly(t *testing.T) {
	config, err := chhttp.ParseConfig(os.Getenv("CHX_TEST_HTTP_CONN_STRING"))
	require.NoError(t, err)
	config.HTTPClient = &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("query") == "" { // the DESCRIBE
			return http.DefaultTransport.RoundTrip(req)
		}
		io.ReadFull(req.Body, make([]byte, 10))
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
	})}
	client, err := chhttp.NewWithConfig(config)
	require.NoError(t, err)
	defer client.Close()
	n := numbers(100000)
	require.Error(t, client.Insert(t.Context(), "INSERT INTO "+table(t, compressed(t)["none"], "early", "a UInt64")+" VALUES", n))
	require.Equal(t, 100000, n.NumRow())
}

// The context of a Write ends one that waits for the server.
func TestInsertWriteTimeout(t *testing.T) {
	config, err := chhttp.ParseConfig(os.Getenv("CHX_TEST_HTTP_CONN_STRING"))
	require.NoError(t, err)
	config.HTTPClient = &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("query") == "" {
			return http.DefaultTransport.RoundTrip(req)
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	client, err := chhttp.NewWithConfig(config)
	require.NoError(t, err)
	defer client.Close()
	stmt, err := client.InsertStream(t.Context(), "INSERT INTO "+table(t, compressed(t)["none"], "close", "a UInt64")+" VALUES")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, stmt.Write(ctx, numbers(100000)), context.DeadlineExceeded)
	stmt.Close()
}

// The order of the types of a Variant is that of the server, which HTTP doesn't name.
func TestInsertDynamicOrder(t *testing.T) {
	client := compressed(t)["none"]
	set := settings("allow_experimental_dynamic_type=1", "allow_experimental_variant_type=1", "allow_suspicious_variant_types=1")
	if client.ExecWithOption(t.Context(), "SELECT 1::Dynamic", set) != nil {
		t.Skip("the server has no Dynamic")
	}
	name := table(t, client, "order", "d Dynamic")
	value := "[CAST(CAST(tuple(1), 'Tuple(a UInt8)'), 'Variant(Tuple(`select` UInt8), Tuple(a UInt8))')]"
	require.NoError(t, client.ExecWithOption(t.Context(), "INSERT INTO "+name+" SELECT "+value+"::Dynamic", set))
	col := column.NewDynamic()
	stmt, err := client.Select(t.Context(), "SELECT d FROM "+name, col)
	require.NoError(t, err)
	require.True(t, stmt.Next())
	require.NoError(t, client.InsertWithOption(t.Context(), "INSERT INTO "+name+" VALUES", set, col))
	stmt.Close()
	var n uint64
	require.NoError(t, client.QueryRow(t.Context(), "SELECT uniqExact(toString(d), dynamicType(d)) * 10 + count() FROM "+name).Scan(&n))
	require.Equal(t, uint64(12), n)
}

// The page of a proxy is not an insert that succeeded.
func TestInsertForeignAnswer(t *testing.T) {
	config, err := chhttp.ParseConfig(os.Getenv("CHX_TEST_HTTP_CONN_STRING"))
	require.NoError(t, err)
	target, err := url.Parse(config.URL)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	for _, all := range []bool{true, false} { // the requests, or only the one with the data
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body) // before the proxy: it can cut an answer that comes while it still reads
			if err != nil {
				return
			}
			if !all && !r.URL.Query().Has("query") {
				r.Body = io.NopCloser(bytes.NewReader(body))
				proxy.ServeHTTP(w, r)
				return
			}
			io.WriteString(w, "<html>login")
		}))
		config.URL = s.URL
		for _, method := range []chconn.CompressMethod{chconn.CompressNone, chconn.CompressLZ4} {
			config.Compress = method
			client, err := chhttp.NewWithConfig(config)
			require.NoError(t, err)
			var status *chhttp.StatusError
			err = client.Insert(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES", numbers(1))
			require.ErrorAs(t, err, &status)
			require.Equal(t, "<html>login", status.Body)
			client.Close()
		}
		s.Close()
	}
}

// An insert without rows is not a success when its context has ended.
func TestInsertCanceledWithoutRows(t *testing.T) {
	client := compressed(t)["none"]
	canceled, cancel := context.WithCancel(t.Context())
	stmt, err := client.InsertStream(canceled, "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	other, err := client.InsertStream(t.Context(), "INSERT INTO FUNCTION null('n UInt64') VALUES")
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, stmt.Flush(t.Context()), context.Canceled)
	require.ErrorIs(t, other.Flush(canceled), context.Canceled)
}

// The words of a parameter are not those of the query.
func TestInsertParameterNames(t *testing.T) {
	options := &chconn.QueryOptions{Parameters: chconn.NewParameters(
		chconn.StringParameter("values", "a"), chconn.StringParameter("from", "b"))}
	client := compressed(t)["none"]
	if client.ExecWithOption(t.Context(), "SELECT 1 SETTINGS log_comment = {from:String}", options) != nil {
		t.Skip("the server has no parameters in SETTINGS")
	}
	for _, name := range []string{"values", "from"} {
		require.NoError(t, client.InsertWithOption(t.Context(),
			"INSERT INTO FUNCTION null('n UInt64') SETTINGS log_comment = {"+name+":String} VALUES", options, numbers(1)))
	}
}

// The error of the server is the first one in its text, with compression too.
func TestCompressedErrorInError(t *testing.T) {
	for name, client := range compressed(t) {
		var chErr *chconn.ChError
		err := client.Exec(t.Context(), "SELECT throwIf(1, 'Code: 60. DB::Exception: nested')")
		require.ErrorAs(t, err, &chErr, name)
		require.Equal(t, chconn.ChErrorType(395), chErr.Code, name)
	}
}
