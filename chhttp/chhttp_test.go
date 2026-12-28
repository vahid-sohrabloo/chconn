package chhttp_test

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/chhttp"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

func connect(t *testing.T) (*chhttp.Client, chconn.Conn) {
	t.Helper()
	client, err := chhttp.New(os.Getenv("CHX_TEST_HTTP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	conn, err := chconn.Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return client, conn
}

func settings(names ...string) *chconn.QueryOptions {
	options := &chconn.QueryOptions{}
	for _, name := range names {
		name, value, _ := strings.Cut(name, "=")
		options.Settings = append(options.Settings, chconn.Setting{Name: name, Value: value})
	}
	return options
}

func TestSelect(t *testing.T) {
	client, _ := connect(t)
	require.NoError(t, client.Ping(t.Context()))

	for _, named := range []bool{false, true} {
		n, s := column.New[uint64](), column.NewString()
		columns := []column.ColumnCore{n, s}
		if named {
			n.SetName([]byte("n"))
			s.SetName([]byte("s"))
			columns = []column.ColumnCore{s, n}
		}
		stmt, err := client.SelectWithOption(t.Context(),
			"SELECT number AS n, toString(number) AS s FROM numbers(1000)", settings("max_block_size=300", "max_threads=1"), columns...)
		require.NoError(t, err)
		var got uint64
		for rows, err := range stmt.Iter() {
			require.NoError(t, err)
			require.Equal(t, rows, n.NumRow())
			for i := range rows {
				require.Equal(t, got, n.Row(i))
				require.Equal(t, fmt.Sprint(got), s.Row(i))
				got++
			}
		}
		require.Equal(t, uint64(1000), got)
		require.False(t, stmt.Next())
	}

	n := column.New[uint64]()
	stmt, err := client.Select(t.Context(), "SELECT number FROM numbers(5) WHERE number > 5", n)
	require.NoError(t, err)
	require.False(t, stmt.Next())
	require.NoError(t, stmt.Err())
	require.Zero(t, stmt.RowsInBlock())

	_, err = client.Select(t.Context(), "SELECT 1, 2", n)
	var number *chconn.ColumnNumberReadError
	require.ErrorAs(t, err, &number)

	n.SetName([]byte("other"))
	_, err = client.Select(t.Context(), "SELECT number FROM numbers(5)", n)
	var notFound *chconn.ColumnNotFoundError
	require.ErrorAs(t, err, &notFound)

	_, err = client.Select(t.Context(), "SELECT 'a'", column.New[uint64]())
	require.ErrorContains(t, err, "String")

	_, err = client.Select(t.Context(), "SELECT 1 FORMAT CSV")
	require.ErrorContains(t, err, "the result is CSV, not Native")
}

func TestQuery(t *testing.T) {
	client, _ := connect(t)

	var n uint8
	var s string
	args := []chconn.Parameter{chconn.IntParameter("n", 7), chconn.StringParameter("s", "it's & 100% ü")}
	require.NoError(t, client.QueryRow(t.Context(), "SELECT {n:UInt8}, {s:String}", args...).Scan(&n, &s))
	require.Equal(t, uint8(7), n)
	require.Equal(t, "it's & 100% ü", s)

	for _, text := range []string{`a\b`, `C:\new\\x`, "tab\there", "line\nline\r", `\N`, "\xff\x00", "'", ""} {
		require.NoError(t, client.QueryRow(t.Context(), "SELECT {s:String}", chconn.StringParameter("s", text)).Scan(&s))
		require.Equal(t, text, s)
	}

	byHand := func() chconn.Setting { return chconn.Setting{Name: "s", Value: `'\x41\t\'\\\\'`, Custom: true} }
	require.NoError(t, client.QueryRow(t.Context(), "SELECT {s:String}", byHand).Scan(&s))
	require.Equal(t, "A\t'\\\\", s)

	var list []string
	want := []string{"it's", `a\b`, ""}
	require.NoError(t, client.QueryRow(t.Context(), "SELECT {l:Array(String)}", chconn.StringSliceParameter("l", want)).Scan(&list))
	require.Equal(t, want, list)

	options := &chconn.QueryOptions{Parameters: chconn.NewParameters(chconn.IntParameter("n", 8))}
	require.NoError(t, client.QueryRowWithOption(t.Context(), "SELECT {n:UInt8}", options).Scan(&n))
	require.Equal(t, uint8(8), n)

	require.ErrorIs(t, client.QueryRow(t.Context(), "SELECT 1 WHERE 0").Scan(&n), chconn.ErrNoRows)
	require.Error(t, client.QueryRow(t.Context(), "SELECT nope").Scan(&n))

	rows, err := client.QueryWithOption(t.Context(), "SELECT number FROM numbers(10)", settings("max_block_size=3"))
	require.NoError(t, err)
	require.Nil(t, rows.Conn())
	var got, next uint64
	for rows.Next() {
		require.NoError(t, rows.Scan(&got))
		require.Equal(t, next, got)
		next++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, uint64(10), next)

	rows, err = client.Query(t.Context(), "SELECT number FROM numbers(10)")
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.Error(t, rows.Scan(&got, &got))
	require.False(t, rows.Next())
	require.Error(t, rows.Err())

	rows, err = client.Query(t.Context(), "SELECT nope")
	require.Error(t, err)
	require.False(t, rows.Next())
	require.Equal(t, err, rows.Err())
}

func TestExec(t *testing.T) {
	client, conn := connect(t)
	const table = "test_chhttp_exec"
	require.NoError(t, client.Exec(t.Context(), "DROP TABLE IF EXISTS "+table))
	require.NoError(t, client.Exec(t.Context(), "CREATE TABLE "+table+" (n UInt64) ENGINE = Memory"))
	defer client.Exec(context.Background(), "DROP TABLE "+table)
	require.NoError(t, client.Exec(t.Context(), "INSERT INTO "+table+" VALUES (1), (2)"))
	var progress *chconn.Progress
	require.NoError(t, client.ExecWithOption(t.Context(), "INSERT INTO "+table+" SELECT number FROM numbers(10)",
		&chconn.QueryOptions{QueryID: fmt.Sprintf("chhttp-%d", rand.Uint64()), OnProgress: func(p *chconn.Progress) { progress = p }}))
	require.Equal(t, uint64(10), progress.WriterRows)
	var n uint64
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT count() FROM "+table).Scan(&n))
	require.Equal(t, uint64(12), n)
	stmt, err := client.Select(t.Context(), "TRUNCATE TABLE "+table)
	require.NoError(t, err)
	require.False(t, stmt.Next())
	require.NoError(t, stmt.Err())

	require.Error(t, client.ExecWithOption(t.Context(), "SELECT 1", &chconn.QueryOptions{OnProfile: func(*chconn.Profile) {}}))
	require.ErrorContains(t, client.ExecWithOption(t.Context(), "SELECT 1", settings("query=SELECT 2")), "not a setting")
}

var testSettings = settings("allow_suspicious_low_cardinality_types=1", "max_block_size=2")

var testTypes = []string{
	"toInt8(number) - 3", "number", "toInt256(number) - 1", "toFloat32(number) / 3", "number % 2 = 0",
	"toString(number)", "toFixedString(toString(number), 3)", "toDecimal64(number, 3) / 7", "toDecimal256(number, 30)",
	"toDate(number)", "toDate32(number)", "toDateTime(number * 100000)", "toDateTime(number, 'Asia/Tokyo')",
	"toDateTime64(number, 3, 'Europe/Berlin')", "toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')", "toIPv4('1.2.3.4')", "toIPv6('::1')",
	"CAST(number % 2 + 1, 'Enum8(\\'a\\' = 1, \\'b\\' = 2)')", "nullIf(number, 2)", "nullIf(toString(number), '2')", "NULL",
	"range(number)", "arrayMap(x -> toString(x), range(number))", "[[number], []]", "(number, toString(number))",
	"CAST((number, 'x'), 'Tuple(a UInt64, b String)')", "map(toString(number), number)", "[(number, 'a')]",
	"toLowCardinality(toString(number))", "toLowCardinality(nullIf(toString(number), '2'))",
	"arrayMap(x -> toLowCardinality(toString(x)), range(number))", "toLowCardinality(number)", "(1.5, 2.5)::Point",
	"if(number = 5, 1, 0)", // mostly the default
}

func valuesOf(t *testing.T, q chconn.Querier, query string) (types string, values []any) {
	t.Helper()
	rows, err := q.QueryWithOption(t.Context(), query, testSettings)
	require.NoError(t, err, query)
	for rows.Next() {
		types = string(rows.Columns()[0].Type())
		values = append(values, rows.Values()...)
	}
	require.NoError(t, rows.Err(), query)
	return types, values
}

// The types give the same values as over TCP.
func TestTypes(t *testing.T) {
	_, conn := connect(t)
	for method, client := range compressed(t) {
		for _, value := range testTypes {
			query := "SELECT " + value + " AS v FROM numbers(7)"
			wantType, want := valuesOf(t, conn, query)
			gotType, got := valuesOf(t, client, query)
			require.Len(t, got, 7, query)
			require.Equal(t, wantType, gotType)
			require.Equal(t, want, got, "%s %s", method, query)
		}
	}
}

func TestServerErrors(t *testing.T) {
	for method, client := range compressed(t) {
		t.Run(method, func(t *testing.T) { testServerErrors(t, client) })
	}
}

func testServerErrors(t *testing.T, client *chhttp.Client) {
	same := func(query string, options *chconn.QueryOptions) {
		t.Helper()
		_, conn := connect(t)
		read := func(q chconn.Querier) (rows int, chErr *chconn.ChError) {
			r, _ := q.QueryWithOption(t.Context(), query, options)
			for r.Next() {
				rows++
			}
			require.ErrorAs(t, r.Err(), &chErr, query)
			return rows, chErr
		}
		_, want := read(conn)
		_, got := read(client)
		require.Equal(t, want.Code, got.Code)
		require.Equal(t, want.Name, got.Name)
		require.Equal(t, want.Message, got.Message)
	}
	same("SELECT * FROM no_such_table_chhttp", nil)
	same("SELEC 1", nil)
	same("SELECT throwIf(number = 0) FROM numbers(1)", nil)
	// After the start of the result: in the first blocks, then late.
	for _, at := range []int{3, 100, 3000000} {
		size := max(1, at/10)
		options := settings("max_threads=1", fmt.Sprintf("max_block_size=%d", size))
		same(fmt.Sprintf("SELECT throwIf(number = %d), number FROM numbers(%d)", at, at*2), options)

		var chErr *chconn.ChError
		err := client.ExecWithOption(t.Context(),
			fmt.Sprintf("SELECT throwIf(number = %d), number FROM numbers(%d)", at, at*2), options)
		require.ErrorAs(t, err, &chErr)
	}

	bad, err := chhttp.New(os.Getenv("CHX_TEST_HTTP_CONN_STRING") + "/no_such_database_chhttp")
	require.NoError(t, err)
	var chErr *chconn.ChError
	require.ErrorAs(t, bad.Exec(t.Context(), "SELECT 1"), &chErr)
	require.Equal(t, chconn.ChErrorUnknownDatabase, chErr.Code)
}

func TestCancel(t *testing.T) {
	client, _ := connect(t)
	ctx, cancel := context.WithCancel(t.Context())
	stmt, err := client.Select(ctx, "SELECT number FROM system.numbers")
	require.NoError(t, err)
	require.True(t, stmt.Next())
	cancel()
	for stmt.Next() {
	}
	require.ErrorIs(t, stmt.Err(), context.Canceled)

	ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err = client.Exec(ctx, "SELECT sleep(3)")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Leaving a result early doesn't break the next query.
	for range 20 {
		stmt, err := client.Select(t.Context(), "SELECT number FROM system.numbers")
		require.NoError(t, err)
		require.True(t, stmt.Next())
		stmt.Close()
		require.NoError(t, stmt.Err())
		require.False(t, stmt.Next())

		stmt, err = client.Select(t.Context(), "SELECT 1")
		require.NoError(t, err)
		stmt.Close()
		require.False(t, stmt.Next())

		var n uint64
		require.NoError(t, client.QueryRow(t.Context(), "SELECT number FROM system.numbers").Scan(&n))
		rows, err := client.Query(t.Context(), "SELECT number FROM system.numbers")
		require.NoError(t, err)
		require.True(t, rows.Next())
		rows.Close()
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
}

// The next query gets the connection of a QueryRow.
func TestReuse(t *testing.T) {
	client, _ := connect(t)
	var fresh int
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(c httptrace.GotConnInfo) {
		if !c.Reused {
			fresh++
		}
	}})
	for range 10 {
		var n uint8
		require.NoError(t, client.QueryRow(ctx, "SELECT 1").Scan(&n))
		require.NoError(t, client.Exec(ctx, "SELECT 1 FORMAT CSV"))
		require.NoError(t, client.Ping(ctx))
	}
	require.LessOrEqual(t, fresh, 3)
}

func TestConcurrent(t *testing.T) {
	client, _ := connect(t)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for range 20 {
				var n uint64
				err := client.QueryRow(t.Context(), "SELECT {n:UInt64}", chconn.IntParameter("n", i)).Scan(&n)
				if err != nil || n != uint64(i) {
					t.Error(n, err)
				}
			}
		})
	}
	wg.Wait()
}

// server answers every query with the head and the body.
func server(t *testing.T, status int, header map[string]string, body []byte, cut bool) *chhttp.Client {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for name, value := range header {
			w.Header().Set(name, value)
		}
		w.WriteHeader(status)
		w.Write(body)
		if cut {
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
	}))
	t.Cleanup(s.Close)
	client, err := chhttp.New(strings.Replace(s.URL, "://", "://someone:se%20cret@", 1))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

// native returns the body of a result, as the server sent it.
func native(t *testing.T, query string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		os.Getenv("CHX_TEST_HTTP_CONN_STRING")+"/?default_format=Native&client_protocol_version=54491&max_block_size=100&max_threads=1",
		strings.NewReader(query))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	return body
}

func count(client *chhttp.Client) (rows int, err error) {
	stmt, _ := client.Select(context.Background(), "SELECT")
	for stmt.Next() {
		rows += stmt.RowsInBlock()
	}
	return rows, stmt.Err()
}

// A result that ends early is never one without an error.
func TestCutResult(t *testing.T) {
	const tag = "abcdefghijklmnop"
	const message = "Code: 395. DB::Exception: Value: 'ü'. (SOME_NAME) (version 26.8.47.5 (official build))\n"
	body := native(t, "SELECT number, toString(number) FROM numbers(200)")
	marked := fmt.Sprintf("\r\n__exception__\r\n%s\r\n%s%d %s\r\n__exception__\r\n", tag, message, len(message), tag)
	tagged := map[string]string{"X-ClickHouse-Exception-Tag": tag}

	rows, err := count(server(t, 200, tagged, body, false))
	require.NoError(t, err)
	require.Equal(t, 200, rows)

	for at := range len(body) {
		if at > 200 && at%7 != 0 && at < len(body)-50 {
			continue
		}
		t.Run(fmt.Sprint(at), func(t *testing.T) { // which closes the servers
			_, err := count(server(t, 200, tagged, body[:at], true))
			require.Error(t, err, at)

			var chErr *chconn.ChError
			for _, text := range []struct {
				header map[string]string
				text   string
			}{{tagged, marked}, {nil, message}} {
				_, err = count(server(t, 200, text.header, append(body[:at:at], text.text...), at%2 == 0))
				require.ErrorAs(t, err, &chErr, at)
				require.Equal(t, chconn.ChErrorType(395), chErr.Code)
				require.Equal(t, "Value: 'ü'", chErr.Message)
				require.ErrorAs(t, server(t, 200, text.header, append(body[:at:at], text.text...), false).Exec(t.Context(), ""), &chErr, at)
			}
		})
	}

	// One after the first block, which has the row of a QueryRow.
	one := append(native(t, "SELECT 1"), marked...)
	var n uint8
	var chErr *chconn.ChError
	require.ErrorAs(t, server(t, 200, tagged, one, false).QueryRow(t.Context(), "").Scan(&n), &chErr)

	// The text of an error in the data is not one, and neither is a marker with another tag.
	text := strings.ReplaceAll(marked, tag, "otherotherothero")
	text = strings.NewReplacer("'", `\'`, "\r", `\r`, "\n", `\n`).Replace(text)
	body = native(t, "SELECT concat('"+text+"', toString(number)) FROM numbers(200)")
	for _, header := range []map[string]string{tagged, nil} {
		rows, err = count(server(t, 200, header, body, false))
		require.NoError(t, err)
		require.Equal(t, 200, rows)
	}
	data := native(t, "SELECT '"+strings.ReplaceAll(strings.TrimSpace(message), "'", `\'`)+"'")
	require.NoError(t, server(t, 200, nil, data, false).Exec(t.Context(), ""))

	// An error longer than what is kept of the data.
	long := "Code: 1. DB::Exception: " + strings.Repeat("x", 100000) + " (NAME) (version 24.8)\n"
	csv := map[string]string{"X-ClickHouse-Format": "CSV", "X-ClickHouse-Query-Id": "x"}
	require.ErrorContains(t, server(t, 200, csv, []byte(long), false).Exec(t.Context(), ""), "ends with an error")
}

// The columns of the caller are wrong, which doesn't need the end of a long result.
func TestWrongColumnsOfLongResult(t *testing.T) {
	block := native(t, "SELECT 1")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Write(block)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(s.Close)
	client, err := chhttp.New(s.URL)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	start := time.Now()
	_, err = client.Select(t.Context(), "SELECT 1", column.New[uint8](), column.New[uint8]())
	var number *chconn.ColumnNumberReadError
	require.ErrorAs(t, err, &number)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestForeignAnswers(t *testing.T) {
	page := []byte("<html>" + strings.Repeat("Bad gateway ", 10000))
	for _, client := range []*chhttp.Client{server(t, 502, nil, page, false), server(t, 502, nil, page, true)} {
		var status *chhttp.StatusError
		require.ErrorAs(t, client.Exec(t.Context(), "SELECT 1"), &status)
		require.Equal(t, 502, status.StatusCode)
		require.True(t, strings.HasPrefix(status.Body, "<html>Bad"))
		require.Less(t, len(status.Body), 2000)
		require.ErrorAs(t, client.Ping(t.Context()), &status)
	}
	client := server(t, 200, nil, page, false)
	var status *chhttp.StatusError
	_, err := client.Select(t.Context(), "SELECT 1")
	require.ErrorAs(t, err, &status)
	require.True(t, strings.HasPrefix(status.Body, "<html>Bad"))
	require.ErrorAs(t, client.Exec(t.Context(), "SELECT 1"), &status)
	require.Error(t, client.Ping(t.Context()))

	// A redirect is not followed: the other host would get the password.
	err = server(t, 307, map[string]string{"Location": "http://127.0.0.1:1/"}, nil, false).Exec(t.Context(), "SELECT 1")
	require.ErrorAs(t, err, &status)
	require.Equal(t, 307, status.StatusCode)
}

func TestErrorsHaveNoSecrets(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := l.Addr().String()
	l.Close()
	client, err := chhttp.New("http://someone:secret@" + address)
	require.NoError(t, err)
	err = client.QueryRow(t.Context(), "SELECT {p:String}", chconn.StringParameter("p", "private")).Scan(new(string))
	var opErr *net.OpError
	require.ErrorAs(t, err, &opErr)
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), "private")

	client.Close()
	require.ErrorIs(t, client.Exec(t.Context(), "SELECT 1"), chhttp.ErrClosed)
	require.ErrorIs(t, client.Ping(t.Context()), chhttp.ErrClosed)
}

func TestConfig(t *testing.T) {
	config, err := chhttp.ParseConfig("https://us%40er:p%3Aw@host:8443/my_db?max_threads=2")
	require.NoError(t, err)
	require.Equal(t, &chhttp.Config{
		URL: "https://host:8443/", Database: "my_db", User: "us@er", Password: "p:w",
		Settings: chconn.Settings{{Name: "max_threads", Value: "2"}},
	}, config)

	for _, dsn := range []string{
		"http://user:secret@ho st", "http://user:secret@host:port", "http://user:secret@host/a/b", "http://user:secret@host/?a=%zz",
		"tcp://user:secret@host", "user:secret@host", "http://user:secret@", "http://user:secret@host/?password=secret", "",
	} {
		_, err := chhttp.New(dsn)
		require.Error(t, err, dsn)
		require.NotContains(t, err.Error(), "secret")
	}
	_, err = chhttp.NewWithConfig(&chhttp.Config{URL: "http://user:secret@host/"})
	require.Error(t, err)

	var path, user, key string
	var basic bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-ClickHouse-Query-Id", "x")
		path, user, key = r.URL.Path, r.Header.Get("X-ClickHouse-User"), r.Header.Get("X-ClickHouse-Key")
		if !basic {
			return
		}
		user, key, _ = r.BasicAuth()
	}))
	defer s.Close()
	client, err := chhttp.NewWithConfig(&chhttp.Config{
		URL: s.URL + "/click/house", User: "me", Password: "pass", HTTPClient: s.Client(),
	})
	require.NoError(t, err)
	require.NoError(t, client.Exec(t.Context(), "SELECT 1"))
	require.Equal(t, []string{"/click/house/", "me", "pass"}, []string{path, user, key})
	basic = true
	for _, password := range []string{" pass ", "pa\nss", "\x7f"} {
		client, err = chhttp.NewWithConfig(&chhttp.Config{URL: s.URL, Password: password})
		require.NoError(t, err)
		require.NoError(t, client.Exec(t.Context(), "SELECT 1"))
		require.Equal(t, []string{"/", "default", password}, []string{path, user, key})
	}
}
