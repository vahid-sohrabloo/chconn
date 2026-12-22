package format_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/format"
)

// httpNative returns what the server writes for query as a Native file.
func httpNative(t *testing.T, query string) []byte {
	t.Helper()
	url := os.Getenv("CHX_TEST_HTTP_CONN_STRING")
	if url == "" {
		url = "http://localhost:8123"
	}
	resp, err := http.Post(url, "text/plain", strings.NewReader(query+" FORMAT Native"))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	return body
}

// Strings read from a server in whatever layout the connection uses are
// written to a Native file as the server writes the file, and read back.
func TestNativeFileKeepsStringLayout(t *testing.T) {
	const query = `SELECT
		toString(number) AS s,
		[toString(number), ''] AS a,
		if(number % 2 = 0, NULL, toString(number)) AS n,
		toLowCardinality(toString(number % 2)) AS lc,
		map(toString(number), repeat('x', number)) AS m,
		tuple(toString(number), [if(number = 1, NULL, 'y')]) AS t
	FROM numbers(4)`

	conn, err := chconn.Connect(context.Background(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()

	stmt, err := conn.Select(context.Background(), query)
	require.NoError(t, err)
	var file bytes.Buffer
	require.NoError(t, format.NewNativeReader().Read(stmt, &file))
	stmt.Close()
	require.Equal(t, httpNative(t, query), file.Bytes())

	// The file reads back, by both readers, and writes the same bytes again.
	cols, err := format.NewNativeReader().ReadBlock(bytes.NewReader(file.Bytes()), nil)
	require.NoError(t, err)
	var again bytes.Buffer
	require.NoError(t, format.NewNativeWriter(&again).WriteBlock(cols...))
	require.Equal(t, file.Bytes(), again.Bytes())

	_, cols, err = format.OpenBytes(file.Bytes()).ReadBlock()
	require.NoError(t, err)
	again.Reset()
	require.NoError(t, format.NewNativeWriter(&again).WriteBlock(cols...))
	require.Equal(t, file.Bytes(), again.Bytes())
}
