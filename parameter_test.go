package chconn

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStringParameterText(t *testing.T) {
	conn, err := Connect(t.Context(), os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	defer conn.Close()
	for _, text := range []string{
		`a\b`, "a\tb", "a\nb", "\r\x00\b\f", "it's", `\\`, `\'`, `a\Nb`, `\N`, "\\\t\n'",
		`\x41`, "", "ü", "a\xff\\",
	} {
		for _, chType := range []string{"String", " String ", "Nullable (String)", "LowCardinality(String)"} {
			if text == `\N` && chType == "Nullable (String)" {
				continue
			}
			var got string
			query := "SELECT '{s:Array(String)}\\'' /* {s:Map */, toString( -- {s:Tuple(\n assumeNotNull({ s :" + chType + "}))"
			err := conn.QueryRow(t.Context(), query, StringParameter("s", text)).Scan(nil, &got)
			require.NoError(t, err, "%q %s", text, chType)
			require.Equal(t, text, got, chType)
		}
		var list []string
		require.NoError(t, conn.QueryRow(t.Context(), "SELECT {s:Array (String)}", StringSliceParameter("s", []string{text, text})).Scan(&list))
		require.Equal(t, []string{text, text}, list)
	}

	// The text of a type that has quotes is as it is, and so is a NULL.
	var values map[string]string
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT {m:Map(String, String)}", StringParameter("m", `{'a\'b':'c\\d\te'}`)).Scan(&values))
	require.Equal(t, map[string]string{"a'b": "c\\d\te"}, values)
	for _, chType := range []string{"Nullable(String)", "LowCardinality(Nullable(String))"} {
		null := new(string)
		require.NoError(t, conn.QueryRow(t.Context(), "SELECT {n:"+chType+"}", StringParameter("n", `\N`)).Scan(&null))
		require.Nil(t, null)
	}

	// One that is made by hand, with an escape that is not of this package.
	var got string
	byHand := func() Setting { return Setting{Name: "s", Value: `'\x41'`, Custom: true} }
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT {s:String}", byHand).Scan(&got))
	require.Equal(t, "A", got)
}
