package helper

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParameterType(t *testing.T) {
	for query, want := range map[string]string{
		"SELECT {s:String}": "String",
		"SELECT { s /* a */ : Array/* b */ ( String ) }":               "Array(String)",
		"SELECT {t:Array(String)}, {s:String}":                         "String",
		"SELECT {ss:Array(String)}, {s:String}":                        "String",
		"SELECT '{s:A}''{s:B}\\'{s:C}', {s:String}":                    "String",
		"SELECT `{s:A}`, \"{s:B}\", {s:String}":                        "String",
		"SELECT $a${s:A}$$ $b$ $a$, $${s:B}$$, {s:String}":             "String",
		"SELECT /* {s:A} /* {s:B} */ {s:C} */ {s:String}":              "String",
		"SELECT # {s:A}\n #! {s:B}\n -- {s:C}\n // {s:D}\n {s:String}": "String",
		"SELECT {s:Enum8('} a' = 1)}":                                  "Enum8('} a'=1)",
		"SELECT map('a', 1), {s:String":                                "String",
		"SELECT $ {s:String}":                                          "String",
		"SELECT 1 AS x$$, {s:String}, $${s:A}$$":                       "String",
		"SELECT $a-b${s:A}$a-b$, {s:String}":                           "String",
		"SELECT {t:String}":                                            "",
		"SELECT '{s:String}":                                           "",
		"SELECT /* {s:String}":                                         "",
		"SELECT -- {s:String}":                                         "",
		"":                                                             "",
		strings.Repeat("{", 1_000_000) + "{s:String}":                  "String",
	} {
		require.Equal(t, want, parameterType(query, "s"), query)
	}
}

func TestParameterText(t *testing.T) {
	const text = "a\\b\tc"
	for chType, escaped := range map[string]bool{
		"String": true, "Nullable(String)": true, "LowCardinality(Nullable(String))": true, "FixedString(5)": true,
		"SimpleAggregateFunction(any, String)": true, "SimpleAggregateFunction(f(1, 2), Array(String))": false,
		"SimpleAggregateFunction(maxMap, Map(String, UInt64))": false,
		"Array (String)": false, "Tuple(a String)": false, "Map(String, String)": false, "Identifier": false,
	} {
		want := text
		if escaped {
			want = `a\\b\tc`
		}
		require.Equal(t, want, ParameterText("SELECT {s:"+chType+"}", "s", text), chType)
	}
	require.Equal(t, `\N`, ParameterText("SELECT {s:LowCardinality(Nullable(String))}", "s", `\N`))
	require.Equal(t, `\\N`, ParameterText("SELECT {s:String}", "s", `\N`))
	require.Equal(t, text, ParameterText("SELECT 1", "s", text))
}
