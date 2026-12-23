package helper

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A type that is not whole is no panic, and is left for the parser to refuse.
func TestServerTypeNotWhole(t *testing.T) {
	for _, s := range []string{"", "`", "``", "`a", "'", `'\`, "`\\", "Variant(", "Variant(`", "Enum8(a", ")", "a)b", "Tuple(`a` ,"} {
		assert.NotPanics(t, func() { ServerType([]byte(s)) }, s)
	}
	assert.Equal(t, "a)b", string(ServerType([]byte("a)b"))))
}

// The names are of toTypeName on 24.8, 25.8, 26.3 and 26.8.
func TestTypeNames(t *testing.T) {
	const v268 = "JSON(`a.select` UInt8, `from` String, `skip` UInt8, SKIP `a.from`, SKIP `select`, SKIP `values`, SKIP skip)"
	v258 := "JSON(`a.select` UInt8, from String, `skip` UInt8, SKIP `a.from`, SKIP select, SKIP values, SKIP skip)"
	for typ, want := range map[string][]string{
		"UInt8": nil, "Tuple(a UInt8, `table` String)": nil, "Tuple(skip UInt8, `from_` UInt8)": nil,
		"Enum8('`from`' = 1, 'select ' = 2)": nil,
		"Array(Tuple(From UInt8))": {
			"Array(Tuple(From UInt8))", "Array(Tuple(From UInt8))",
			"Array(Tuple(From UInt8))", "Array(Tuple(`From` UInt8))",
		},
		"Nested(`select` Tuple(values Int8))": {
			"Nested(select Tuple(values Int8))", "Nested(select Tuple(values Int8))",
			"Nested(`select` Tuple(values Int8))", "Nested(`select` Tuple(`values` Int8))",
		},
		v258: {
			"JSON(`a.select` UInt8, from String, skip UInt8, SKIP `a.from`, SKIP select, SKIP values, SKIP skip)", v258,
			"JSON(`a.select` UInt8, from String, `skip` UInt8, SKIP `a.from`, SKIP `select`, SKIP values, SKIP skip)", v268,
		},
	} {
		var got []string
		for _, name := range TypeNames([]byte(typ)) {
			got = append(got, string(name))
		}
		assert.Equal(t, want, got, typ)
	}
	assert.Equal(t, v268, string(ServerType([]byte(v268))))
	assert.Equal(t, v258, string(ServerType([]byte(v258))))
}

func TestVariantOrderVaries(t *testing.T) {
	for typ, want := range map[string]bool{
		"Array(Variant(Tuple(from UInt8), Tuple(a UInt8)))":                               true,
		"Map(String, Variant(Tuple(from UInt8), Tuple(select UInt8)))":                    true,
		"Tuple(x Variant(Tuple(z Tuple(values UInt8)), Tuple(z Tuple(a UInt8))))":         true,
		"Array(Variant(Tuple(from UInt8), String))":                                       false,
		"Array(Variant(Tuple(`table` UInt8), Tuple(a UInt8)))":                            false,
		"Tuple(from Variant(String, UInt8))":                                              false,
		"Variant(Array(Variant(JSON(`skip` UInt8), JSON(a UInt8))), Tuple(values UInt8))": true,
	} {
		assert.Equal(t, want, VariantOrderVaries([]byte(typ)), typ)
	}
}
