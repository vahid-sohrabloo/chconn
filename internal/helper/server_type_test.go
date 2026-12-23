package helper

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/vahid-sohrabloo/chconn/v3/shared"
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

func TestVariantOrderIs(t *testing.T) {
	versions := [][2]uint64{{23, 1}, {24, 8}, {25, 3}, {25, 8}, {26, 1}, {26, 3}, {26, 5}, {26, 8}}
	for typ, want := range map[string][2]int{ // the first and last of versions
		"Array(Variant(Tuple(a UInt8), Tuple(from UInt8)))":              {0, 5},
		"Map(String, Variant(Tuple(`from` UInt8), Tuple(a UInt8)))":      {7, 7},
		"Array(Variant(Tuple(a UInt8), Tuple(select UInt8)))":            {0, 3},
		"Array(Variant(Tuple(`select` UInt8), Tuple(a UInt8)))":          {5, 7},
		"Array(Variant(Int8, Tuple(from UInt8)))":                        {0, 7},
		"Array(Variant(JSON(a UInt8), JSON(skip UInt8)))":                {0, 1},
		"Array(Variant(JSON(`skip` Array(UInt8)), JSON(a UInt8)))":       {3, 7},
		"Array(Variant(JSON(SKIP a), JSON(a UInt8)))":                    {0, 7},
		"Array(Variant(Enum8('a' = 1), Enum8('from' = 1), Tuple(Int8)))": {0, 7},
	} {
		for i, v := range versions {
			from, to := NameVersions(&shared.ServerInfo{MajorVersion: v[0], MinorVersion: v[1]})
			assert.Equal(t, want[0] <= i && i <= want[1], VariantOrderIs([]byte(typ), from, to), "%s %v", typ, v)
		}
	}
	from, to := NameVersions(nil)
	assert.Equal(t, [2]int{0, 3}, [2]int{from, to})
}

// 24.8 writes a typed path skip without quotes, and the keyword in capitals.
func TestQuoteSkips(t *testing.T) {
	for typ, want := range map[string]string{
		"JSON(skip UInt8)": "JSON(`skip` UInt8)",
		"JSON(a Int8, Skip Array(UInt8), SKIP skip, SKIP REGEXP 'skip (')": "JSON(a Int8, `Skip` Array(UInt8), SKIP skip, SKIP REGEXP 'skip (')",
		"Array(Tuple(skip Map(String, JSON(skip UInt8))))":                 "Array(Tuple(skip Map(String, JSON(`skip` UInt8))))",
		"JSON(SKIP Array(UInt8), a UInt8)":                                 "JSON(`SKIP` Array(UInt8), a UInt8)",
		"JSON(SKIP `a(b)`)":                                                "JSON(SKIP `a(b)`)",
		"JSON(`skip` UInt8, `from` Int8)":                                  "JSON(`skip` UInt8, `from` Int8)",
		"JSON(`from` Int8, SKIP UInt8)":                                    "JSON(`from` Int8, SKIP UInt8)",
		"Tuple(skip UInt8)":                                                "Tuple(skip UInt8)",
		"JSON(max_dynamic_paths=8, skip UInt8)":                            "JSON(max_dynamic_paths=8, `skip` UInt8)",
	} {
		assert.Equal(t, want, string(QuoteSkips([]byte(typ))), typ)
	}
}
