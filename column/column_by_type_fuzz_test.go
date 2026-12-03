package column

import "testing"

// FuzzColumnByType checks that a malformed type, as read from a corrupt
// block, returns an error instead of panicking.
func FuzzColumnByType(f *testing.F) {
	for _, chType := range []string{
		"UInt64", "Nullable(String)", "Array(LowCardinality(String))", "FixedString(3)",
		"DateTime('UTC')", "DateTime64(3, 'UTC')", "Decimal(18, 4)", "Enum8('a' = 1, 'b' = 2)",
		"Tuple(a String, `b c` UInt8)", "Map(String, Array(UInt64))", "Variant(String, UInt64)",
		"Dynamic", "JSON(a LowCardinality(String))", "SimpleAggregateFunction(sum, UInt64)",
		"Variant(,00000000000000", "Tuple(Strin,,0000000)",
	} {
		f.Add(chType)
	}
	f.Fuzz(func(t *testing.T, chType string) {
		header := ColumnHeader{Name: []byte("c"), ChType: []byte(chType)}
		// ReadBlockInto sets the type read from a block on the columns it is given.
		for _, given := range []string{
			"Tuple(a String, b UInt64)", "Variant(String, UInt64)", "Map(String, UInt64)",
			"Array(Nullable(String))", "LowCardinality(String)", "JSON(a UInt64)", "Dynamic",
			"DateTime64(3, 'UTC')", "FixedString(3)", "Enum8('a' = 1)",
		} {
			col, err := ColumnByType([]byte(given), 0, false, false, "")
			if err != nil {
				t.Fatal(err)
			}
			_ = col.SetColumnHeader(header)
		}
		col, err := ColumnByType([]byte(chType), 0, false, false, "")
		if err != nil {
			return
		}
		_ = col.SetColumnHeader(header)
	})
}
