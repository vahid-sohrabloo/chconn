package testdata

// TupleAddress is a struct for Tuple sub-columns.
type TupleAddress struct {
	City    string `db:"city" chtype:"String"`
	ZipCode int32  `db:"zip_code" chtype:"Int32"`
}

// TuplePhone is a struct for Nested sub-columns.
type TuplePhone struct {
	Number string `db:"number" chtype:"String"`
	Type   int8   `db:"type" chtype:"Int8"`
}

// TupleScore is a Map's Tuple value; chconn's Tuple2 needs untagged Col1 and Col2.
type TupleScore struct {
	Col1 string
	Col2 float32
}

type TupleCode struct {
	Col1 byte
	Col2 float32
}

type TupleScores map[string]TupleScore

type TupleGroup struct {
	Col1 map[string]TupleScore
	Col2 float32
}

//go:generate go tool chgen columns
type TupleModel struct {
	Name    string                `db:"name" chtype:"String"`
	Address TupleAddress          `db:"address" chtype:"Tuple(city String, zip_code Int32)"`
	Phones  []TuplePhone          `db:"phones" chtype:"Nested(number String, type Int8)"`
	Scores  map[string]TupleScore `db:"scores" chtype:"SimpleAggregateFunction(maxMap, Map(String, Tuple(String, Float32)))"`
	Ranks   map[string]TupleScore `db:"ranks" chtype:"Map(LowCardinality(String), Tuple(name String, score Float32))"`
	Codes   map[string]TupleCode  `db:"codes" chtype:"Map(String, Tuple(\"code id\" UInt8, score Float32))"`
	Groups  map[string]TupleGroup `db:"groups" chtype:"Map(String, Tuple(Map(String, Tuple(String, Float32)), Float32))"`
	Defined TupleScores           `db:"defined" chtype:"Map(String, Tuple(String, Float32))"`
}
