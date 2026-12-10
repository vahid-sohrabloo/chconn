package chgentest

// ModelScore is a Map's Tuple value: chconn's Tuple2 needs the untagged
// fields Col1 and Col2.
type ModelScore struct {
	Col1 string
	Col2 float32
}

// TupleValueModel covers Map columns with a positional and a named Tuple value.
//
//go:generate go tool chgen columns --input tuple_value_model.go
type TupleValueModel struct {
	ID     uint64                `db:"id" chtype:"UInt64"`
	Scores map[string]ModelScore `db:"scores" chtype:"SimpleAggregateFunction(maxMap, Map(String, Tuple(String, Float32)))"`
	Ranks  map[string]ModelScore `db:"ranks" chtype:"Map(LowCardinality(String), Tuple(name String, score Float32))"`
}
