package chgentest

import "github.com/vahid-sohrabloo/chconn/v3/types"

type ModelScore struct {
	Col1 string
	Col2 float32
}

// ModelStat has more than five fields, with names and tags, and one without a
// column.
type ModelStat struct {
	ModelName string `db:"name"`
	Note      string `db:"-"`
	Clicks    uint64 `json:"c"`
	Rate      *float32
	Tags      []string
	Limits    []*int32
	Kind      string
	Point     types.Point
}

type ModelOne struct{ Only int8 }

// TupleValueModel covers Map columns with a Tuple value.
//
//go:generate go tool chgen columns --input tuple_value_model.go
type TupleValueModel struct {
	ID     uint64                `db:"id" chtype:"UInt64"`
	Scores map[string]ModelScore `db:"scores" chtype:"SimpleAggregateFunction(maxMap, Map(String, Tuple(String, Float32)))"`
	Ranks  map[string]ModelScore `db:"ranks" chtype:"Map(LowCardinality(String), Tuple(name String, score Float32))"`
	Stats  map[string]ModelStat  `db:"stats" chtype:"Map(String, Tuple(name String, clicks UInt64, rate Nullable(Float32), tags Array(String), limits Array(Nullable(Int32)), kind LowCardinality(String), point Point))"` //nolint:lll // a tag is one line
	Ones   map[int8]ModelOne     `db:"ones" chtype:"Map(Int8, Tuple(only Int8))"`
}
