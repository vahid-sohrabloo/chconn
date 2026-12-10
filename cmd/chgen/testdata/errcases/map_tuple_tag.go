package errcases

// TaggedScore has a tag, which chconn's Tuple2 cannot use.
type TaggedScore struct {
	Col1 string `json:"id"`
	Col2 float32
}

type MapTupleTag struct {
	V map[string]TaggedScore `db:"v" chtype:"Map(String, Tuple(String, Float32))"`
}
