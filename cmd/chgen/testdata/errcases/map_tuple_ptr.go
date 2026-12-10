package errcases

// PtrScore has a pointer Col2, which chconn's Tuple2 cannot take.
type PtrScore struct {
	Col1 string
	Col2 *float32
}

type MapTuplePtr struct {
	V map[string]PtrScore `db:"v" chtype:"Map(String, Tuple(String, Nullable(Float32)))"`
}
