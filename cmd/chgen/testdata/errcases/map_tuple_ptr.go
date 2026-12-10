package errcases

type PtrScore struct {
	Col1 string
	Col2 *float32
}

type MapTuplePtr struct {
	V map[string]PtrScore `db:"v" chtype:"Map(String, Tuple(String, Nullable(Float32)))"`
}
