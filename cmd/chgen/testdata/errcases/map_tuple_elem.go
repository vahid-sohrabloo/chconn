package errcases

// IntScore has a Col2 that cannot map to Float32.
type IntScore struct {
	Col1 string
	Col2 int32
}

type MapTupleElem struct {
	V map[string]IntScore `db:"v" chtype:"Map(String, Tuple(String, Float32))"`
}
