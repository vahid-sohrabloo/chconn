package errcases

type OneScore struct {
	Col1 string
}

type MapTupleSize struct {
	V map[string]OneScore `db:"v" chtype:"Map(String, Tuple(String))"`
}
