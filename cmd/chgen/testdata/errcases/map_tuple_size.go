package errcases

// OneScore has one field, and chconn has no typed Tuple column for a struct of one.
type OneScore struct {
	Col1 string
}

type MapTupleSize struct {
	V map[string]OneScore `db:"v" chtype:"Map(String, Tuple(String))"`
}
