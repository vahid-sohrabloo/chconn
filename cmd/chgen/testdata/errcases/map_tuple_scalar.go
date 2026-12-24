package errcases

type MapTupleScalar struct {
	V map[string]string `db:"v" chtype:"Map(String, Tuple(String, Float32))"`
}
