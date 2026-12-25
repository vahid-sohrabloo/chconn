package errcases

type TupleKey struct{ Col1 int8 }

type MapTupleKey struct {
	V map[TupleKey]string `db:"v" chtype:"Map(Tuple(Int8), String)"`
}
