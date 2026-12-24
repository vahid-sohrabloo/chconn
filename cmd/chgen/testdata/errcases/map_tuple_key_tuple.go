package errcases

type MapTupleKeyTuple struct {
	V map[TupleKey]TupleKey `db:"v" chtype:"Map(Tuple(Int8), Tuple(Int8))"`
}
