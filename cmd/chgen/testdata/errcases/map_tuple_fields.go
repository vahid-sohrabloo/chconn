package errcases

// NamedScore has field names chconn's Tuple2 cannot use.
type NamedScore struct {
	Name  string
	Score float32
}

type MapTupleFields struct {
	V map[string]NamedScore `db:"v" chtype:"Map(String, Tuple(String, Float32))"`
}
