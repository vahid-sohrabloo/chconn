package errcases

type SwappedScore struct {
	Name  string
	Title string `db:"label"`
}

type MapTupleNames struct {
	V map[string]SwappedScore `db:"v" chtype:"Map(String, Tuple(label String, name String))"`
}
