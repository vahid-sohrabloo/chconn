package errcases

type Score float32

type NamedTypeScore struct {
	Col1 string
	Col2 Score
}

type MapTupleNamed struct {
	V map[string]NamedTypeScore `db:"v" chtype:"Map(String, Tuple(String, Float32))"`
}
