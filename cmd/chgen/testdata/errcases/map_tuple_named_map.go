package errcases

type InnerScore struct {
	Col1 string
	Col2 float32
}

type InnerScores map[string]InnerScore

type OuterScore struct {
	Col1 InnerScores
	Col2 float32
}

type MapTupleNamedMap struct {
	V map[string]OuterScore `db:"v" chtype:"Map(String, Tuple(Map(String, Tuple(String, Float32)), Float32))"`
}
