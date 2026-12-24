package errcases

type SmallScore struct{ Only int8 }

type ArrayScore struct {
	List []SmallScore
}

type MapTupleArray struct {
	V map[string]ArrayScore `db:"v" chtype:"Map(String, Tuple(Array(Tuple(Int8))))"`
}
