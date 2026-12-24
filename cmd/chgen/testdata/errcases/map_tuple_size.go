package errcases

type ThreeScore struct {
	Name  string
	Score float32
	Skip  int8 `db:"-"`
}

type MapTupleSize struct {
	V map[string]ThreeScore `db:"v" chtype:"Map(String, Tuple(String, Float32, Int8))"`
}
