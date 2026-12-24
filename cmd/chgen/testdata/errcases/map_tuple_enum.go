package errcases

type EnumScore struct {
	Kind **int8
}

type MapTupleEnum struct {
	V map[string]EnumScore `db:"v" chtype:"Map(String, Tuple(Nullable(Enum8('a' = 1))))"`
}
