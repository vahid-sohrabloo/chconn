package errcases

type EnumMapScore struct {
	Kinds map[string]**int8
}

type MapTupleEnumMap struct {
	V map[string]EnumMapScore `db:"v" chtype:"Map(String, Tuple(Map(String, Nullable(Enum8('a' = 1)))))"`
}
