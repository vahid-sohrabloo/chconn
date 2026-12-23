package errcases

type EnumKeyScore struct {
	N int8
}

type MapTupleEnumKey struct {
	V map[int16]EnumKeyScore `db:"v" chtype:"Map(Enum8('a' = 1), Tuple(Int8))"`
}
