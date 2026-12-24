package errcases

type EnumMapKey struct {
	V map[string]int8 `db:"v" chtype:"Map(Enum8('a' = 1), Int8)"`
}
