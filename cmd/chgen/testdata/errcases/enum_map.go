package errcases

type EnumMap struct {
	V map[string]**int8 `db:"v" chtype:"Map(String, Nullable(Enum8('a' = 1)))"`
}
