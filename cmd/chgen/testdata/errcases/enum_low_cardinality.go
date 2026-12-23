package errcases

type EnumLowCardinality struct {
	V *int8 `db:"v" chtype:"LowCardinality(Enum8('a' = 1))"`
}
