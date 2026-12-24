package errcases

type NullableCounts struct {
	Counts []map[string]*int8
}

type ArrayMapNullable struct {
	V map[string]NullableCounts `db:"v" chtype:"Map(String, Tuple(Array(Map(String, Nullable(Int8)))))"`
}
