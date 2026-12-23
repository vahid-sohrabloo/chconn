package errcases

type Array4Nullable struct {
	V [][][][]*int8 `db:"v" chtype:"Array(Array(Array(Array(Nullable(Int8)))))"`
}
