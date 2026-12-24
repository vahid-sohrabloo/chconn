package errcases

type Wide int16

type EnumWidth struct {
	V []Wide `db:"v" chtype:"Array(Enum8('a' = 1))"`
}
