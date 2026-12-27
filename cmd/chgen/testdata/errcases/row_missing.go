package errcases

//chgen:row NoSuchRow
type RowMissing struct {
	A int8 `db:"a" chtype:"Int8"`
}
