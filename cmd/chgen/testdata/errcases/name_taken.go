package errcases

type Taken struct{}

//chgen:name Taken
type NameTaken struct {
	A int8 `db:"a" chtype:"Int8"`
}
