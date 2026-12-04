package errcases

//chgen:name SharedColumns
type NameDupA struct {
	A int8 `db:"a" chtype:"Int8"`
}

//chgen:name SharedColumns
type NameDupB struct {
	A int8 `db:"a" chtype:"Int8"`
}
