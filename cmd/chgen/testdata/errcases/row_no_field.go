package errcases

type RowNoFieldType struct {
	A int8
}

//chgen:row RowNoFieldType
type RowNoField struct {
	A int8 `db:"a" chtype:"Int8"`
	B int8 `db:"b" chtype:"Int8"`
}
