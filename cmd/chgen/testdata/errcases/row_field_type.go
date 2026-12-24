package errcases

type RowFieldTypeOther struct {
	A int16
}

//chgen:row RowFieldTypeOther
type RowFieldType struct {
	A int8 `db:"a" chtype:"Int8"`
}
