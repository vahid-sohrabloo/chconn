package errcases

type RowNotStructType int8

//chgen:row RowNotStructType
type RowNotStruct struct {
	A int8 `db:"a" chtype:"Int8"`
}
