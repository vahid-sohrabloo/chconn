package errcases

type RowBlankType struct{ A int16 }

//chgen:row RowBlankType
type _ struct {
	A int8 `db:"a" chtype:"Int8"`
}
