package errcases

type RowGenericType[T any] struct{ A int8 }

//chgen:row RowGenericType
type RowGeneric struct {
	A int8 `db:"a" chtype:"Int8"`
}
