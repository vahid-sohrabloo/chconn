package errcases

type row struct{ A int8 }

//chgen:row row
type RowShadow struct {
	A int8 `db:"a" chtype:"Int8"`
}
