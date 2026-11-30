package errcases

type ConvTypeOneWay struct {
	V int32 `db:"v" chtype:"String" chconv:"string"`
}
