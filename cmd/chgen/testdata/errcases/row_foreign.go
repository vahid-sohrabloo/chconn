package errcases

import "time"

type RowForeignType time.Time

//chgen:row RowForeignType
type RowForeign struct {
	wall uint64 `db:"wall" chtype:"UInt64"`
}
