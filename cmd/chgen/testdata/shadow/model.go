// Package shadow has funcs with the names of predeclared types.
package shadow

func int32(s string) int64 { return int64(len(s)) }

func int16(v float64) uint64 { return uint64(v * 100) }

// Model is written with these funcs.
type Model struct {
	Len   string  `db:"len" chtype:"Int64" chconv:"int32"`
	Cents float64 `db:"cents" chtype:"UInt64" chconv:"int16"`
}
