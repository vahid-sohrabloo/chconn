package errcases

type BadUnder Missing

type UnresolvedUnder struct {
	V BadUnder `db:"v" chtype:"UInt64" chconv:"encodeAny"`
}

func encodeAny(v any) uint64 { return 0 }
