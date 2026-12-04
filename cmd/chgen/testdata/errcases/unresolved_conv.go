package errcases

type UnresolvedConv struct {
	V Missing `db:"v" chtype:"UInt64" chconv:"encodeMissing"`
}

func encodeMissing(v Missing) uint64 { return 0 }
