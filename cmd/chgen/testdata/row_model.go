package testdata

type Order struct {
	ID    uint64
	Score float32
	Note  string
}

// OrderShardRow is Order with the tags of another table.
//
//chgen:name OrderShardColumns
//chgen:row Order
//go:generate go tool chgen columns
type OrderShardRow struct {
	ID    uint64  `db:"id" chtype:"UInt64"`
	Score float32 `db:"score" chtype:"Int32" chconv:"int32"`
}
