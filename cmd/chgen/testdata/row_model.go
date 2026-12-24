package testdata

// Order is the type the generated OrderShardColumns.Write takes.
type Order struct {
	ID    uint64
	Score float32
	Note  string
}

// OrderShardRow has Order's fields with the tags of another table, so its
// generated Write takes an *Order.
//
//chgen:name OrderShardColumns
//chgen:row Order
//go:generate go tool chgen columns
type OrderShardRow struct {
	ID    uint64  `db:"id" chtype:"UInt64"`
	Score float32 `db:"score" chtype:"Int32" chconv:"int32"`
}
