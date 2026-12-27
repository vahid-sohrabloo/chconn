package chgentest

// ShardEventRow is Event with the tags of another table.
//
//chgen:name ShardEventColumns
//chgen:row Event
//go:generate go tool chgen columns --input row_model.go
type ShardEventRow struct {
	ID   uint64 `db:"id" chtype:"UInt64"`
	Name string `db:"name" chtype:"String"`
}
