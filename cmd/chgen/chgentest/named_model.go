package chgentest

// Event is the source type NamedEventColumns.Write maps from.
type Event struct {
	ID   uint64
	Name string
}

// NamedEventRow names its generated struct NamedEventColumns, which declares
// Write by hand.
//
//chgen:name NamedEventColumns
//go:generate go tool chgen columns --input named_model.go
type NamedEventRow struct {
	ID   uint64 `db:"id" chtype:"UInt64"`
	Name string `db:"name" chtype:"LowCardinality(String)"`
}

// Write appends one Event.
func (t *NamedEventColumns) Write(e *Event) {
	t.ID.Append(e.ID)
	t.Name.Append(e.Name)
}
