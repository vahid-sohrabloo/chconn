package testdata

// Event is the source type a hand-written Write maps from.
type Event struct {
	ID   uint64
	Name string
}

// EventRow names its generated struct EventColumns, which declares Write by
// hand, so chgen leaves its own Write out.
//
//chgen:name EventColumns
//go:generate go tool chgen columns
type EventRow struct {
	ID   uint64 `db:"id" chtype:"UInt64"`
	Name string `db:"name" chtype:"LowCardinality(String)"`
}

func (t *EventColumns) Write(e *Event) {
	t.ID.Append(e.ID)
	t.Name.Append(e.Name)
}
