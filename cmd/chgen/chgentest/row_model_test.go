package chgentest

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestShardEventColumns_WritesEvent(t *testing.T) {
	t.Parallel()
	cols := NewShardEventColumns()
	cols.Write(&Event{ID: 7, Name: "a"})
	assert.Equal(t, Event{ID: 7, Name: "a"}, cols.Read(0))
	assert.Equal(t, "INSERT INTO t (id, name) VALUES", cols.InsertQuery("t"))
}
