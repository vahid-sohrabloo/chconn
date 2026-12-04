package chgentest

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNamedEventColumns_HandWrittenWrite(t *testing.T) {
	t.Parallel()
	cols := NewNamedEventColumns()
	cols.Write(&Event{ID: 7, Name: "a"})
	assert.Equal(t, NamedEventRow{ID: 7, Name: "a"}, cols.Read(0))
	assert.Equal(t, "INSERT INTO t (id, name) VALUES", cols.InsertQuery("t"))
}
