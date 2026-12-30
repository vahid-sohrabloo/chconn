package column

import "github.com/chconn-drivers/chconn/v4/types"

// NewPoint creates a new column for the ClickHouse Point type (a tuple of two float64 coordinates).
func NewPoint() *TupleOf[types.Point] {
	return NewTupleOf[types.Point](New[float64](), New[float64]())
}
