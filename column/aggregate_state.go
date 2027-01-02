package column

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
)

const aggregateFunctionStr = "AggregateFunction("

// notState is the size of bytes that no state starts with. It stays negative
// with the sizes of the parts before it added.
const notState = math.MinInt32

// aggregateState is how a String column reads and writes the states of an
// AggregateFunction type, each of them a value. The server writes them one
// after another with no lengths, so a state can only be read when its function
// tells where it ends.
type aggregateState struct {
	function string
	// size returns how many bytes the state that starts with b has at least. b
	// is whole when that is len(b), and not a state when that is negative. It is nil for a function that is not known.
	size func(b []byte) int
}

func isAggregateFunction(chType []byte) bool {
	return bytes.HasPrefix(chType, []byte(aggregateFunctionStr)) && chType[len(chType)-1] == ')'
}

func newAggregateState(chType []byte) (*aggregateState, error) {
	args, err := helper.TypesInParentheses(chType[len(aggregateFunctionStr) : len(chType)-1])
	if err != nil {
		return nil, fmt.Errorf("aggregate function invalid types: %w", err)
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("aggregate function without a name: %s", chType)
	}
	s := &aggregateState{function: string(args[0].ChType)}
	switch {
	case s.function == "count":
		s.size = uvarintSize
	case len(args) == 2:
		s.size = stateSize(s.function, args[1].ChType)
	}
	return s, nil
}

// stateSize returns the size of the states of a function of one argument.
func stateSize(function string, arg []byte) func(b []byte) int {
	if helper.IsLowCardinality(arg) {
		return stateSize(function, arg[helper.LenLowCardinalityStr:len(arg)-1])
	}
	if helper.IsNullable(arg) {
		// A byte tells whether there was a value that is not NULL.
		return afterFlag(stateSize(function, arg[helper.LenNullableStr:len(arg)-1]))
	}
	switch function {
	case "sum":
		if n := sumSize(arg); n > 0 {
			return ofSize(n)
		}
	case "avg":
		if n := sumSize(arg); n > 0 {
			return func(b []byte) int {
				if len(b) < n {
					return n
				}
				return n + uvarintSize(b[n:])
			}
		}
	case "min", "max", "any", "anyLast":
		if helper.IsString(arg) {
			return stringStateSize
		}
		if n := valueSize(arg); n > 0 {
			return afterFlag(ofSize(n))
		}
	}
	return nil
}

func ofSize(n int) func(b []byte) int {
	return func([]byte) int { return n }
}

// afterFlag is a byte, and what size is of when that is not 0.
func afterFlag(size func(b []byte) int) func(b []byte) int {
	if size == nil {
		return nil
	}
	return func(b []byte) int {
		if len(b) == 0 || b[0] == 0 {
			return 1
		}
		return 1 + size(b[1:])
	}
}

func uvarintSize(b []byte) int {
	for i, v := range b {
		switch {
		case i == binary.MaxVarintLen64-1 && v > 1:
			return notState // more than 64 bits
		case v < 0x80:
			return i + 1
		}
	}
	return len(b) + 1
}

// stringStateSize is of a length of 4 bytes, negative for no value, and the string.
func stringStateSize(b []byte) int {
	if len(b) < 4 {
		return 4
	}
	n := int64(max(0, int32(binary.LittleEndian.Uint32(b))))
	// The flag of a Nullable is added to it.
	if 1+4+n > math.MaxInt {
		return notState
	}
	return 4 + int(n)
}

// sumSize returns the size of a sum of values of chType, or 0.
func sumSize(chType []byte) int {
	n := valueSize(chType)
	switch {
	case n == 0:
		return 0
	case bytes.HasPrefix(chType, []byte("Decimal")), helper.IsDateTime64(chType), helper.IsTime64(chType):
		return max(n, Int128Size)
	}
	return max(n, Int64Size)
}

// checkInsert returns an error when v is not one state: the server would take
// what follows it as a part of it.
func (s *aggregateState) checkInsert(v []byte) error {
	if len(v) == 0 {
		//nolint:err113
		return fmt.Errorf("an empty value is not a state of %s", s.function)
	}
	if s.size == nil {
		return nil
	}
	n := 0
	for {
		size := s.size(v[:n])
		if size == n {
			break
		}
		if size < 0 {
			return s.errNotState()
		}
		if size > len(v) {
			//nolint:err113
			return fmt.Errorf("a state of %s has at least %d bytes, got %d", s.function, size, len(v))
		}
		n = size
	}
	if n != len(v) {
		//nolint:err113
		return fmt.Errorf("a state of %s has %d bytes, got %d", s.function, n, len(v))
	}
	return nil
}

func (s *aggregateState) errNotState() error {
	//nolint:err113
	return fmt.Errorf("the value is not a state of %s", s.function)
}

func (s *aggregateState) errUnknownSize() error {
	//nolint:err113
	return fmt.Errorf("can't read a state of %s: select CAST(column AS String) for the state,"+
		" or finalizeAggregation(column) for its result", s.function)
}

// readStates reads num states.
func (c *StringBase[T]) readStates(num int) error {
	if c.state.size == nil && num > 0 {
		return c.state.errUnknownSize()
	}
	c.bareNext = true
	c.Reset()
	// Each state takes at least a byte.
	if err := c.r.CheckLen(num, 1); err != nil {
		return fmt.Errorf("error read aggregate state: %w", err)
	}
	for range num {
		start := len(c.vals)
		for {
			n := len(c.vals) - start
			size := c.state.size(c.vals[start:])
			if size == n {
				break
			}
			if size < 0 {
				return fmt.Errorf("error read aggregate state: %w", c.state.errNotState())
			}
			if err := c.r.CheckLen(size-n, 1); err != nil {
				return fmt.Errorf("error read aggregate state: %w", err)
			}
			// Grow as the bytes arrive, as readValue does.
			read := min(size-n, maxStringChunk)
			c.vals = slices.Grow(c.vals, read)[:start+n+read]
			if _, err := c.r.Read(c.vals[start+n:]); err != nil {
				// == on purpose, as in readValue.
				if err == io.EOF && start+n > 0 {
					err = io.ErrUnexpectedEOF
				}
				return fmt.Errorf("error read aggregate state: %w", err)
			}
		}
		c.pos = append(c.pos, stringPos{start: start, end: len(c.vals)})
		c.numRow++
	}
	return nil
}

// statesFromBytes is ReadFromBytes of states.
func (c *StringBase[T]) statesFromBytes(num int, data []byte) (int, error) {
	if c.state.size == nil && num > 0 {
		return 0, c.state.errUnknownSize()
	}
	c.bareNext = true
	c.Reset()
	c.pos = slices.Grow(c.pos[:0], num)
	off := 0
	for i := range num {
		n := 0
		for {
			size := c.state.size(data[off : off+n])
			if size == n {
				break
			}
			if size < 0 {
				return 0, fmt.Errorf("aggregate state column %q: row %d: %w", c.columnHeader.Name, i, c.state.errNotState())
			}
			if size > len(data)-off {
				return 0, fmt.Errorf("aggregate state column %q: row %d: %w", c.columnHeader.Name, i, io.ErrUnexpectedEOF)
			}
			n = size
		}
		c.pos = append(c.pos, stringPos{start: off, end: off + n})
		off += n
	}
	c.vals = data[:off:off] // cap==len, as in ReadFromBytes
	c.aliased = true
	c.numRow = num
	return off, nil
}

// writeStates writes the values with no lengths.
func (c *StringBase[T]) writeStates(w io.Writer) (int64, error) {
	if len(c.pos) == 0 {
		return 0, nil
	}
	buf := c.vals
	if c.bare {
		buf = buf[:c.pos[len(c.pos)-1].end]
	} else {
		buf = c.writeBuf[:0]
		for _, p := range c.pos {
			buf = append(buf, c.vals[p.start:p.end]...)
		}
		c.writeBuf = buf
	}
	n, err := w.Write(buf)
	return int64(n), err
}
