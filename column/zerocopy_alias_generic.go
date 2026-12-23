//go:build !amd64 && !arm64

package column

import "github.com/vahid-sohrabloo/chconn/v3/internal/helper"

// readFromBytesAlias copies into an aligned heap slice (avoiding unaligned loads
// on non-amd64/arm64 arches) and turns its numbers around on big-endian CPUs.
func (c *Base[T]) readFromBytesAlias(num int, data []byte) {
	if num == 0 {
		c.values = nil
		return
	}
	c.values = helper.ResetSlice(c.values, num, true)
	copy(helper.ConvertToByte(c.values, c.size), data)
	c.readBufferHook()
}
