package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNestedArrayToJSON(t *testing.T) {
	two := New[int32]().Array().Array()
	two.Append([][]int32{{1, 2}, {}, {3}})
	assert.Equal(t, `[[1,2],[],[3]]`, string(two.ToJSON(0, false, nil)))

	three := New[int32]().Array().Array().Array()
	three.Append([][][]int32{{{1}, {2}}, {}, {{3}}})
	three.Append(nil)
	three.Append([][][]int32{{{4}}})
	assert.Equal(t, `[[[1],[2]],[],[[3]]]`, string(three.ToJSON(0, false, nil)))
	assert.Equal(t, `[]`, string(three.ToJSON(1, false, nil)))
	assert.Equal(t, `[[[4]]]`, string(three.ToJSON(2, false, nil)))
}
