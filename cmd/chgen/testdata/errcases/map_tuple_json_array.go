package errcases

import "encoding/json"

type JSONArrayScore struct {
	Col1 []json.RawMessage
	Col2 float32
}

type MapTupleJSONArray struct {
	V map[string]JSONArrayScore `db:"v" chtype:"Map(String, Tuple(Array(JSON), Float32))"`
}
