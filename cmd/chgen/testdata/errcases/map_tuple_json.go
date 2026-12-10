package errcases

import "encoding/json"

type JSONScore struct {
	Col1 json.RawMessage
	Col2 float32
}

type MapTupleJSON struct {
	V map[string]JSONScore `db:"v" chtype:"Map(String, Tuple(JSON, Float32))"`
}
