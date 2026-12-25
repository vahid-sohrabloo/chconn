package chconn

import (
	"strconv"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
)

// Setting is a setting for the clickhouse query.
//
// The list of setting is here: https://clickhouse.com/docs/en/operations/settings/settings/
// Some of settings doesn't have effect. for example `http_zlib_compression_level`
// because chconn use TCP connection to send data not HTTP.
type Setting struct {
	Name, Value                 string
	Important, Custom, Obsolete bool
}

const (
	settingFlagImportant = 0x01
	settingFlagCustom    = 0x02
	settingFlagObsolete  = 0x04
)

// Settings is a list of settings for the clickhouse query.
type Settings []Setting

func (st Setting) write(w *readerwriter.Writer) {
	w.String(st.Name)

	var flag uint8
	if st.Important {
		flag |= settingFlagImportant
	}
	if st.Custom {
		flag |= settingFlagCustom
	}
	if st.Obsolete {
		flag |= settingFlagObsolete
	}
	w.Uint8(flag)

	w.String(st.Value)
}

func (s Settings) write(w *readerwriter.Writer) {
	for _, st := range s {
		st.write(w)
	}
}

// Parameters is a list of params for the clickhouse query.
type Parameters struct {
	params []Setting
}

// Parameter is a function that returns a [Setting] for use in parameterized queries.
type Parameter func() Setting

// NewParameters creates a new [Parameters] from the given parameter functions.
func NewParameters(input ...Parameter) *Parameters {
	params := make([]Setting, len(input))
	for i, p := range input {
		params[i] = p()
	}
	return &Parameters{
		params: params,
	}
}

// IntParameter get int query parameter.
func IntParameter[T ~int | ~int8 | ~int16 | ~int32 | ~int64](name string, v T) Parameter {
	return func() Setting {
		return Setting{
			Name:   name,
			Value:  "'" + strconv.FormatInt(int64(v), 10) + "'",
			Custom: true,
		}
	}
}

// IntSliceParameter get int query parameter.
func IntSliceParameter[T ~int | ~int8 | ~int16 | ~int32 | ~int64](name string, v []T) Parameter {
	return func() Setting {
		var b strings.Builder
		b.WriteString("[")
		for i, v := range v {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(strconv.FormatInt(int64(v), 10))
		}
		b.WriteString("]")
		return Setting{
			Name:   name,
			Value:  "'" + b.String() + "'",
			Custom: true,
		}
	}
}

// UintParameter get uint query parameter.
func UintParameter[T ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64](name string, v T) Parameter {
	return func() Setting {
		return Setting{
			Name:   name,
			Value:  "'" + strconv.FormatUint(uint64(v), 10) + "'",
			Custom: true,
		}
	}
}

// UintSliceParameter get uint slice query parameter.
func UintSliceParameter[T ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64](name string, v []T) Parameter {
	return func() Setting {
		var b strings.Builder
		b.WriteString("[")
		for i, v := range v {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(strconv.FormatUint(uint64(v), 10))
		}
		b.WriteString("]")

		return Setting{
			Name:   name,
			Value:  "'" + b.String() + "'",
			Custom: true,
		}
	}
}

// Float32Parameter get float32 query parameter.
func Float32Parameter[T ~float32](name string, v T) Parameter {
	return func() Setting {
		return Setting{
			Name:   name,
			Value:  "'" + strconv.FormatFloat(float64(v), 'f', -1, 32) + "'",
			Custom: true,
		}
	}
}

// Float32SliceParameter get float32 slice query parameter.
func Float32SliceParameter[T ~float32](name string, v []T) Parameter {
	return func() Setting {
		var b strings.Builder
		b.WriteString("[")
		for i, v := range v {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(strconv.FormatFloat(float64(v), 'f', -1, 32))
		}
		b.WriteString("]")

		return Setting{
			Name:   name,
			Value:  "'" + b.String() + "'",
			Custom: true,
		}
	}
}

// Float64Parameter get float64 query parameter.
func Float64Parameter[T ~float64](name string, v T) Parameter {
	return func() Setting {
		return Setting{
			Name:   name,
			Value:  "'" + strconv.FormatFloat(float64(v), 'f', -1, 64) + "'",
			Custom: true,
		}
	}
}

// Float64SliceParameter get float64 slice query parameter.
func Float64SliceParameter[T ~float64](name string, v []T) Parameter {
	return func() Setting {
		var b strings.Builder
		b.WriteString("[")
		for i, v := range v {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(strconv.FormatFloat(float64(v), 'f', -1, 64))
		}
		b.WriteString("]")

		return Setting{
			Name:   name,
			Value:  "'" + b.String() + "'",
			Custom: true,
		}
	}
}

var slashes = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

func addSlashes(str string) string {
	return slashes.Replace(str)
}

// unquote returns what is in the quotes of addSlashes.
func unquote(s string) (text string, ok bool) {
	if len(s) < 2 || s[0] != '\'' || s[len(s)-1] != '\'' {
		return "", false
	}
	s = s[1 : len(s)-1]
	if strings.IndexByte(s, '\\') < 0 {
		return s, true
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
		}
		b = append(b, s[i])
	}
	return string(b), true
}

// StringParameter get string query parameter. The server gets v as it is, with any
// character, where the query has a type such as String for it. For an Array, a Tuple or a
// Map, v is its text in SQL, and \N is the NULL of a Nullable type.
func StringParameter(name, v string) Parameter {
	return func() Setting {
		return Setting{
			Name:   name,
			Value:  "'" + addSlashes(v) + "'",
			Custom: true,
		}
	}
}

// StringSliceParameter get string array query parameter.
func StringSliceParameter(name string, v []string) Parameter {
	return func() Setting {
		var b strings.Builder
		b.WriteString("[")
		for i, v := range v {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString("'" + addSlashes(v) + "'")
		}
		b.WriteString("]")
		return Setting{
			Name:   name,
			Value:  "'" + addSlashes(b.String()) + "'",
			Custom: true,
		}
	}
}

// skipSettings reads and discards a settings block from the reader.
// Settings are serialized as repeated (name, flags, value) tuples,
// terminated by an empty name string.
func skipSettings(r *readerwriter.Reader) error {
	for {
		name, err := r.String()
		if err != nil {
			return err
		}
		if name == "" {
			return nil
		}
		// skip flags (uint8)
		if _, err := r.ReadByte(); err != nil {
			return err
		}
		// skip value (string)
		if _, err := r.String(); err != nil {
			return err
		}
	}
}

// Params returns the underlying list of settings for the parameters.
func (p *Parameters) Params() []Setting {
	return p.params
}

func (p *Parameters) hasParam() bool {
	return p != nil && len(p.params) > 0
}

func (p *Parameters) write(w *readerwriter.Writer, query string) {
	if p == nil {
		return
	}
	for _, st := range p.params {
		// Another escape, in a value that is made by hand, is for the server.
		if text, ok := unquote(st.Value); ok && "'"+addSlashes(text)+"'" == st.Value {
			st.Value = "'" + addSlashes(helper.ParameterText(query, st.Name, text)) + "'"
		}
		st.write(w)
	}
}
