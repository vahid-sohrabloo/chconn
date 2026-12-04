package errcases

func NewCtorTaken() {}

//chgen:name CtorTaken
type NameCtorTaken struct {
	A int8 `db:"a" chtype:"Int8"`
}
