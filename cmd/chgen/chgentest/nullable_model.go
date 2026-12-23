package chgentest

// NullableModel covers Nullable elements in every level of Array.
//
//go:generate go tool chgen columns --input nullable_model.go
type NullableModel struct {
	List  []*int32     `db:"list" chtype:"Array(Nullable(Int32))"`
	List2 [][]*string  `db:"list2" chtype:"Array(Array(Nullable(String)))"`
	List3 [][][]*int32 `db:"list3" chtype:"Array(Array(Array(Nullable(Int32))))"`
}
