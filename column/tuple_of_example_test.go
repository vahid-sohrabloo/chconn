package column_test

import (
	"fmt"

	"github.com/vahid-sohrabloo/chconn/v3/column"
)

func ExampleNewTupleOf() {
	type User struct {
		ID    int64
		Name  string
		Email *string
	}
	// For a column of type Tuple(id Int64, name String, email Nullable(String))
	col := column.NewTupleOf[User](
		column.New[int64](),
		column.NewString(),
		column.NewString().Nullable(),
	)
	col.Append(User{ID: 1, Name: "Ann"})
	email := "bob@example.com"
	col.Append(User{ID: 2, Name: "Bob", Email: &email})

	for i := range col.NumRow() {
		user := col.Row(i)
		fmt.Println(user.ID, user.Name, user.Email != nil)
	}
	// Output:
	// 1 Ann false
	// 2 Bob true
}

func ExampleNewNestedOf() {
	type Phone struct {
		Number string
		Kind   int8
	}
	// For a column of type Nested(number String, kind Int8)
	col := column.NewNestedOf[Phone](column.NewString(), column.New[int8]())
	col.Append([]Phone{{"555-1", 1}, {"555-2", 2}})
	fmt.Println(col.Row(0))
	// Output:
	// [{555-1 1} {555-2 2}]
}
