package chhttp_test

import (
	"context"
	"fmt"

	"github.com/vahid-sohrabloo/chconn/v3/chhttp"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

func Example() {
	ctx := context.Background()
	client, err := chhttp.New("https://user:password@host:8443/mydb?compress=lz4")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()

	ids, names := column.New[uint64](), column.NewString()
	ids.AppendMulti(1, 2)
	names.AppendMulti("one", "two")
	if err := client.Insert(ctx, "INSERT INTO users (id, name) VALUES", ids, names); err != nil {
		fmt.Println(err)
		return
	}

	stmt, err := client.Select(ctx, "SELECT id, name FROM users", ids, names)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer stmt.Close()
	for stmt.Next() {
		for i, id := range ids.Data() {
			fmt.Println(id, names.Row(i))
		}
	}
	if err := stmt.Err(); err != nil {
		fmt.Println(err)
		return
	}
}

func ExampleClient_InsertStream() {
	ctx := context.Background()
	client, err := chhttp.New("http://localhost:8123")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()

	stmt, err := client.InsertStream(ctx, "INSERT INTO numbers (n) VALUES")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer stmt.Close() // ends the insert when Flush was not reached
	n := column.New[uint64]()
	for block := range 10 {
		n.Reset()
		for i := range 100_000 {
			n.Append(uint64(block*100_000 + i))
		}
		if err := stmt.Write(ctx, n); err != nil {
			fmt.Println(err)
			return
		}
	}
	if err := stmt.Flush(ctx); err != nil {
		fmt.Println(err)
		return
	}
}
