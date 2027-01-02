[![Go Reference](https://pkg.go.dev/badge/github.com/chconn-drivers/chconn/v4.svg)](https://pkg.go.dev/github.com/chconn-drivers/chconn/v4)
[![codecov](https://codecov.io/gh/chconn-drivers/chconn/branch/main/graph/badge.svg)](https://codecov.io/gh/chconn-drivers/chconn)
[![Go Report Card](https://goreportcard.com/badge/github.com/chconn-drivers/chconn/v4)](https://goreportcard.com/report/github.com/chconn-drivers/chconn/v4)
[![Actions Status](https://github.com/chconn-drivers/chconn/workflows/CI/badge.svg)](https://github.com/chconn-drivers/chconn/actions)

# chconn - ClickHouse Native Protocol Driver for Go

chconn is a pure Go driver for [ClickHouse](https://clickhouse.com/) using the native TCP protocol. It is designed for high-performance, column-oriented data access with full generics support.

If you have any suggestion or comment, please feel free to open an issue.

## Benchmarks

For comparison with other Go ClickHouse drivers, see the [benchmark repository](https://github.com/vahid-sohrabloo/go-ch-benchmark) and [ch-bench results](https://github.com/go-faster/ch-bench#benchmarks).

```
name \ time/op            chconn       chgo       go-clickhouse     uptrace
TestSelect100MUint64-16    150ms      154ms           8019ms         3045ms
TestSelect10MString-16     271ms      447ms            969ms          822ms
TestInsert10M-16           198ms      514ms            561ms          304ms

name \ alloc/op           chconn       chgo       go-clickhouse     uptrace
TestSelect100MUint64-16    111kB      262kB       3202443kB        800941kB
TestSelect10MString-16    1.63MB     1.79MB        1626.51MB       241.03MB
TestInsert10M-16          26.0MB    283.7MB         1680.4MB        240.2MB

name \ allocs/op          chconn       chgo       go-clickhouse     uptrace
TestSelect100MUint64-16      35       6683       200030937       100006069
TestSelect10MString-16       49       1748        30011991        20001120
TestInsert10M-16             26         80             224              50
```

## Installation

```bash
go get github.com/chconn-drivers/chconn/v4
```

Version 3 has the import path `github.com/vahid-sohrabloo/chconn/v3`. A program can use both versions at the same time.

Requires Go 1.27 or newer.

## Moving from v3 to v4

Most programs only change the import path. The compiler finds everything else but the last two points.

- **Import path.** `github.com/vahid-sohrabloo/chconn/v3` is now `github.com/chconn-drivers/chconn/v4`,
  also for the packages in it. Run the code generator again if you use `chgen`.
- **`Tuple1` to `Tuple5` and `NewNested1` to `NewNested5` are removed.** Use `NewTupleOf` and
  `NewNestedOf` with the same struct and columns:

  ```go
  column.NewTuple2[Pair](column.NewString(), column.New[int64]())  // v3
  column.NewTupleOf[Pair](column.NewString(), column.New[int64]()) // v4
  ```

  `NewTupleOf` takes a struct with any field names, and checks them: an insert or select returns an
  error if an element has the name of another field. For `NewTuple1` use a struct with one field.
  `NewPoint` returns a `*column.TupleOf[types.Point]`.
- **The package `chhttp` is removed.** Use `chconn.Connect` or `chpool.New` with an `http://` or
  `https://` address, see [HTTP](#http).
- **These row functions are removed:**

  | v3 | v4 |
  |---|---|
  | `CollectRows`, `AppendRows` | `QueryAll`, `QueryAllWith` |
  | `CollectOneRow` | `QueryOne`, `QueryOneWith` |
  | `CollectExactlyOneRow` | `QueryExactlyOne`, `QueryExactlyOneWith` |
  | `ForEachRow` | `QueryIter`, `QueryIterWith` |
  | `RowToStructByName` | `RowTo` |
  | `RowToStructByNameLax` | `RowToLax` |
  | `RowToStructByPos` | `RowToByPos` |
  | `RowToAddrOfStructByName`, `…ByNameLax`, `…ByPos` | the same without `AddrOf`, and take the address |
  | `RowToAddrOf` | `RowTo`. For a struct that is the value of one `Tuple` column: your own function that calls `row.Scan(&v)` |

  The new ones run the query themselves. `QueryAll` returns nil if there are no rows, where
  `CollectRows` returned an empty slice.
- **A decimal as an `any` is a `types.Decimal`.** It has the scale, so `1.23` is no longer the
  `types.Decimal64` 123. This is for a Decimal of at most 18 digits from `RowAny`, `Rows.Values` and
  `RowToMap`, and in the rows of a `Dynamic`, `Variant`, `JSON` or `Tuple`. `Scan` into an `any`
  gives it too, and not a `float64`. From a `Nullable` it is a `*types.Decimal`, except with `Scan`. A `sql.Scanner` gets the text `"1.23"`. Typed rows, such
  as those of `Row` and `Data` of a `column.New[types.Decimal64]()`, do not change, nor does a
  `Map[K, V]` made with a decimal type of its own. Use a `*types.Decimal` in place of a
  `sql.Null[types.Decimal64]`.
- **A NULL in a `MapNullable` as an `any` is nil.** `RowAny`, and `Scan` into an `any`, give a
  `map[K]*V` and not a `map[K]V` with a zero for each NULL. An `Array[T]` or
  `Map[K, V]` around it keeps the Go type that you gave it.

## Quick Start

```go
package main

import (
	"context"
	"fmt"

	"github.com/chconn-drivers/chconn/v4/chpool"
	"github.com/chconn-drivers/chconn/v4/column"
)

func main() {
	conn, err := chpool.New("clickhouse://default:@localhost:9000/default")
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	// Create table
	err = conn.Exec(context.Background(), `CREATE TABLE IF NOT EXISTS example (
		id    UInt64,
		name  String
	) Engine=Memory`)
	if err != nil {
		panic(err)
	}

	// Insert
	colID := column.New[uint64]()
	colName := column.NewString()
	colID.Append(1)
	colName.Append("Alice")
	colID.Append(2)
	colName.Append("Bob")

	err = conn.Insert(context.Background(), "INSERT INTO example (id, name) VALUES", colID, colName)
	if err != nil {
		panic(err)
	}

	// Select
	colIDRead := column.New[uint64]()
	colNameRead := column.NewString()
	selectStmt, err := conn.Select(context.Background(), "SELECT id, name FROM example", colIDRead, colNameRead)
	if err != nil {
		panic(err)
	}
	defer selectStmt.Close()

	for selectStmt.Next() {
		for i := 0; i < selectStmt.RowsInBlock(); i++ {
			fmt.Printf("id=%d name=%s\n", colIDRead.Row(i), colNameRead.Row(i))
		}
	}
	if err := selectStmt.Err(); err != nil {
		panic(err)
	}
}
```

## Core Patterns

### Column-Oriented Insert

The fastest way to insert data. Append values to typed columns and insert in bulk:

```go
col1 := column.New[uint64]()
col2 := column.NewString()
col3 := column.New[uint64]().Nullable()

// Pre-allocate write buffers for large inserts
col1.SetWriteBufferSize(1_000_000)
col2.SetWriteBufferSize(1_000_000)
col3.SetWriteBufferSize(1_000_000)

for i := range 1_000_000 {
    col1.Append(uint64(i))
    col2.Append(fmt.Sprintf("row_%d", i))
    if i%2 == 0 {
        col3.Append(uint64(i))
    } else {
        col3.AppendNil()
    }
}

err := conn.Insert(ctx, "INSERT INTO table (id, name, value) VALUES", col1, col2, col3)
```

`Append` has no error to return. A value that its column cannot hold, such as 5 bytes for a
`FixedString(4)` or a type that a `Variant` cannot take, makes the insert fail before any
data is sent. `ValidateInsert` returns that error earlier, and `Reset` clears it:

```go
code := column.NewFixedString(4)
code.Append("12345")
if err := code.ValidateInsert(); err != nil {
    fmt.Println(err) // value of 5 bytes does not fit FixedString(4) at row 0
    code.Reset()
}
```

It looks at all the rows of some columns, so call it for a batch and not for each value. What
depends on the type in the table, such as the values of an `Enum`, is checked by the insert.

### Column-Oriented Select

Read data block by block for maximum throughput:

```go
colID := column.New[uint64]()
colName := column.NewString()

selectStmt, err := conn.Select(ctx, "SELECT id, name FROM table", colID, colName)
if err != nil {
    return err
}
defer selectStmt.Close()

var ids []uint64
var names []string
for selectStmt.Next() {
    ids = colID.Read(ids)
    names = colName.Read(names)
}
if err := selectStmt.Err(); err != nil {
    return err
}
```

### Row-Oriented Query

Familiar SQL-style row iteration with `Query` and `Scan`:

```go
rows, err := conn.Query(ctx, "SELECT id, name FROM users WHERE age > {age: UInt32}",
    chconn.IntParameter("age", 18),
)
if err != nil {
    return err
}
defer rows.Close()

for rows.Next() {
    var id uint64
    var name string
    if err := rows.Scan(&id, &name); err != nil {
        return err
    }
    fmt.Printf("%d: %s\n", id, name)
}
return rows.Err()
```

### Struct Scanning

Map results directly to Go structs by field name:

```go
type User struct {
    ID    uint64
    Name  string
    Email string
}

// Collect all rows into a slice
users, err := chconn.QueryAll[User](ctx, conn, "SELECT id, name, email FROM users")

// Get exactly one row
user, err := chconn.QueryExactlyOne[User](ctx, conn,
    "SELECT id, name, email FROM users WHERE id = {id: UInt64}",
    chconn.UintParameter("id", 42),
)

// Iterator pattern
for user, err := range chconn.QueryIter[User](ctx, conn, "SELECT id, name, email FROM users") {
    if err != nil {
        return err
    }
    fmt.Println(user.Name)
}
```

Scanning options:
- `RowTo[T]` — auto-detect: struct by name (case-insensitive), `map[string]any`, or else what `Scan` takes, such as the value of a single column
- `RowToLax[T]` — struct by name, which can have fields without a column
- `RowToByPos[T]` — struct by column position

### Streaming Insert

For multi-batch inserts or row-by-row appending:

```go
stmt, err := conn.InsertStream(ctx, "INSERT INTO table (id, name) VALUES")
if err != nil {
    return err
}

// Row-by-row append
for i := range 1000 {
    if err := stmt.Append(uint64(i), fmt.Sprintf("name_%d", i)); err != nil {
        return err
    }
}

// Or write column batches
col1 := column.New[uint64]()
col2 := column.NewString()
col1.Append(1001)
col2.Append("batch_row")
if err := stmt.Write(ctx, col1, col2); err != nil {
    return err
}

return stmt.Flush(ctx)
```

### Parameterized Queries

Type-safe query parameters using ClickHouse native parameter syntax:

```go
rows, err := conn.Query(ctx,
    "SELECT * FROM events WHERE ts > {start: DateTime} AND level = {level: String}",
    chconn.StringParameter("start", "2024-01-01 00:00:00"),
    chconn.StringParameter("level", "error"),
)
```

Available parameter functions: `IntParameter`, `UintParameter`, `Float32Parameter`, `Float64Parameter`, `StringParameter`, and their slice variants (`IntSliceParameter`, etc.).

## Features

### Connection Pool

```go
pool, err := chpool.New("clickhouse://user:password@localhost:9000/mydb")
// or with full config:
config, _ := chpool.ParseConfig("clickhouse://user:password@localhost:9000/mydb")
config.MaxConns = 10
config.MinConns = 2
config.MaxConnLifetime = time.Hour
config.MaxConnIdleTime = 30 * time.Minute
config.HealthCheckPeriod = time.Minute

pool, err := chpool.NewWithConfig(ctx, config)
```

The pool implements the same `Select`, `Insert`, `Query`, `Exec` methods as a single connection.

### HTTP

A server that can be reached only over HTTP or HTTPS, such as behind a proxy, needs only another
address. The rest of the program is the same, with `chconn` and with `chpool`:

```go
conn, err := chconn.Connect(ctx, "https://user:password@host:8443/mydb?compress=lz4")

pool, err := chpool.New("http://user:password@host:8123/mydb")
```

- `http://` and `https://` use HTTP and HTTPS. The ports are 8123 and 8443 if there are none.
- `clickhouse://` and `host=... port=...` use HTTP with port 8123, HTTPS with port 8443, and the
  native protocol with any other port.
- `Config.HTTP` says which one it is. Set it to `false` for a server that has the native protocol on
  port 8123 or 8443, and `Config.TLSConfig` to `nil` if that is without TLS.
- HTTPS checks the certificate, as `sslmode=verify-full`, unless there is another `sslmode`.
- The path is the database. For a server behind a path, add `http_path`:
  `https://host/mydb?http_path=/clickhouse`.

Where the native port can be reached, it is the better choice. What differs over HTTP:

| | Native | HTTP |
|---|---|---|
| Insert | one request | two: the first asks for the columns of the table |
| Temporary tables, `SET` | for the next queries | gone after the query: use `Config.RuntimeParams` or the options of a query |
| `OnProgress` | during the query | once |
| `OnProfile`, `OnProfileEvent` | yes | an error |
| `ReaderFunc`, `WriterFunc` | yes | an error |
| `RawConn` | the connection | `nil` |
| A result closed before its end | closes the `Conn`, or is read to its end for `Rows` | the `Conn` can be used again |
| A result without rows | has its columns | has no columns |

Parameters, settings and the query of an `Insert` are in the address of the request, so they can get
into the logs of a proxy. A proxy in `HTTP_PROXY` is not used: `Config.DialFunc` says how the server
is reached.

### Supported Types

| ClickHouse Type | Go Column |
|---|---|
| Bool | `column.New[bool]()` |
| UInt8/16/32/64/128/256 | `column.New[uint8]()`, `column.New[types.Uint128]()`, etc. |
| Int8/16/32/64/128/256 | `column.New[int8]()`, `column.New[types.Int128]()`, etc. |
| Float32/64 | `column.New[float32]()`, `column.New[float64]()` |
| BFloat16 | `column.New[types.BFloat16]()` |
| Decimal32/64/128/256 | `column.New[types.Decimal32]()`, etc. |
| String | `column.NewString()` |
| FixedString(N) | `column.New[[N]byte]()` |
| Date, Date32 | `column.NewDate[types.Date]()`, `column.NewDate[types.Date32]()` |
| DateTime, DateTime64 | `column.NewDate[types.DateTime]()`, `column.NewDate[types.DateTime64]().SetPrecision(3)` (for `DateTime64(3)`) |
| Time, Time64 | `column.New[types.ChTime]()`, `column.New[types.ChTime64]()` |
| UUID | `column.New[types.UUID]()` |
| IPv4, IPv6 | `column.New[types.IPv4]()`, `column.New[types.IPv6]()` |
| Enum8, Enum16 | `column.New[int8]()`, `column.New[int16]()` |
| Array(T) | `col.Array()` |
| Nullable(T) | `col.Nullable()` |
| LowCardinality(T) | `col.LowCardinality()` |
| Map(K, V) | `column.NewMap[K, V](keyCol, valCol)` |
| Tuple(T1, ..., Tn) | `column.NewTupleOf[T](cols...)` with a struct `T`, or untyped `column.NewTuple(cols...)` |
| Nested | `column.NewNestedOf[T](cols...)`, or untyped `column.NewNested(cols...)` |
| JSON | `column.NewJSON()` |
| Variant(T1, ..., Tn) | `column.NewVariant(cols...)` |
| Dynamic | `column.NewDynamic(cols...)` |
| Point | `column.NewPoint()` |
| Ring, LineString | `column.NewPoint().Array()` |
| Polygon, MultiLineString | `column.NewPoint().Array().Array()` |
| MultiPolygon | `column.NewPoint().Array().Array().Array()` |
| Nothing | `column.NewNothing()` |
| SimpleAggregateFunction(f, T) | the column of `T` |
| AggregateFunction(f, T...) | `column.NewString()`, see [Aggregate States](#aggregate-states) |

`Array()`, `Nullable()`, `LC()` and `LowCardinality()` are generic methods. Call them without type arguments, for example `column.NewString().LowCardinality().Array()`. Go builds a wrapper type only in the packages that call these methods, so a package that uses `column.New[uint64]()` does not also compile the nullable, array and low-cardinality types of `uint64`.

### Tuple and Nested

`NewTupleOf` reads and writes a Tuple as your own struct, with any number of fields:

```go
type User struct {
    ID    int64
    Name  string
    Email *string // nil is NULL
}

// For Tuple(id Int64, name String, email Nullable(String))
col := column.NewTupleOf[User](column.New[int64](), column.NewString(), column.NewString().Nullable())
col.Append(User{ID: 1, Name: "Ann"})

// For Nested(id Int64, name String, email Nullable(String)): the values are []User
nested := column.NewNestedOf[User](column.New[int64](), column.NewString(), column.NewString().Nullable())
```

The exported fields and the columns are paired in order, which must be the order of the
elements in ClickHouse. An insert or select returns an error if an element has the name of
another field, so two fields of the same type are not swapped unseen. Names are compared
exactly first, then without case and underscores; the `db` tag gives a field another name,
and `db:"-"` leaves it out.

An embedded struct is one field, for one `NewTupleOf` column. If a field does not have the
type of its column, `NewTupleOf` does not panic: the insert or select returns the error.

### Aggregate States

A `String` column holds the states of an `AggregateFunction` column as bytes: those of `CAST(state AS String)`. So states can be copied or backed up, and inserted again:

```go
day, state := column.NewDate[types.Date](), column.NewString()
stmt, err := conn.Select(ctx, "SELECT day, CAST(users AS String) AS users FROM daily", day, state)
if err != nil {
    return err
}
defer stmt.Close()
for stmt.Next() {
    // otherConn, as conn is busy until the rows are read.
    if err := otherConn.Insert(ctx, "INSERT INTO daily_copy (day, users) VALUES", day, state); err != nil {
        return err
    }
}
return stmt.Err()
```

The server sends states without their lengths. A `SELECT` of the column itself works for `count`, `sum`, `avg`, `min`, `max`, `any` and `anyLast` of numbers, dates and strings. For any other function it returns an error: select `CAST(state AS String)` for the state, or `finalizeAggregation(state)` for its result. To make states from values, use `INSERT ... SELECT uniqState(x)` or another `-State` function on the server. Only insert states that came from the same function and types: the server can't check them.

### JSON Rows

A struct or a map can be a row of a `JSON` column. The `json` tag of a field names its path:

```go
type Event struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`          // stored, also when it is 0
	Note  string `json:"note,omitempty"` // no path when it is empty
	Key   string `json:"-"`              // never stored
}

data := column.NewJSON()
err := data.AppendAny(Event{Name: "click"})
```

A field that is `0`, `false` or `""` is stored, as ClickHouse does with the same JSON text.
`omitempty` and `omitzero` leave it out, as in `encoding/json`. A nil pointer, interface, slice or
map has no path, nor has a `time.Time` that is not set. A path with a type, as in
`JSON(count Int64)`, always has a value: a field left out is `NULL` there, or the zero value if the
type has no `NULL`.

A `types.Int128`, `Int256`, `Uint128` or `Uint256` is stored as one number. Until v3.7 a field of
these types was stored as an object, such as `{"Lo": 5, "Hi": 0}`: `Scan` still reads those rows.

A `types.Decimal32`, `Decimal64`, `Decimal128` or `Decimal256` has no scale of its own. A path
without a type, and a `Dynamic` column, refuse it: `1.23` would be stored as `123`, as it was until
v3.7. A `types.Decimal` has its scale, and is stored there as a `Decimal(18, 2)` here:

```go
col.AppendAny(types.NewDecimal(123, 2)) // 1.23
```

`Scan` reads it back into a `types.Decimal`, or a `float64`. A column or path with a Decimal type,
such as `JSON(price Decimal(18, 2))`, takes a `types.Decimal64` or a `types.Decimal`, which it
refuses if it can't have it exactly.

As an `any`, a Decimal of at most 18 digits is a `types.Decimal`: from `RowAny`, `Rows.Values` and
`RowToMap`, from `Scan` into an `any`, and in the rows of a `Dynamic`, `Variant`, `JSON` or `Tuple`.
A `Map[K, V]` that you make with a type such as `types.Decimal64`
keeps it. The larger ones are a `types.Decimal128` or `types.Decimal256`, without the scale.

### Compression

```go
// LZ4 (recommended)
config.Compress = chconn.CompressLZ4

// ZSTD
config.Compress = chconn.CompressZSTD
```

Or via connection string: `clickhouse://localhost:9000/mydb?compress=lz4`

### TLS/SSL

```go
clickhouse://user:pass@host:9440/db?sslmode=verify-full&sslrootcert=/path/to/ca.pem
```

SSL modes: `disable`, `allow`, `prefer` (default), `require`, `verify-ca`, `verify-full`

### Code Generator (chgen)

Generate Go model structs and column boilerplate from ClickHouse tables:

```bash
# Install
go install github.com/chconn-drivers/chconn/v4/cmd/chgen@latest

# Generate model from live table
chgen model -dsn "clickhouse://localhost:9000" -table users -out models/user.go

# Generate model from SQL file
chgen model -sql create_users.sql -out models/user.go

# Generate columns for every struct with db+chtype tags in a file
chgen columns -input models/user.go
```

`chgen columns` writes `<file>_columns_gen.go`. Every field with both a `db` and a
`chtype` tag must map to a column, or generation fails. Fields without these tags
(or with `db:"-"`) are ignored. Fields of type `any` or `[]any` (what `chgen model`
emits for Tuple/Nested) are skipped with a warning until you give them a struct type.
The fields of a Tuple/Nested element struct must match the `chtype` elements by name,
type and order. An embedded column field, several names under one tag (`A, B int8`)
and two fields with the same `db` name are errors.

A field type maps to a column when:

- it matches the `chtype` directly (`uint64` → `UInt64`, `*string` → `Nullable(String)`, ...).
  This includes `bool` on `UInt8` (written as 0/1) and chconn's own `types.DateTime`,
  `types.Date` and `types.Date32` on their chtype. On a `Nullable` or
  `LowCardinality(Nullable(...))` column, `*T` writes `nil` as NULL; a plain `T` is
  never NULL and reads NULL back as the zero value. Array and Map elements still
  need `*T`, or
- it is a named type whose underlying type matches. chgen then casts in both
  directions: `type Flag int8` with `chtype:"Int8"` writes `int8(m.Flag)` and reads
  `Flag(...)`. Pointers and slices of named types (`*Flag`, `[]Flag`) are not cast;
  use `chconv` for them, or
- it has a `chconv` tag. `chconv:"Func"` writes `Func(m.X)` with a package-level
  func that takes one argument; `chconv:".Method"` writes `m.X.Method()`. The
  result type must match the `chtype`. `Read` cannot invert a func or method, so
  it leaves these fields zero. `chconv:"Type"` names a type instead: a `float32`
  field with `chtype:"Int32" chconv:"int32"` writes `int32(m.X)` and reads
  `float32(...)`. These are Go conversions, so they can lose data: `1.9` is
  written as `1`, and an out-of-range value wraps.

`charrlen:"N"` on an Array field is the expected number of elements per row:
`SetWriteBufferSize(n)` also presizes the inner column to `n * N`.

The generated struct is `<Row>Columns`. A `//chgen:name EventColumns` line in
the row struct's doc comment names it `EventColumns`, with `NewEventColumns`.
A method the package already declares on the generated struct is not
generated, so you can write your own `Write` that takes another type:

```go
//chgen:name EventColumns
//go:generate go tool chgen columns
type EventRow struct {
	ID   uint64 `db:"id" chtype:"UInt64"`
	Name string `db:"name" chtype:"LowCardinality(String)"`
}

func (t *EventColumns) Write(e *Event) {
	t.ID.Append(e.ID)
	t.Name.Append(e.Name)
}
```

A `//chgen:row Event` line makes the generated `Write` take an `*Event`, and
`Read` and `Iter` return an `Event`, in place of the row struct. Use it when
another table stores the same rows with other column types: the row struct then
only carries the tags, and `Event` must have every column field of it, with the
same type.

```go
//chgen:name EventShardColumns
//chgen:row Event
//go:generate go tool chgen columns
type EventShardRow struct {
	ID    uint64  `db:"id" chtype:"UInt64"`
	Score float32 `db:"score" chtype:"Int32" chconv:"int32"`
}
```

Methods in generated files (with a `// Code generated` header) do not count as
hand-written. `Iter` (`--with-iter`) calls the generated `Read`, so it is not
generated when `Read` is written by hand. The name and its `New...`
constructor must not be declared by hand elsewhere in the package.

chgen never reads the file it writes, and it ignores type errors in code that
uses the generated struct, so a missing or stale `_columns_gen.go` does not
block generating it again.

#### Custom templates

`-template file.tmpl` (repeatable) adds Go `text/template` files to the built-in
template:

- Define `extra` to add methods. It runs once per struct, after the built-in methods.
- Define a built-in block to replace it (an empty block removes the method): `file`, `struct`, `constructor`, `columns`,
  `write`, `read`, `setWriteBufferSize`, `reset`, `columnNames`, `insertQuery`, `iter`.
- Two template files cannot define the same block.

```
{{define "extra" -}}
func (t *{{.ColsName}}) NumRows() int { return t.{{(index .Fields 0).Name}}.NumRow() }
{{- end}}
```

`file` receives `Package`, `WithIter` and `Structs`. Every other block receives one
struct with:

- `Name`, `ColsName`, `Fields`, `HasTupleOrNested`, `ColumnNames`, and
  `Generates "Write"` (false when the package declares that method by hand)
- per field: `Name`, `GoType`, `DBName`, `ChType`, `FieldType`, `Constructor`,
  `AppendMethod`, `WriteExpr`, `ReadExpr` (empty when it cannot be read back),
  `NeedsStrictFalse` (`Constructor` already calls `SetStrict(false)`), `ArrLen`, `IsTuple`,
  `IsNested`, `TupleType`, `SubColumns`
- per sub-column: `FieldName`, `ColVar`, `DBName`, `ChType`, `FieldType`,
  `Constructor`, `AppendMethod`, `WriteExpr`, `ReadExpr`

These block names and fields follow semver.

### SQL Builder

```go
sb := sqlbuilder.NewSelectBuilder()
query, _ := sb.Select("id", "name", "email").
    From("users").
    Where("age > 18").
    PreWhere("active = 1").
    OrderBy("name").
    Limit(100).
    Build()
```

Supports: `Select`, `From`, `Where`, `PreWhere`, `Having`, `GroupBy`, `OrderBy`, `Limit`, `Offset`, `Distinct`, `Final`, `Join` (all types), `ArrayJoin`.

### JSON Export

Export query results as JSON:

```go
exporter := format.NewJSON(1000, func(data []byte, cols []column.ColumnCore) {
    os.Stdout.Write(data)
})
selectStmt, err := conn.Select(ctx, "SELECT * FROM table", cols...)
if err != nil {
    return err
}
// Read gives JSON objects with commas between them, and ReadCompact JSON arrays: put
// [ and ] around the output. ReadEachRow gives one JSON object for each call.
if err := exporter.Read(selectStmt); err != nil {
    return err // the output is not complete
}
```

### Native Files and chDB

`format.OpenBytes` reads data in ClickHouse's `Native` format from memory, without a server: a file, or
what `clickhouse-local` or [chDB](https://github.com/chdb-io/chdb-go), ClickHouse inside a Go program,
give for a query. Number and string columns point into the data and copy nothing:

```go
result, err := chdb.Query("SELECT number AS id, toString(number) AS name FROM numbers(1000)", "Native")
if err != nil {
    log.Fatal(err)
}
defer result.Free() // the columns point into its memory

blocks := format.OpenBytes(result.Buf())
for {
    rows, cols, err := blocks.ReadBlock()
    if errors.Is(err, io.EOF) {
        break
    }
    if err != nil {
        log.Fatal(err)
    }
    ids := cols[0].(*column.Base[uint64]).Data()
    names := cols[1].(*column.String)
    for i := range rows {
        fmt.Println(ids[i], names.Row(i))
    }
}
```

Reading chDB's `Native` output this way is about as fast as reading its columnar `Arrow` output with
`apache/arrow/go`, and far faster than its row-by-row `database/sql` driver — with no Arrow dependency:
5M rows of an integer and a string took about 120 ms here, against about 120 ms for `Arrow` and about
2.0 s through the driver.

Prefer it to `Arrow` when you want chconn's own columns — the same types a live query returns — kept
in ClickHouse's type system rather than remapped onto Arrow's: each column's exact ClickHouse type
(`LowCardinality`, `Enum`, `Decimal`, `UUID`, `Map`, `Tuple`) travels with the data, where an Arrow
export maps it to an Arrow equivalent.

chDB is not a dependency of chconn. It needs its own library (`libchdb.so`), about 480 MB.

### Progress and Profile Callbacks

Monitor query execution in real time:

```go
opts := &chconn.QueryOptions{
    QueryID: "my-query-123",
    OnProgress: func(p *chconn.Progress) {
        fmt.Printf("Read %d rows, %d bytes\n", p.ReadRows, p.ReadBytes)
    },
    OnProfile: func(p *chconn.Profile) {
        fmt.Printf("Result: %d rows in %d blocks\n", p.Rows, p.Blocks)
    },
}
selectStmt, err := conn.SelectWithOption(ctx, "SELECT ...", opts, cols...)
```

### Error Handling

```go
var chErr *chconn.ChError
if errors.As(err, &chErr) {
    fmt.Printf("ClickHouse error %d: %s\n", chErr.Code, chErr.Message)
    fmt.Println(chErr.StackTrace)
}

// Sentinel errors
if errors.Is(err, chconn.ErrNoRows) { ... }
if errors.Is(err, chconn.ErrTooManyRows) { ... }
```

### Context Support

All operations accept `context.Context` for timeouts and cancellation:

```go
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

err := conn.Insert(ctx, "INSERT INTO ...", cols...)
```

## Supported Versions

- **Go**: latest two stable releases
- **ClickHouse**: 24.3+

Tested in CI against ClickHouse 24.3, 24.8, 25.3, 25.8, and 26.2.

## Documentation

For more information, please see the [documentation](https://github.com/chconn-drivers/chconn/wiki) and [Go package reference](https://pkg.go.dev/github.com/chconn-drivers/chconn/v4).

## License

chconn is released under the [MIT License](LICENSE).
