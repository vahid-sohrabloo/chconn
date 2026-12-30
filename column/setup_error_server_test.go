package column_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/chpool"
	"github.com/vahid-sohrabloo/chconn/v3/column"
)

// An insert or a select with a column that was made wrong fails with its error, and
// the connection can be used after it.
func TestSetupErrorOnServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, address := range []string{"CHX_TEST_TCP_CONN_STRING", "CHX_TEST_HTTP_CONN_STRING"} {
		dsn := os.Getenv(address)
		if dsn == "" && address == "CHX_TEST_HTTP_CONN_STRING" {
			continue
		}
		pool, err := chpool.New(dsn)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		for name, tt := range map[string]struct {
			make         func() column.ColumnCore
			chType, want string
		}{
			"fixed":   {func() column.ColumnCore { return column.NewFixedString(0) }, "FixedString(3)", "column.NewFixedString: "},
			"tuple":   {func() column.ColumnCore { return column.NewTuple() }, "Tuple(Int64)", "column.NewTuple: "},
			"variant": {func() column.ColumnCore { return column.NewVariant() }, "Variant(Int64)", "column.NewVariant: "},
			"dynamic": {
				func() column.ColumnCore { return column.NewDynamic(column.New[int64](), column.New[int64]()) },
				"Dynamic", "column.NewDynamic: ",
			},
		} {
			t.Run(address+" "+name, func(t *testing.T) {
				table := "test_setup_error_" + name
				if address == "CHX_TEST_HTTP_CONN_STRING" {
					table += "_http"
				}
				require.NoError(t, pool.Exec(ctx, "DROP TABLE IF EXISTS "+table))
				require.NoError(t, pool.Exec(ctx, "CREATE TABLE "+table+" (id Int64, v "+tt.chType+") ENGINE = Memory "+
					"SETTINGS allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1"))
				id := column.New[int64]()
				id.Append(1)
				require.ErrorContains(t, pool.Insert(ctx, "INSERT INTO "+table+" (id, v) VALUES", id, tt.make()), tt.want)

				require.NoError(t, pool.Exec(ctx, "INSERT INTO "+table+" (id) VALUES (1)"))
				id = column.New[int64]()
				stmt, err := pool.Select(ctx, "SELECT id, v FROM "+table, id, tt.make())
				if err == nil {
					for stmt.Next() {
					}
					err = stmt.Err()
					stmt.Close()
				}
				require.ErrorContains(t, err, tt.want)

				require.NoError(t, pool.Exec(ctx, "DROP TABLE "+table))
			})
		}
	}
}
