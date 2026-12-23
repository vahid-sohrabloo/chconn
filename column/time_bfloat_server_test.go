package column_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
	"github.com/vahid-sohrabloo/chconn/v3/column"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func TestBFloat16AndTimeColumns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn, err := chconn.Connect(ctx, os.Getenv("CHX_TEST_TCP_CONN_STRING"))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	skipIfCHBelow(t, conn.ServerInfo(), 25, 8, "Time and Time64 types")
	o := &chconn.QueryOptions{Settings: append(jsonSettings(conn.ServerInfo()),
		chconn.Setting{Name: "enable_time_time64_type", Value: "1"},
		chconn.Setting{Name: "allow_experimental_bfloat16_type", Value: "1"})}

	bfloat := types.BFloat16FromFloat32(1.5)
	clock, ticks := types.NewChTime(12, 34, 56), types.NewChTime64(12, 34, 56, 789, 3)

	// Columns of their own, written and read.
	const table = "test_bfloat16_time"
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
	require.NoError(t, conn.ExecWithOption(ctx, "CREATE TABLE "+table+
		" (b BFloat16, t Time, m Array(Time64(3)), n Nullable(Time)) ENGINE=Memory", o))
	t.Cleanup(func() { _ = conn.Exec(ctx, "DROP TABLE "+table) })
	b, c, m, n := column.New[types.BFloat16](), column.New[types.ChTime](),
		column.New[types.ChTime64]().Array(), column.New[types.ChTime]().Nullable()
	b.Append(bfloat)
	c.Append(clock)
	m.Append([]types.ChTime64{ticks})
	n.AppendNil()
	require.NoError(t, conn.InsertWithOption(ctx, "INSERT INTO "+table+" VALUES", o, b, c, m, n))
	assert.Equal(t, []string{"1.5 12:34:56 ['12:34:56.789'] 1"}, selectStrings(t, conn, o,
		"SELECT concat(toString(b), ' ', toString(t), ' ', toString(m), ' ', toString(n IS NULL)) FROM "+table))
	stmt, err := conn.SelectWithOption(ctx, "SELECT * FROM "+table, o, b, c, m, n)
	require.NoError(t, err)
	rows := 0
	for stmt.Next() {
		rows += b.NumRow()
		assert.Equal(t, []any{bfloat, clock, []types.ChTime64{ticks}, true}, []any{b.Row(0), c.Row(0), m.Row(0), n.RowIsNil(0)})
	}
	require.NoError(t, stmt.Err())
	assert.Equal(t, 1, rows)

	// A member of a Dynamic, and in its shared data.
	for _, tc := range []struct {
		value         string
		typed, shared any
		json          string
	}{
		{"1.5::BFloat16", bfloat, float32(1.5), "1.5"},
		{"'nan'::BFloat16", nil, nil, "null"},
		{"'12:34:56'::Time", clock, int32(clock), "45296"},
		{"'12:34:56.789'::Time64(3)", ticks, int64(ticks), `"45296789"`},
		{"[1.5]::Array(BFloat16)", []types.BFloat16{bfloat}, []any{float32(1.5)}, "[1.5]"},
	} {
		for maxTypes, want := range map[string]any{"32": tc.typed, "0": tc.shared} {
			d := column.NewDynamic()
			stmt, err := conn.SelectWithOption(ctx, "SELECT ("+tc.value+")::Dynamic(max_types="+maxTypes+")", o, d)
			require.NoError(t, err, tc.value)
			for stmt.Next() {
				if want != nil {
					assert.Equal(t, want, d.RowAny(0), tc.value)
				}
				assert.Equal(t, tc.json, string(d.ToJSON(0, false, nil)), tc.value)
			}
			require.NoError(t, stmt.Err(), tc.value)
			stmt.Close()
		}
	}
}

func TestBFloat16AndTimeAppendedToDynamic(t *testing.T) {
	d := column.NewDynamic(column.New[types.ChTime](), column.New[types.BFloat16](), column.New[uint16]())
	assert.NoError(t, d.AppendAny(types.NewChTime(1, 2, 3)))
	assert.NoError(t, d.AppendAny(types.BFloat16FromFloat32(1.5)))
	assert.NoError(t, d.AppendAny(uint16(7)))
	assert.Equal(t, []any{types.NewChTime(1, 2, 3), types.BFloat16FromFloat32(1.5), uint16(7)}, d.Data())
}
