package chgentest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

var tupleValueRow = TupleValueModel{
	ID:     1,
	Scores: map[string]ModelScore{"ctr": {Col1: "m1", Col2: 0.25}, "cpm": {Col1: "m2", Col2: 1.5}},
	Ranks:  map[string]ModelScore{"top": {Col1: "r1", Col2: -3}},
	Stats: map[string]ModelStat{
		"a": {ModelName: "m", Clicks: 7, Rate: new(float32(0.5)), Tags: []string{"x", "y"}, Limits: []*int32{nil, new(int32(3))},
			Kind: "k", Point: types.Point{Col1: 1, Col2: 2}},
		"b": {ModelName: "n"},
	},
	Ones: map[int8]ModelOne{1: {Only: 2}},
}

func TestTupleValueModel_WriteRead(t *testing.T) {
	t.Parallel()
	cols := NewTupleValueModelColumns()
	cols.Write(&tupleValueRow)
	cols.Write(&TupleValueModel{ID: 2})

	assert.Equal(t, tupleValueRow, cols.Read(0))
	empty := cols.Read(1)
	assert.Equal(t, uint64(2), empty.ID)
	assert.Empty(t, empty.Scores)
	assert.Empty(t, empty.Ranks)
	assert.Empty(t, empty.Stats)
	assert.Empty(t, empty.Ones)
}

func TestIntegration_TupleValueModel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := getTestConnection(t)
	t.Cleanup(func() { conn.Close() })

	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_chgen_tuple_value"))
	require.NoError(t, conn.Exec(ctx, `CREATE TABLE test_chgen_tuple_value (
	id UInt64,
	scores SimpleAggregateFunction(maxMap, Map(String, Tuple(String, Float32))),
	ranks Map(LowCardinality(String), Tuple(name String, score Float32)),
	stats Map(String, Tuple(name String, clicks UInt64, rate Nullable(Float32), tags Array(String),
		limits Array(Nullable(Int32)), kind LowCardinality(String), point Point)),
	ones Map(Int8, Tuple(only Int8))
) ENGINE = Memory`))
	t.Cleanup(func() {
		conn.Exec(ctx, "DROP TABLE IF EXISTS test_chgen_tuple_value")
	})

	cols := NewTupleValueModelColumns()
	cols.Write(&tupleValueRow)
	cols.Write(&TupleValueModel{ID: 2})
	require.NoError(t, conn.Insert(ctx, cols.InsertQuery("test_chgen_tuple_value"), cols.Columns()...))

	readCols := NewTupleValueModelColumns()
	stmt, err := conn.Select(ctx, "SELECT "+readCols.ColumnNames()+" FROM test_chgen_tuple_value ORDER BY id", readCols.Columns()...)
	require.NoError(t, err)
	var got []TupleValueModel
	for i, err := range stmt.RowIter() {
		require.NoError(t, err)
		got = append(got, readCols.Read(i))
	}
	require.Len(t, got, 2)
	assert.Equal(t, tupleValueRow, got[0])
	assert.Equal(t, uint64(2), got[1].ID)
	assert.Empty(t, got[1].Scores)
	assert.Empty(t, got[1].Ranks)
	assert.Empty(t, got[1].Stats)
	assert.Empty(t, got[1].Ones)
}
