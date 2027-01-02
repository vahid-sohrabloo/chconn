package chconn_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/chconn-drivers/chconn/v4/column"
)

func TestHTTPAggregateState(t *testing.T) {
	for method, client := range compressed(t) {
		const source = "SELECT sumState(number) AS s, uniqState(number) AS u, minState(toString(number)) AS m" +
			" FROM numbers(100) GROUP BY number % 7"
		s, u, m := column.NewString(), column.NewString(), column.NewString()
		stmt, err := client.Select(t.Context(),
			"SELECT CAST(s AS String) AS s, CAST(u AS String) AS u, CAST(m AS String) AS m FROM ("+source+")", s, u, m)
		require.NoError(t, err, method)
		require.True(t, stmt.Next(), method)
		states, unique, smallest := s.Data(), u.Data(), m.Data()
		require.Len(t, states, 7)
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err())

		name := table(t, client, "aggregate_state",
			"s AggregateFunction(sum, UInt64), u AggregateFunction(uniq, UInt64), m AggregateFunction(min, String)")
		s.Reset()
		u.Reset()
		m.Reset()
		s.AppendMulti(states...)
		u.AppendMulti(unique...)
		m.AppendMulti(smallest...)
		require.NoError(t, client.Insert(t.Context(), "INSERT INTO "+name+" VALUES", s, u, m), method)

		var total, count uint64
		var first string
		require.NoError(t, client.QueryRow(t.Context(), "SELECT sumMerge(s), uniqMerge(u), minMerge(m) FROM "+name).Scan(&total, &count, &first))
		require.Equal(t, []any{uint64(4950), uint64(100), "0"}, []any{total, count, first}, method)

		stmt, err = client.Select(t.Context(), "SELECT s, m FROM "+name, s, m)
		require.NoError(t, err, method)
		require.True(t, stmt.Next(), method)
		require.ElementsMatch(t, states, s.Data())
		require.ElementsMatch(t, smallest, m.Data())
		require.False(t, stmt.Next())
		require.NoError(t, stmt.Err(), method)

		stmt, err = client.Select(t.Context(), "SELECT u FROM "+name, u)
		if err == nil {
			require.False(t, stmt.Next())
			err = stmt.Err()
		}
		require.ErrorContains(t, err, "CAST(column AS String)", method)
	}
}
