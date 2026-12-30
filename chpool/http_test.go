package chpool

import (
	"context"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vahid-sohrabloo/chconn/v3"
)

// The tests that are the same over HTTP: testAddress gives them the other address.
func TestOverHTTP(t *testing.T) {
	tests := map[string]func(*testing.T){
		"TestNew":                                 TestNew,
		"TestNewWithConfig":                       TestNewWithConfig,
		"TestConstructorIgnoresContext":           TestConstructorIgnoresContext,
		"TestPoolAcquireAndConnRelease":           TestPoolAcquireAndConnRelease,
		"TestPoolAcquireAndConnHijack":            TestPoolAcquireAndConnHijack,
		"TestPoolAcquireFunc":                     TestPoolAcquireFunc,
		"TestPoolAcquireFuncReturnsFnError":       TestPoolAcquireFuncReturnsFnError,
		"TestPoolBeforeConnect":                   TestPoolBeforeConnect,
		"TestPoolAfterConnect":                    TestPoolAfterConnect,
		"TestPoolBeforeAcquire":                   TestPoolBeforeAcquire,
		"TestPoolAcquireAllIdle":                  TestPoolAcquireAllIdle,
		"TestPoolReset":                           TestPoolReset,
		"TestConnReleaseChecksMaxConnLifetime":    TestConnReleaseChecksMaxConnLifetime,
		"TestConnReleaseClosesBusyConn":           TestConnReleaseClosesBusyConn,
		"TestPoolBackgroundChecksMaxConnLifetime": TestPoolBackgroundChecksMaxConnLifetime,
		"TestPoolBackgroundChecksMaxConnIdleTime": TestPoolBackgroundChecksMaxConnIdleTime,
		"TestPoolBackgroundChecksMinConns":        TestPoolBackgroundChecksMinConns,
		"TestPoolExec":                            TestPoolExec,
		"TestPoolExecError":                       TestPoolExecError,
		"TestPoolSelect":                          TestPoolSelect,
		"TestPoolRow":                             TestPoolRow,
		"TestQueryRow":                            TestQueryRow,
		"TestPoolSelectError":                     TestPoolSelectError,
		"TestPoolInsert":                          TestPoolInsert,
		"TestPoolInsertCompress":                  TestPoolInsertCompress,
		"TestPoolInsertError":                     TestPoolInsertError,
		"TestPoolInsertStream":                    TestPoolInsertStream,
		"TestConnReleaseDestroysClosedConn":       TestConnReleaseDestroysClosedConn,
		"TestConnPoolQueryConcurrentLoad":         TestConnPoolQueryConcurrentLoad,
		"TestNewError":                            TestNewError,
		"TestIdempotentPoolClose":                 TestIdempotentPoolClose,
		"TestConnectEagerlyReachesMinPoolSize":    TestConnectEagerlyReachesMinPoolSize,
	}
	for _, name := range slices.Sorted(maps.Keys(tests)) {
		t.Run(name, tests[name])
	}
}

func TestHTTPPool(t *testing.T) {
	config, err := ParseConfig(httpAddress(t))
	require.NoError(t, err)
	config.MaxConns = 4
	config.ShouldPing = func(time.Duration) bool { return true }
	var dials atomic.Int32
	dial := config.ConnConfig.DialFunc
	config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return dial(ctx, network, address)
	}
	pool, err := NewWithConfig(config)
	require.NoError(t, err)
	defer pool.Close()

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for range 20 {
				var n uint64
				err := pool.QueryRow(t.Context(), "SELECT {n:UInt64}", chconn.IntParameter("n", i)).Scan(&n)
				if err != nil || n != uint64(i) {
					t.Error(n, err)
				}
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, pool.Stat().NewConnsCount(), int64(4))
	// About one for each Conn, not one for each of the 320 queries. A slow server costs some
	// more: a Conn does not wait long for the end of a result that is left.
	require.Less(t, dials.Load(), int32(100))

	// An error of the server leaves the pool usable, and so does a result that is left.
	require.Error(t, pool.Exec(t.Context(), "SELECT nope"))
	for range 8 {
		rows, err := pool.Query(t.Context(), "SELECT number FROM system.numbers")
		require.NoError(t, err)
		require.True(t, rows.Next())
		rows.Close()
		require.NoError(t, rows.Err())
	}
	var n uint8
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT 1").Scan(&n))
	require.Zero(t, pool.Stat().AcquiredConns())
}
