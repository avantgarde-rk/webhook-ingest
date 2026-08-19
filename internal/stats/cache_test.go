package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

func TestCacheRecordConcurrentUpdatesAreNotLost(t *testing.T) {
	c := stats.NewCache()

	const (
		workers   = 50
		perWorker = 1000
		duration  = 1
	)

	// Create the account before concurrency begins so this test
	// specifically stresses concurrent mutation of the counters.
	c.Record("acc_concurrent", 0)

	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			for j := 0; j < perWorker; j++ {
				c.Record("acc_concurrent", duration)
			}
		}()
	}

	close(start)
	wg.Wait()

	got := c.Get("acc_concurrent")

	wantCalls := int64(1 + workers*perWorker)
	wantDuration := int64(workers * perWorker * duration)

	if got.CallCount != wantCalls {
		t.Fatalf(
			"CallCount = %d, want %d",
			got.CallCount,
			wantCalls,
		)
	}

	if got.TotalDurationSec != wantDuration {
		t.Fatalf(
			"TotalDurationSec = %d, want %d",
			got.TotalDurationSec,
			wantDuration,
		)
	}
}

func TestCacheSetRestoresAccountTotals(t *testing.T) {
	c := stats.NewCache()

	c.Set("acc_1", stats.AccountStats{
		CallCount:        7,
		TotalDurationSec: 420,
	})

	got := c.Get("acc_1")

	if got.CallCount != 7 {
		t.Fatalf("CallCount = %d, want 7", got.CallCount)
	}

	if got.TotalDurationSec != 420 {
		t.Fatalf(
			"TotalDurationSec = %d, want 420",
			got.TotalDurationSec,
		)
	}
}
