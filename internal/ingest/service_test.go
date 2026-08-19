package ingest_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}
}

func TestConcurrentDuplicateDeliveryIsProcessedOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	const deliveries = 20

	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < deliveries; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			resp, err := http.Post(
				srv.URL+"/webhooks/calls",
				"application/json",
				strings.NewReader(body),
			)
			if err != nil {
				t.Errorf("post: %v", err)
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				t.Errorf("got %d, want 200", resp.StatusCode)
			}
		}()
	}

	close(start)
	wg.Wait()

	var eventCount int
	row := st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	)
	if err := row.Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}

	if eventCount != 1 {
		t.Fatalf(
			"stored %d copies of %s, want 1",
			eventCount,
			eventID,
		)
	}

	var callCount int
	row = st.Pool().QueryRow(
		ctx,
		`SELECT call_count FROM account_stats WHERE account_id = $1`,
		accountID,
	)
	if err := row.Scan(&callCount); err != nil {
		t.Fatalf("read account stats: %v", err)
	}

	if callCount != 1 {
		t.Fatalf(
			"account call_count = %d, want 1",
			callCount,
		)
	}
}

func TestFailedIngestionRollsBackAndCanBeRetried(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	// Force IncrementAccountStats to fail deterministically.
	// PostgreSQL BIGINT cannot increment beyond 9223372036854775807.
	const maxInt64 int64 = 1<<63 - 1

	_, err := st.Pool().Exec(
		ctx,
		`INSERT INTO account_stats (
			account_id,
			call_count,
			total_duration_sec
		) VALUES ($1, $2, 0)`,
		accountID,
		maxInt64,
	)
	if err != nil {
		t.Fatalf("seed account_stats: %v", err)
	}

	body := eventJSON(eventID, callID, accountID)

	// The stats increment should overflow, so ingestion must fail.
	resp := post(t, srv.URL+"/webhooks/calls", body)
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf(
			"first delivery got %d, want 500",
			resp.StatusCode,
		)
	}

	// A failed ingestion must not leave the event claimed.
	var eventCount int
	row := st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	)
	if err := row.Scan(&eventCount); err != nil {
		t.Fatalf("count events after failure: %v", err)
	}

	if eventCount != 0 {
		t.Fatalf(
			"failed ingestion left %d event rows, want 0",
			eventCount,
		)
	}

	// Nor should it leave the call partially persisted.
	var callCount int
	row = st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM calls WHERE call_id = $1`,
		callID,
	)
	if err := row.Scan(&callCount); err != nil {
		t.Fatalf("count calls after failure: %v", err)
	}

	if callCount != 0 {
		t.Fatalf(
			"failed ingestion left %d call rows, want 0",
			callCount,
		)
	}

	// Remove the artificial overflow condition so the provider's retry
	// can succeed.
	_, err = st.Pool().Exec(
		ctx,
		`UPDATE account_stats
		 SET call_count = 0,
		     total_duration_sec = 0
		 WHERE account_id = $1`,
		accountID,
	)
	if err != nil {
		t.Fatalf("reset account_stats: %v", err)
	}

	// Same event_id: provider retry should now be processed successfully.
	resp = post(t, srv.URL+"/webhooks/calls", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf(
			"retry got %d, want 200",
			resp.StatusCode,
		)
	}

	var storedEvents int
	row = st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	)
	if err := row.Scan(&storedEvents); err != nil {
		t.Fatalf("count events after retry: %v", err)
	}

	if storedEvents != 1 {
		t.Fatalf(
			"after retry stored %d event rows, want 1",
			storedEvents,
		)
	}

	stats, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats after retry: %v", err)
	}

	if stats.CallCount != 1 {
		t.Fatalf(
			"after retry call_count = %d, want 1",
			stats.CallCount,
		)
	}

	if stats.TotalDurationSec != 143 {
		t.Fatalf(
			"after retry total_duration_sec = %d, want 143",
			stats.TotalDurationSec,
		)
	}
}

func TestRecordingProcessingOutlivesRequestContext(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	ctx, cancel := context.WithCancel(context.Background())

	evt := ingest.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  10,
		RecordingURL: "https://recordings.example.com/test.wav",
		OccurredAt:   time.Date(2026, 8, 13, 9, 12, 0, 0, time.UTC),
	}

	if err := svc.Ingest(ctx, evt); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	cancel()

	deadline := time.Now().Add(2 * time.Second)

	for {
		var processed bool

		row := st.Pool().QueryRow(
			context.Background(),
			`SELECT recording_processed
			FROM calls
			WHERE call_id = $1`,
			callID,
		)

		if err := row.Scan(&processed); err != nil {
			t.Fatalf("scan recording_processed: %v", err)
		}

		if processed {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("recording was not processed after request context was cancelled")
		}

		time.Sleep(20 * time.Millisecond)
	}
}

func TestRecordingWorkerCompletesDurableJob(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	evt := ingest.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  10,
		RecordingURL: "https://recordings.example.com/test.wav",
		OccurredAt:   time.Date(2026, 8, 13, 9, 12, 0, 0, time.UTC),
	}

	if err := svc.Ingest(context.Background(), evt); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)

	for {
		var (
			jobStatus string
			processed bool
		)

		err := st.Pool().QueryRow(
			context.Background(),
			`SELECT r.status, c.recording_processed
			 FROM recording_jobs r
			 JOIN calls c ON c.call_id = r.call_id
			 WHERE r.call_id = $1`,
			callID,
		).Scan(&jobStatus, &processed)

		if err != nil {
			t.Fatalf("query recording state: %v", err)
		}

		if jobStatus == "completed" && processed {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf(
				"recording did not complete: job_status=%q processed=%v",
				jobStatus,
				processed,
			)
		}

		time.Sleep(20 * time.Millisecond)
	}
}
