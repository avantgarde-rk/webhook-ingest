package store_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

func TestInsertEventThenExists(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	}

	exists, err := s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if exists {
		t.Fatal("expected event to be absent before insert")
	}

	inserted, err := s.InsertEvent(ctx, evt)
	if err != nil {
		t.Fatalf("InsertEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	inserted, err = s.InsertEvent(ctx, evt)
	if err != nil {
		t.Fatalf("duplicate InsertEvent: %v", err)
	}
	if inserted {
		t.Fatal("expected duplicate event not to be inserted")
	}

	exists, err = s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected event to exist after insert")
	}
}

func TestIncrementAccountStatsAccumulates(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}
	if err := s.IncrementAccountStats(ctx, accountID, 12); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	got, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("got %+v, want CallCount=2 TotalDurationSec=42", got)
	}
}

func TestUpsertCallThenMarkRecordingProcessed(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10,
		RecordingURL: "https://example.com/a.wav", Payload: []byte(`{}`),
	}
	if err := s.UpsertCall(ctx, evt); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}
	if err := s.MarkRecordingProcessed(ctx, callID); err != nil {
		t.Fatalf("MarkRecordingProcessed: %v", err)
	}

	var processed bool
	row := s.Pool().QueryRow(ctx, `SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("expected recording_processed to be true")
	}
}

func TestProcessEventCreatesRecordingJobAtomically(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  143,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}

	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	var (
		gotCallID       string
		gotAccountID    string
		gotRecordingURL string
		gotStatus       string
		attemptCount    int
	)

	row := s.Pool().QueryRow(
		ctx,
		`SELECT
			call_id,
			account_id,
			recording_url,
			status,
			attempt_count
		 FROM recording_jobs
		 WHERE call_id = $1`,
		callID,
	)

	if err := row.Scan(
		&gotCallID,
		&gotAccountID,
		&gotRecordingURL,
		&gotStatus,
		&attemptCount,
	); err != nil {
		t.Fatalf("expected recording job for call %s: %v", callID, err)
	}

	if gotCallID != callID {
		t.Fatalf("call_id = %q, want %q", gotCallID, callID)
	}

	if gotAccountID != accountID {
		t.Fatalf("account_id = %q, want %q", gotAccountID, accountID)
	}

	if gotRecordingURL != evt.RecordingURL {
		t.Fatalf(
			"recording_url = %q, want %q",
			gotRecordingURL,
			evt.RecordingURL,
		)
	}

	if gotStatus != "pending" {
		t.Fatalf("status = %q, want pending", gotStatus)
	}

	if attemptCount != 0 {
		t.Fatalf("attempt_count = %d, want 0", attemptCount)
	}
}

func TestProcessEventWithoutRecordingDoesNotCreateJob(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: 30,
		Payload:     []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}

	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	var count int
	row := s.Pool().QueryRow(
		ctx,
		`SELECT count(*)
		 FROM recording_jobs
		 WHERE call_id = $1`,
		callID,
	)

	if err := row.Scan(&count); err != nil {
		t.Fatalf("count recording jobs: %v", err)
	}

	if count != 0 {
		t.Fatalf(
			"found %d recording jobs, want 0",
			count,
		)
	}
}

func TestClaimAndCompleteRecordingJob(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  30,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	job, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimRecordingJob: %v", err)
	}
	if job == nil {
		t.Fatal("expected recording job")
	}

	if job.CallID != callID {
		t.Fatalf("call_id = %q, want %q", job.CallID, callID)
	}

	if job.Status != "processing" {
		t.Fatalf("status = %q, want processing", job.Status)
	}

	if job.AttemptCount != 1 {
		t.Fatalf(
			"attempt_count = %d, want 1",
			job.AttemptCount,
		)
	}

	if err := s.CompleteRecordingJob(
		ctx,
		job.ID,
		job.CallID,
	); err != nil {
		t.Fatalf("CompleteRecordingJob: %v", err)
	}

	var (
		jobStatus string
		processed bool
	)

	err = s.Pool().QueryRow(
		ctx,
		`SELECT r.status, c.recording_processed
		 FROM recording_jobs r
		 JOIN calls c ON c.call_id = r.call_id
		 WHERE r.id = $1`,
		job.ID,
	).Scan(&jobStatus, &processed)
	if err != nil {
		t.Fatalf("verify completion: %v", err)
	}

	if jobStatus != "completed" {
		t.Fatalf(
			"job status = %q, want completed",
			jobStatus,
		)
	}

	if !processed {
		t.Fatal("expected recording_processed=true")
	}
}

func TestClaimRecordingJobReturnsNilWhenQueueEmpty(t *testing.T) {
	s := testutil.NewStore(t)
	ctx := context.Background()

	job, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimRecordingJob: %v", err)
	}

	if job != nil {
		t.Fatalf("expected nil job, got %+v", job)
	}
}

func TestConcurrentWorkersDoNotClaimSameRecordingJob(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  30,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	const workers = 10

	start := make(chan struct{})
	results := make(chan *store.RecordingJob, workers)
	errs := make(chan error, workers)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			job, err := s.ClaimRecordingJob(ctx, 30*time.Second)
			if err != nil {
				errs <- err
				return
			}

			results <- job
		}()
	}

	close(start)
	wg.Wait()

	close(results)
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("ClaimRecordingJob: %v", err)
		}
	}

	var claimed int
	var claimedID int64

	for job := range results {
		if job == nil {
			continue
		}

		claimed++

		if claimedID == 0 {
			claimedID = job.ID
		} else if job.ID == claimedID {
			t.Fatalf("same recording job %d was claimed more than once", job.ID)
		}
	}

	if claimed != 1 {
		t.Fatalf("claimed %d jobs, want exactly 1", claimed)
	}
}

func TestStaleProcessingRecordingJobCanBeReclaimed(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  30,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	// First worker claims the job.
	first, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("first ClaimRecordingJob: %v", err)
	}
	if first == nil {
		t.Fatal("expected first worker to claim job")
	}

	if first.AttemptCount != 1 {
		t.Fatalf(
			"first attempt_count = %d, want 1",
			first.AttemptCount,
		)
	}

	// Simulate a worker/process crash by leaving the job in "processing"
	// and making its lease timestamp old.
	_, err = s.Pool().Exec(
		ctx,
		`UPDATE recording_jobs
		 SET updated_at = now() - interval '1 minute'
		 WHERE id = $1`,
		first.ID,
	)
	if err != nil {
		t.Fatalf("age processing job: %v", err)
	}

	// A later worker should reclaim the abandoned job.
	second, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("second ClaimRecordingJob: %v", err)
	}
	if second == nil {
		t.Fatal("expected stale processing job to be reclaimed")
	}

	if second.ID != first.ID {
		t.Fatalf(
			"reclaimed job id = %d, want %d",
			second.ID,
			first.ID,
		)
	}

	if second.AttemptCount != 2 {
		t.Fatalf(
			"reclaimed attempt_count = %d, want 2",
			second.AttemptCount,
		)
	}

	if second.Status != "processing" {
		t.Fatalf(
			"reclaimed status = %q, want processing",
			second.Status,
		)
	}
}

func TestFreshProcessingRecordingJobIsNotReclaimed(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  30,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err != nil {
		t.Fatalf("ProcessEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected event to be inserted")
	}

	first, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("first ClaimRecordingJob: %v", err)
	}
	if first == nil {
		t.Fatal("expected first worker to claim job")
	}

	// The lease is still fresh, so another worker must not steal it.
	second, err := s.ClaimRecordingJob(ctx, 30*time.Second)
	if err != nil {
		t.Fatalf("second ClaimRecordingJob: %v", err)
	}

	if second != nil {
		t.Fatalf(
			"fresh processing job was reclaimed: %+v",
			second,
		)
	}
}

func TestAllAccountStatsLoadsDurableTotals(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("first increment: %v", err)
	}

	if err := s.IncrementAccountStats(ctx, accountID, 12); err != nil {
		t.Fatalf("second increment: %v", err)
	}

	all, err := s.AllAccountStats(ctx)
	if err != nil {
		t.Fatalf("AllAccountStats: %v", err)
	}

	got, ok := all[accountID]
	if !ok {
		t.Fatalf("account %q missing from loaded stats", accountID)
	}

	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf(
			"got %+v, want CallCount=2 TotalDurationSec=42",
			got,
		)
	}
}
