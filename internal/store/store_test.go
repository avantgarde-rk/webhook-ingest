package store_test

import (
	"context"
	"testing"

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
