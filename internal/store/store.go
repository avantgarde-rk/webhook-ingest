// Package store persists webhook events, calls, and per-account aggregates.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is one call-completion webhook delivery.
type Event struct {
	EventID      string
	CallID       string
	AccountID    string
	Status       string
	DurationSec  int
	RecordingURL string
	OccurredAt   time.Time
	Payload      []byte
}

// Stats is the durable per-account aggregate.
type Stats struct {
	CallCount        int64
	TotalDurationSec int64
}

// RecordingJob is durable asynchronous work for processing a call recording.
type RecordingJob struct {
	ID            int64
	CallID        string
	AccountID     string
	RecordingURL  string
	Status        string
	AttemptCount  int
	NextAttemptAt time.Time
	LastError     *string
}

// Store is a Postgres-backed repository.
type Store struct {
	pool *pgxpool.Pool
}

// New opens a connection pool bounded to maxConns.
func New(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Pool exposes the underlying pool for tests and ad-hoc queries.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close releases all pooled connections.
func (s *Store) Close() { s.pool.Close() }

// EventExists reports whether an event with this ID has already been stored.
func (s *Store) EventExists(ctx context.Context, eventID string) (bool, error) {
	var one int
	err := s.pool.QueryRow(ctx,
		`SELECT 1 FROM events WHERE event_id = $1 LIMIT 1`, eventID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// InsertEvent stores the raw delivery.
func (s *Store) InsertEvent(ctx context.Context, e Event) (bool, error) {
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO events (event_id, call_id, account_id, payload)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.CallID, e.AccountID, e.Payload)
	if err != nil {
		return false, err
	}

	return tag.RowsAffected() == 1, nil
}

// ProcessEvent atomically stores a new event, upserts its call,
// and updates the durable account aggregate.
// It returns false,nil when event_id was already processed.
func (s *Store) ProcessEvent(ctx context.Context, e Event) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	tag, err := tx.Exec(ctx,
		`INSERT INTO events (event_id, call_id, account_id, payload)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID,
		e.CallID,
		e.AccountID,
		e.Payload,
	)
	if err != nil {
		return false, err
	}

	if tag.RowsAffected() == 0 {
		return false, nil
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO calls (
			call_id,
			account_id,
			status,
			duration_sec,
			recording_url,
			updated_at
		)
		 VALUES ($1, $2, $3, $4, $5, now())
		 ON CONFLICT (call_id) DO UPDATE SET
		     status        = EXCLUDED.status,
		     duration_sec  = EXCLUDED.duration_sec,
		     recording_url = EXCLUDED.recording_url,
		     updated_at    = now()`,
		e.CallID,
		e.AccountID,
		e.Status,
		e.DurationSec,
		e.RecordingURL,
	)
	if err != nil {
		return false, err
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO account_stats (
			account_id,
			call_count,
			total_duration_sec
		)
		 VALUES ($1, 1, $2)
		 ON CONFLICT (account_id) DO UPDATE SET
		     call_count = account_stats.call_count + 1,
		     total_duration_sec =
		         account_stats.total_duration_sec
		         + EXCLUDED.total_duration_sec`,
		e.AccountID,
		e.DurationSec,
	)
	if err != nil {
		return false, err
	}

	if e.RecordingURL != "" {
		_, err = tx.Exec(
			ctx,
			`INSERT INTO recording_jobs (
				call_id,
				account_id,
				recording_url
			)
			VALUES ($1, $2, $3)
			ON CONFLICT (call_id) DO NOTHING`,
			e.CallID,
			e.AccountID,
			e.RecordingURL,
		)
		if err != nil {
			return false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ClaimRecordingJob atomically claims one pending recording job that is ready
// for processing. Concurrent workers skip jobs already locked by another worker.
func (s *Store) ClaimRecordingJob(
	ctx context.Context,
	staleAfter time.Duration,
) (*RecordingJob, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var job RecordingJob

	err = tx.QueryRow(
		ctx,
		`SELECT
			id,
			call_id,
			account_id,
			recording_url,
			status,
			attempt_count,
			next_attempt_at,
			last_error
		 FROM recording_jobs
		 WHERE (
					status = 'pending'
					AND next_attempt_at <= now()
				)
			OR (
					status = 'processing'
					AND updated_at <= now() - ($1 * interval '1 millisecond')
				)
		 ORDER BY created_at
		 FOR UPDATE SKIP LOCKED
		 LIMIT 1`,
		staleAfter.Milliseconds(),
	).Scan(
		&job.ID,
		&job.CallID,
		&job.AccountID,
		&job.RecordingURL,
		&job.Status,
		&job.AttemptCount,
		&job.NextAttemptAt,
		&job.LastError,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	_, err = tx.Exec(
		ctx,
		`UPDATE recording_jobs
		 SET status = 'processing',
		     attempt_count = attempt_count + 1,
		     updated_at = now()
		 WHERE id = $1`,
		job.ID,
	)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	job.Status = "processing"
	job.AttemptCount++

	return &job, nil
}

// CompleteRecordingJob marks a recording job and its call as processed.
func (s *Store) CompleteRecordingJob(
	ctx context.Context,
	jobID int64,
	callID string,
) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	tag, err := tx.Exec(
		ctx,
		`UPDATE recording_jobs
		 SET status = 'completed',
		     last_error = NULL,
		     updated_at = now()
		 WHERE id = $1
		   AND status = 'processing'`,
		jobID,
	)
	if err != nil {
		return err
	}

	if tag.RowsAffected() != 1 {
		return errors.New("recording job is not processing")
	}

	_, err = tx.Exec(
		ctx,
		`UPDATE calls
		 SET recording_processed = TRUE,
		     updated_at = now()
		 WHERE call_id = $1`,
		callID,
	)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// RetryRecordingJob returns a failed job to the pending state so it can
// be attempted again after the supplied delay.
func (s *Store) RetryRecordingJob(
	ctx context.Context,
	jobID int64,
	errMsg string,
	retryAfter time.Duration,
) error {
	_, err := s.pool.Exec(
		ctx,
		`UPDATE recording_jobs
		 SET status = 'pending',
		     last_error = $2,
		     next_attempt_at = now() + ($3 * interval '1 millisecond'),
		     updated_at = now()
		 WHERE id = $1
		   AND status = 'processing'`,
		jobID,
		errMsg,
		retryAfter.Milliseconds(),
	)

	return err
}

// UpsertCall creates or refreshes the call record for this event.
func (s *Store) UpsertCall(ctx context.Context, e Event) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO calls (call_id, account_id, status, duration_sec, recording_url, updated_at)
		 VALUES ($1, $2, $3, $4, $5, now())
		 ON CONFLICT (call_id) DO UPDATE SET
		     status        = EXCLUDED.status,
		     duration_sec  = EXCLUDED.duration_sec,
		     recording_url = EXCLUDED.recording_url,
		     updated_at    = now()`,
		e.CallID, e.AccountID, e.Status, e.DurationSec, e.RecordingURL)
	return err
}

// MarkRecordingProcessed flags the call's recording as handled.
func (s *Store) MarkRecordingProcessed(ctx context.Context, callID string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE calls SET recording_processed = TRUE, updated_at = now()
		 WHERE call_id = $1`, callID)
	return err
}

// IncrementAccountStats folds one completed call into the durable aggregate.
func (s *Store) IncrementAccountStats(ctx context.Context, accountID string, durationSec int) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO account_stats (account_id, call_count, total_duration_sec)
		 VALUES ($1, 1, $2)
		 ON CONFLICT (account_id) DO UPDATE SET
		     call_count         = account_stats.call_count + 1,
		     total_duration_sec = account_stats.total_duration_sec + EXCLUDED.total_duration_sec`,
		accountID, durationSec)
	return err
}

// AccountStats reads the durable aggregate. A missing account reads as zero.
func (s *Store) AccountStats(ctx context.Context, accountID string) (Stats, error) {
	var st Stats
	err := s.pool.QueryRow(ctx,
		`SELECT call_count, total_duration_sec FROM account_stats WHERE account_id = $1`,
		accountID).Scan(&st.CallCount, &st.TotalDurationSec)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stats{}, nil
	}
	if err != nil {
		return Stats{}, err
	}
	return st, nil
}

// AllAccountStats returns the durable aggregates used to rebuild
// the in-memory stats cache after process startup.
func (s *Store) AllAccountStats(
	ctx context.Context,
) (map[string]Stats, error) {
	rows, err := s.pool.Query(
		ctx,
		`SELECT account_id, call_count, total_duration_sec
		 FROM account_stats`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]Stats)

	for rows.Next() {
		var (
			accountID string
			st        Stats
		)

		if err := rows.Scan(
			&accountID,
			&st.CallCount,
			&st.TotalDurationSec,
		); err != nil {
			return nil, err
		}

		result[accountID] = st
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return result, nil
}
