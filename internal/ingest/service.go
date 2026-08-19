// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"github.com/redis/go-redis/v9"
	"log/slog"
	"sync"
	"time"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const (
	recordingWork      = 50 * time.Millisecond
	recordingPoll      = 100 * time.Millisecond
	recordingRetryBase = 250 * time.Millisecond
	recordingLease     = 30 * time.Second
)

// Service ingests webhook deliveries.
type Service struct {
	store  *store.Store
	cache  *stats.Cache
	rdb    *redis.Client
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New builds a Service.
func New(
	s *store.Store,
	c *stats.Cache,
	rdb *redis.Client,
	log *slog.Logger,
) *Service {
	ctx, cancel := context.WithCancel(context.Background())

	svc := &Service{
		store:  s,
		cache:  c,
		rdb:    rdb,
		log:    log,
		ctx:    ctx,
		cancel: cancel,
	}

	svc.wg.Add(1)
	go svc.recordingWorker()

	return svc
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {

	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.ProcessEvent(ctx, rec)
	if err != nil {
		return err
	}

	if !inserted {
		s.log.Info(
			"duplicate delivery ignored",
			"event_id",
			evt.EventID,
		)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	s.cache.Record(rec.AccountID, rec.DurationSec)

	return nil
}

func (s *Service) recordingWorker() {
	defer s.wg.Done()

	ticker := time.NewTicker(recordingPoll)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return

		case <-ticker.C:
			for {
				processed, err := s.processNextRecordingJob()
				if err != nil {
					s.log.Error(
						"recording worker error",
						"err", err,
					)
					break
				}

				if !processed {
					break
				}

				select {
				case <-s.ctx.Done():
					return
				default:
				}
			}
		}
	}
}

func (s *Service) processNextRecordingJob() (bool, error) {
	job, err := s.store.ClaimRecordingJob(
		s.ctx,
		recordingLease,
	)
	if err != nil {
		return false, err
	}

	if job == nil {
		return false, nil
	}

	if err := s.processRecordingJob(job); err != nil {
		retryDelay := recordingRetryBase * time.Duration(job.AttemptCount)

		retryErr := s.store.RetryRecordingJob(
			s.ctx,
			job.ID,
			err.Error(),
			retryDelay,
		)
		if retryErr != nil {
			return true, retryErr
		}

		s.log.Error(
			"recording processing failed; scheduled retry",
			"job_id", job.ID,
			"call_id", job.CallID,
			"attempt", job.AttemptCount,
			"retry_after", retryDelay,
			"err", err,
		)

		return true, nil
	}

	if err := s.store.CompleteRecordingJob(
		s.ctx,
		job.ID,
		job.CallID,
	); err != nil {
		return true, err
	}

	s.log.Info(
		"recording processed",
		"job_id", job.ID,
		"call_id", job.CallID,
		"attempt", job.AttemptCount,
	)

	return true, nil
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecordingJob(
	job *store.RecordingJob,
) error {
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()

	case <-time.After(recordingWork):
		return nil
	}
}
func (s *Service) Shutdown(ctx context.Context) error {
	s.cancel()

	done := make(chan struct{})

	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}
