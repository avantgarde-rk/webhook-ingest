# Webhook Ingestion Reliability Fix

## 1. What Was Broken

The original webhook ingestion service worked under normal sequential requests, but it had several correctness and reliability problems under concurrency, failures, and application restarts.

### Duplicate webhook race condition

The original implementation used a check-then-insert flow:

1. Check whether `event_id` already exists.
2. If not, insert the event.
3. Update the call.
4. Increment account statistics.

This is unsafe when duplicate webhook deliveries arrive concurrently.

Two requests can both execute the existence check before either inserts the event. Both requests then believe the event is new and process it, resulting in duplicate events and incorrect account statistics.

### Partial persistence

Webhook processing consisted of several independent database operations.

If event insertion succeeded but a later operation failed, such as updating the call or account statistics, the database could be left in a partially processed state.

A retry could then see the existing event and incorrectly treat the webhook as already completed.

### Stats cache data race

The in-memory account statistics cache protected reads with an `RWMutex`, but writes were not synchronized.

Concurrent webhook processing could therefore cause:

- data races
- lost increments
- incorrect call counts
- incorrect duration totals

### Recording processing lifecycle issue

Recording work was originally launched using an asynchronous goroutine associated with the request processing path.

This introduced two problems:

- HTTP request cancellation could interfere with background processing.
- Process termination or deployment could permanently lose in-memory recording work.

### Cache state lost after restart

Account statistics were durable in PostgreSQL, but the application served statistics from an in-memory cache.

After an application restart, that cache started empty, so persisted statistics could temporarily appear as zero.

---

## 2. Idempotency and Deduplication Strategy

PostgreSQL is used as the authoritative idempotency mechanism.

A unique constraint/index is enforced on:

`events.event_id`

Webhook insertion uses:

`INSERT ... ON CONFLICT DO NOTHING`

The result of the insert determines whether the current request owns processing of the event.

If the insert succeeds, processing continues.

If the event already exists, the request is treated as a duplicate and returns successfully without applying its side effects again.

This removes the race condition caused by performing a separate existence check before insertion.

### Why PostgreSQL instead of Redis?

Redis could implement deduplication using operations such as `SETNX`, but the actual webhook state is persisted in PostgreSQL.

Using Redis as a separate source of truth would introduce a distributed consistency problem.

For example:

1. Redis marks an event as processed.
2. PostgreSQL fails before committing the event.
3. A retry checks Redis.
4. Redis reports the event as already processed.
5. The webhook is permanently lost.

By keeping idempotency and business state inside PostgreSQL, they can participate in the same database transaction.

Redis can still be useful for caching or performance optimizations, but correctness does not depend on it.

---

## 3. Transactional Webhook Processing

Webhook processing is now performed transactionally.

The transaction includes the durable operations associated with accepting an event:

- inserting the webhook event
- upserting the call
- incrementing account statistics
- enqueueing recording work when a recording URL exists

If any operation fails, the entire transaction is rolled back.

This guarantees that the system cannot permanently record an event as processed while missing its related business updates.

It also allows failed ingestion attempts to be retried safely.

---

## 4. Concurrency-Safe Statistics Cache

The in-memory statistics cache is protected using the existing mutex for both reads and writes.

`Get` uses a read lock, while mutations such as `Record` and cache restoration use a write lock.

This prevents concurrent webhook requests from overwriting each other's updates.

The implementation was verified using concurrent tests and Go's race detector.

---

## 5. Durable Recording Processing

Recording processing was moved from request-scoped asynchronous work to a durable job model.

A `recording_jobs` table stores background recording work.

The job is created in the same transaction as the webhook's other durable state.

This means that once webhook ingestion succeeds, recording work cannot disappear simply because the application process terminates.

A background worker continuously claims available recording jobs and processes them independently of the original HTTP request.

---

## 6. Safe Concurrent Workers

Recording workers claim jobs using database locking semantics based on:

`FOR UPDATE SKIP LOCKED`

This allows multiple worker instances to operate concurrently without processing the same available job at the same time.

A claimed job transitions through states such as:

`pending -> processing -> completed`

On successful completion, the recording job and corresponding call state are updated consistently.

---

## 7. Retry and Crash Recovery

Failed recording jobs are not silently discarded.

Failures are recorded and the job is scheduled for retry with a delay.

The system also handles workers that crash after claiming a job.

A job left in `processing` for longer than the configured processing lease is considered stale and can be reclaimed by another worker.

Fresh processing jobs are not reclaimed.

This prevents both permanent job loss and premature duplicate processing.

---

## 8. Graceful Worker Lifecycle

The recording worker runs using a service-level context rather than the HTTP request context.

Therefore, completing or cancelling the webhook request does not cancel accepted background work.

The service also tracks worker goroutines and provides controlled shutdown behavior so the application can stop cleanly.

---

## 9. Cache Recovery After Restart

PostgreSQL remains the durable source of truth for account statistics.

During application startup, existing values from `account_stats` are loaded into the in-memory cache.

Therefore, restarting or redeploying the application does not cause the statistics endpoint to temporarily return zero for previously processed accounts.

---

## 10. Verification

The implementation includes regression tests covering:

- normal webhook ingestion
- sequential duplicate delivery
- concurrent duplicate delivery
- transaction rollback and retry
- concurrent statistics updates
- recording work surviving request cancellation
- durable recording job creation
- recording job claiming and completion
- concurrent worker claiming
- stale processing-job recovery
- protection of fresh processing jobs
- durable statistics loading

The complete test suite was also executed using Go's race detector.

Example:

```bash
go test -race -p 1 ./...