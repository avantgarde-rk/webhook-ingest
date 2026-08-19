CREATE TABLE IF NOT EXISTS recording_jobs (
    id              BIGSERIAL PRIMARY KEY,
    call_id         TEXT NOT NULL UNIQUE,
    account_id      TEXT NOT NULL,
    recording_url   TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempt_count   INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT recording_jobs_status_check
        CHECK (status IN ('pending', 'processing', 'completed'))
);

CREATE INDEX IF NOT EXISTS idx_recording_jobs_pending
ON recording_jobs (next_attempt_at)
WHERE status = 'pending';