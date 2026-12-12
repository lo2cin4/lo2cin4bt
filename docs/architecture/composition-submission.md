# Strategy composition submission contract

`POST /api/app/compositions` requires an `Idempotency-Key` header containing
1–128 ASCII letters, digits, underscores or hyphens. The existing job body and
128 KiB request limit are unchanged. Clients should generate a fresh random key
for a deliberate new composition and reuse the same key and body after an
uncertain response. An old frontend without the header must be refreshed.

The HTTP adapter validates the job, verifies source identities and writes the
immutable config. It commits a small SQLite claim before submitting to the
existing FIFO, then records the returned batch ID. Retries return the same live
batch, including its current progress. Object key order does not affect the
request hash; source order remains significant. A different body with an
existing key returns `composition_submission_conflict` (409).

An interrupted enqueue or receipt write leaves a durable unconfirmed claim.
`composition_submission_unconfirmed` (409) means the request is still processing
or its outcome cannot be established; no second batch is created. If the server
restarts or its bounded batch history is pruned, a saved receipt returns
`composition_submission_unavailable` (409). Check the Run Center and saved
compositions before deliberately creating a new operation. This is at-most-once
submission for a retained key, not automatic crash recovery of the FIFO.

The browser saves one pending request in session storage before sending. A
network error or invalid receipt retains the confirmation dialog. Refreshing
the same tab restores the exact pending request. Storage failures stop sending.
A successful valid batch response clears the matching pending record. Explicit
discard only discards the browser retry record; it does not cancel the original
job or delete its server receipt. Closing a browser session or creating a new
intent is not a retry of the old key.

The receipt database is `outputs/app/composition_submissions.sqlite3`. It stores
only keys, request hashes, server-session IDs and batch IDs. It does not contain
financial series or replace source reservations, result packages, run history,
the scheduler or Rust computation. Same-origin protection, source admission,
execution-time source validation and result publication continue to apply.

Check [the native submission handler](../../desktop/src-tauri/src/scheduler/composition.rs),
`plotter/web/tests/compositionSubmission.test.ts`
and `plotter/web/e2e/composition-submission.spec.ts`.
