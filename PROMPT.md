# Original AI prompt (replace with your own wording and keep the final version you actually used)

Build a local prototype of a real-time streaming analytics system for a video platform.
Stack: Python Flask backend + React dashboard (single HTML page served by Flask).
Cloud: use Floci (local AWS emulator, endpoint http://localhost:4566, dummy credentials) with boto3.
Data flow: dashboard -> POST /api/events -> producer sends synthetic viewer events (play, pause, buffer,
complete) to an SQS queue -> a background consumer reads in batches of 50 -> updates per-video statistics
(events, plays, average watch time, buffering, completes) -> archives each processed batch to an S3 bucket
-> deletes messages only after archiving.
Constraints: synthetic data only, no real AWS, no secrets, SQS is at-least-once so dedupe by event_id.
Dashboard: send N events, send burst of 500, pause/resume consumer, reset, live counters and backlog,
per-video table, AWS API call log.
Required test: pause consumer, send 500 events, show backlog = 500, resume, verify backlog returns to 0,
processed = sent, per-video counts match, all events archived. Save expected vs actual to test_results.json.
