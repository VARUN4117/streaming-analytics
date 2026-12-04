# Case 4: Real-Time Streaming Analytics for a Media Platform (SC3436)

Local prototype: synthetic viewer events -> **SQS (Floci)** -> batch consumer -> per-video stats -> **S3 archive (Floci)**.

## Architecture
```mermaid
flowchart LR
  D[React dashboard] -->|/api/events| P[Producer: Flask]
  P -->|SendMessageBatch| Q[(SQS viewer-events)]
  Q -->|ReceiveMessage, 50 per batch| C[Consumer thread]
  C --> ST[Per-video stats]
  C -->|PutObject| S[(S3 viewer-archive)]
  C -->|DeleteMessageBatch after archive| Q
  D -->|pause/resume| C
  ST -->|/api/status, polled every 1s| D
```
Kubernetes/Kinesis are not used. Real AWS behaviour such as ordering and visibility timeouts is only what Floci emulates.

## Setup
1. Start Floci (see https://floci.io/) so it listens on `http://localhost:4566`. If different, set `AWS_ENDPOINT_URL`.
2. `pip install -r requirements.txt`
3. `python app.py`, then open http://localhost:5000 (needs internet once for React from cdnjs).

Fallback (only with instructor approval): `USE_LOCAL_SIM=1 python app.py`. The dashboard then shows **LOCAL SIMULATION**.

## Required test
Click **Run required test** (or `curl -X POST localhost:5000/api/selftest`). It pauses the consumer, sends 500 events,
checks the backlog, resumes, and verifies recovery. Results are saved in `test_results.json`.
Manual version: Pause consumer, Send burst of 500 twice, watch backlog grow, Resume, watch it drain to 0.

## Design notes
- Archive before delete: a crash re-delivers events instead of losing them. Duplicates are dropped by `event_id`.
- "Backlog" = events sent minus events processed; "SQS queue depth" is the value from `GetQueueAttributes`.
- Evidence of local AWS calls: the dashboard's AWS API calls panel and screenshots (add yours to `screenshots/`).

## Files
`app.py` backend and consumer | `static/index.html` dashboard | `PROMPT.md` AI prompt | `test_results.json` test output
