# OTLP Tail Sampler

A FastAPI + SQLite tail-sampling collector for OTLP/HTTP JSON traces. It keeps a
trace only when an ERROR span arrives during that trace's two-second collection
window, then archives the whole trace and exposes it on a small web UI.

## The rule that matters

A successful root span can be exported long before the failing child span shows
up. This service therefore cannot decide on the first span:

1. The first span of a trace opens a **2 second window** and takes one of 16
   trace slots.
2. Spans are grouped by `traceId`, de-duplicated by `spanId`, and capped at 64
   distinct spans per trace.
3. When the window closes the trace is decided:
   - **no ERROR span → dropped**, the slot is released immediately;
   - **at least one ERROR span → the entire trace is written to SQLite** in one
     transaction, and the slot is released only after the commit succeeds.
4. Spans for a trace whose window has closed are rejected, even if the trace is
   still waiting to be written.
5. At 16 occupied slots only *new* trace ids are refused; traces already
   admitted keep collecting until their own window closes.

Slots count both open traces and error traces that have expired but not yet
been committed, so the number of traces occupying the budget never exceeds the
configured capacity.

### Partial success

A rejected span never poisons the rest of the batch. Valid, in-window spans are
stored normally and the OTLP response reports the rejection count:

```json
{
  "partialSuccess": {
    "rejectedSpans": 2,
    "acceptedSpans": 5,
    "errorMessage": "rejected 2 span(s): capacity=1, window_closed=1"
  }
}
```

Rejection reasons: `capacity`, `window_closed`, `span_limit`, `invalid_span`.
A fully accepted export returns `{}` per the OTLP spec.

### Pause / resume

Archiving can be paused from the page or via `POST /api/archive/pause`. Traces
that expire while paused keep exactly the spans they held at expiry (later spans
are still refused), stay in memory, and stay invisible on the page. When
archiving resumes — or when a failed SQLite write later succeeds — every pending
trace is written automatically. Write failures use exponential backoff (max
30s) and never lose the expired content.

## Outbound handoff exports

When a paying party has to import an archived trace into their own tracing
backend, the archive detail page (`/traces/{traceId}`) can produce a sanitised
OTLP/HTTP JSON document ready to `POST /v1/traces`.

1. Tick the services that are allowed to leave the boundary and submit the
   form. Only spans belonging to those services end up in the file.
2. Each kept span retains just its resource `service.name`, a legal span
   `kind`, a legal status `code` and its original `startTimeUnixNano` /
   `endTimeUnixNano`. Other attributes, events, links and the status message
   are omitted. Every operation name is replaced by the placeholder `span`.
3. A brand new `traceId` is minted for the file and every span gets a brand new
   unique `spanId`. Retained spans are attached to their nearest retained
   ancestor along the original parent chain; a span whose ancestors were all
   deselected becomes a root.
4. A parent-chain cycle, an empty/unknown selection or a file-save failure is
   reported on the page and no download is offered for that attempt.
5. Generated files are listed on the detail page with their services and
   parent/child tree and a permanent download link
   (`GET /handoffs/{handoffId}/download`).

### Archive versions and immutable downloads

Every trace carries an `archive_version`. Re-archiving the same trace id
replaces its spans and bumps the version, while previously generated handoff
files stay byte-identical on disk: their sha256 is verified on every download,
so replacing the trace or restarting the service never changes what an existing
download URL returns. Files are stored inside the persisted volume next to the
SQLite database (default `data/handoffs`, override with `HANDOFF_DIR`). An
older SQLite volume created before this feature is migrated in place — its
traces keep version 1 and handoffs can be generated from them immediately.

## Run with Docker Compose

```bash
docker compose up --build
# open http://localhost:8000
```

Data is persisted in the `sampler-data` volume. Environment overrides can be
set in a `.env` file next to `docker-compose.yml`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8000` | host port |
| `SAMPLE_WINDOW_SECONDS` | `2` | collection window per trace |
| `MAX_ACTIVE_TRACES` | `16` | traces occupying slots |
| `MAX_SPANS_PER_TRACE` | `64` | distinct spans kept per trace |
| `DB_PATH` | `/data/traces.db` | SQLite file (container) |
| `HANDOFF_DIR` | `/data/handoffs` | generated handoff files (container) |
| `LOG_LEVEL` | `INFO` | log level |

## Run locally

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
pytest -q
```

## Sending traces

```bash
curl -s http://localhost:8000/v1/traces \
  -H 'Content-Type: application/json' \
  -d '{
    "resourceSpans": [{
      "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
      "scopeSpans": [{"scope": {"name": "demo"}, "spans": [{
        "traceId": "0123456789abcdef0123456789abcdef",
        "spanId": "0123456789abcdef",
        "name": "POST /checkout",
        "kind": 2,
        "startTimeUnixNano": "1700000000000000000",
        "endTimeUnixNano": "1700000000500000000",
        "status": {"code": 2, "message": "payment declined"}
      }]}]
    }]
  }'
```

Only OTLP/HTTP JSON is decoded; protobuf exports receive HTTP 415.

## HTTP endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/traces` | OTLP/HTTP JSON export |
| `GET` | `/` | overview: status, archived traces, pause/resume |
| `GET` | `/traces/{traceId}` | every archived span of one trace, handoff form and files |
| `POST` | `/traces/{traceId}/handoffs` | generate a sanitised handoff export for selected services |
| `GET` | `/handoffs/{handoffId}/download` | download one generated handoff file (immutable bytes) |
| `GET` | `/api/status` | sampler state and counters |
| `GET` | `/api/traces` | archived traces (`limit`, `offset`) |
| `GET` | `/api/traces/{traceId}` | archived trace as JSON |
| `POST` | `/api/archive/pause` · `/api/archive/resume` | pause / resume archiving |
| `GET` | `/healthz` | liveness |

## Layout

```
app/otlp.py      OTLP/HTTP JSON parsing and response shaping
app/sampler.py   window/slot state machine, dedupe, cap, pause, retry
app/storage.py   transactional SQLite archive, migration and handoff files
app/handoff.py   sanitised OTLP export generation (ids, pruning, reparenting)
app/main.py      FastAPI app factory, routes, templates
tests/           sampler, handoff and HTTP-level tests
```
