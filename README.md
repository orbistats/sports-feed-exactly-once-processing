<p align="center"><a href="https://orbistats.com"><img src="assets/banner.png" alt="Sports Feed Exactly-Once Processing" width="100%"></a></p>

<h1 align="center">Sports Feed Exactly-Once Processing</h1>
<p align="center"><strong>Idempotent event consumers, duplicate detection, atomic local effects, and retry-safe sports data pipelines.</strong></p>

---

## 1. What is Sports Feed Exactly-Once Processing?

Sports applications ingest a continuous stream of changing information: match events, score updates, clock changes, statistics, odds movements, and other feed messages. Messages may be delivered again when a consumer reconnects, a worker crashes before acknowledging a message, a broker retries an unacknowledged delivery, or an upstream service replays a feed segment.

**Exactly-once processing** is the engineering goal of ensuring that one logical event produces one business effect, even if the message is delivered multiple times. This is different from exactly-once delivery. Networks and message transports commonly provide at-least-once delivery: a consumer may see the same message more than once. A robust application makes its own processing idempotent.

This repository is a runnable Python reference implementation. It uses a durable processed-event ledger (an inbox) and a local projection stored in SQLite. The processor updates the projection and records the event identity inside the same database transaction. If the same event is delivered again, the processor detects its identity and skips the business effect.

### Example failure

Imagine a synthetic score update with event ID `demo-match-42-score-17`.

1. The consumer receives the event.
2. It updates the local score projection.
3. The worker crashes before acknowledging the transport message.
4. The transport redelivers the event.
5. Without deduplication, the application may apply the effect twice.
6. With a durable idempotency ledger, the second delivery is classified as a duplicate.

The important guarantee is bounded: **this implementation demonstrates exactly-once local database effects within one SQLite transaction boundary.** It does not promise exactly-once network delivery, global exactly-once behavior across multiple databases, or atomicity with remote services.

### Goals

- Stable event identity and duplicate detection.
- Durable inbox / processed-event ledger.
- Atomic local projection update and processed marker.
- Retry-safe processing after redelivery.
- Clear separation between transport acknowledgement and local commit.
- Synthetic sports-event examples.
- No provider-specific assumptions in the core library.

## 2. Key concepts

| Concept | Meaning |
|---|---|
| At-least-once delivery | A message can be delivered again until acknowledged. |
| Event identity | Stable key representing one logical event. |
| Idempotency | Repeating an operation does not repeat its business effect. |
| Inbox / ledger | Durable record of already processed event identities. |
| Atomic transaction | Projection and ledger commit together or roll back together. |
| Retry | Re-attempt after a transient failure. |
| Poison message | A message that repeatedly fails and needs quarantine. |
| Outbox | Durable intent to perform an external effect after local commit. |

## 3. Architecture

```text
Sports feed / message transport
              |
              v
       Consumer adapter
              |
              v
     Normalize event envelope
              |
              v
       Validate stable ID
              |
              v
      BEGIN DB TRANSACTION
              |
        Check inbox ledger
          /           \
      Already seen    New event
          |              |
       Duplicate      Apply local effect
                         |
                   Insert event ID
                         |
                       COMMIT
                         |
                         v
                Acknowledge message
```

The transport acknowledgement must happen only after the local transaction commits. If the worker crashes before commit, the event can be retried. If it crashes after commit but before acknowledgement, redelivery is harmless because the inbox ledger already contains the event identity.

## 4. Repository structure

```text
sports-feed-exactly-once-processing/
├── assets/banner.png
├── docs/DESIGN.md
├── examples/demo.py
├── src/exactly_once/
│   ├── __init__.py
│   ├── models.py
│   └── processor.py
├── tests/test_processor.py
├── .github/workflows/tests.yml
├── .gitignore
├── LICENSE
├── pyproject.toml
└── README.md
```

## 5. Quick start

Requirements: Python 3.10+. Core code uses only the Python standard library.

```bash
git clone https://github.com/YOUR-ORG/sports-feed-exactly-once-processing.git
cd sports-feed-exactly-once-processing
python -m venv .venv
# macOS/Linux: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -e .
python examples/demo.py
```

Run tests:

```bash
python -m unittest discover -s tests -v
```

No API key, network connection, broker, or live feed is required for the demo.

## 6. Normalized event envelope

```python
from exactly_once import FeedEvent

event = FeedEvent(
    event_id="synthetic-match-42-score-17",
    stream_id="synthetic-match-42",
    event_type="score_update",
    payload={"home": 2, "away": 1},
)
```

| Field | Purpose |
|---|---|
| `event_id` | Stable idempotency key for one logical event. |
| `stream_id` | Match, feed, tenant, or partition scope. |
| `event_type` | Application-defined category. |
| `payload` | JSON-serializable event data. |

The ID must remain stable across retries. Do not generate a fresh random ID on every delivery. If a provider documents a stable event identifier, use it according to its documented scope. If no such identifier exists, design a deterministic composite key only after understanding event semantics and correction behavior.

## 7. Working example

```python
from exactly_once import ExactlyOnceProcessor, FeedEvent

processor = ExactlyOnceProcessor("sports_events.sqlite3")
event = FeedEvent(
    event_id="demo-match-7-event-100",
    stream_id="demo-match-7",
    event_type="score_update",
    payload={"home": 1, "away": 0},
)

print(processor.process(event).status)  # processed
print(processor.process(event).status)  # duplicate
print(processor.get_projection("demo-match-7"))
processor.close()
```

The second delivery is recorded as a duplicate and does not apply the score effect again.

## 8. Processing lifecycle

1. Receive the message from a transport adapter.
2. Normalize the provider message into the internal envelope.
3. Validate the stable event ID and JSON payload.
4. Begin the database transaction.
5. Check whether the event identity has already committed.
6. If new, apply the local projection update.
7. Insert the processed-event identity.
8. Commit both changes atomically.
9. Acknowledge the transport message after commit.

Keep the acknowledgement in the transport adapter rather than hiding it inside the local processor. This makes the transaction boundary visible and easier to reason about.

## 9. Failure handling

| Failure point | Safe behavior |
|---|---|
| Before transaction | Retry; no local effect has committed. |
| During projection update | Roll back; retry can process the event. |
| Before ledger insert | Roll back; retry can process the event. |
| After ledger insert but before commit | Roll back if transaction never commits. |
| After commit, before acknowledgement | Redelivery becomes a duplicate. |
| Remote API call fails | Use an outbox and destination idempotency; local rollback cannot undo a remote call. |

The projection update and processed marker must share the same transaction. Otherwise, a crash can produce either a duplicated effect or a lost effect.

## 10. Retry and dead-letter strategy

Retry only transient failures. A production consumer should use bounded exponential backoff with jitter, preserve the original event identity, and record attempt metadata. Malformed payloads and permanent validation errors should not be retried forever. After a configured threshold, route poison messages to a dead-letter queue with the original message, error class, attempt count, and timestamps.

This project keeps broker-specific retry behavior out of the core because Kafka, RabbitMQ, cloud queues, and webhook delivery each have different acknowledgement and redelivery contracts.

## 11. Concurrency and scaling

SQLite is suitable for a compact, single-process reference implementation. It is not a universal distributed exactly-once coordinator. For multi-worker deployments:
- partition by a stable key such as match or feed partition;
- ensure one active logical owner per partition, or use a database with appropriate transaction isolation and uniqueness constraints;
- retain processed IDs for at least the maximum possible redelivery window;
- monitor lock contention and transaction duration;
- define ownership, failover, and replay behavior.

Technology-specific “exactly-once” features can have narrower scopes than their names suggest. Verify whether a guarantee covers producer writes, broker transactions, consumer offsets, local state, or external side effects.

## 12. External side effects and the outbox pattern

A database transaction cannot atomically commit local state and guarantee a remote HTTP request, email, or push notification. Do not call an external service inside the transaction and assume rollback can undo it.

A robust pattern is:
1. update the local projection;
2. record the inbox event ID;
3. insert an outbox command in the same transaction;
4. commit;
5. dispatch the outbox command asynchronously;
6. send an idempotency key to the destination;
7. mark the outbox item delivered.

The receiving service must also deduplicate or support idempotency. This repository documents the pattern but keeps the minimal core focused on local effects.

## 13. About Orbistats

<a href="https://orbistats.com">Orbistats</a> is the sports-data brand associated with this repository's sports-feed context. Sports applications that consume changing match information need reliable ingestion and predictable downstream state. Exactly-once local processing is one design technique that can sit between feed ingestion and application projections, dashboards, notifications, or analytics.

Official Orbistats resources:
- [Orbistats website](https://orbistats.com)
- [Sports Data API documentation](https://docs.orbistats.com/products/sports-data-api.html)
- [Developer documentation](https://docs.orbistats.com/)
- [Getting started guide](https://docs.orbistats.com/getting-started/index.html)

The documented customer feed supports REST pull, Server-Sent Events (SSE), and WebSocket delivery. The feed documentation describes `orbistatsId` as an event identifier and documents cursor-based REST continuation (`cursor` saved and sent as `since`) plus SSE resumption using `Last-Event-ID`. These are verified feed capabilities; this repository's SQLite inbox is an independent application-side reference, not an Orbistats delivery guarantee.

This repository does not claim that Orbistats guarantees exactly-once delivery. It does not invent Orbistats event IDs, endpoint paths, authentication headers, payload schemas, rate limits, or service guarantees. No Orbistats API adapter is included. Add provider integration only after checking the current official documentation and confirming the exact contract. All demo data and event IDs in this repository are synthetic.

## 14. Observability checklist

Track received messages, unique events processed, duplicate deliveries, processing failures, retry attempts, oldest unacknowledged message, dead-letter count, transaction duration, and outbox backlog. Useful structured log fields include `event_id`, `stream_id`, `event_type`, `status`, `attempt`, `consumer`, and `correlation_id`. Avoid logging secrets or unrestricted personal data.

## 15. Testing

The included standard-library test suite covers:
- first delivery is processed;
- redelivery is detected as duplicate;
- duplicate does not apply the effect twice;
- separate streams have separate projections;
- invalid event IDs and non-JSON payloads are rejected;
- processed identity and projection survive restart;
- a failed transaction leaves no partial effect or processed marker.

```bash
python -m unittest discover -s tests -v
```

All fixtures are synthetic and are not real Orbistats feed messages.

## 16. Image prompts

The actual banner is included at `assets/banner.png`.

**Improved README banner prompt (1600×500)**

> Create a premium 1600x500 GitHub README banner for “Sports Feed Exactly-Once Processing”. Dark midnight-navy sports technology aesthetic with cyan and electric-blue highlights. Show live match events moving through validation, event identity check, duplicate shield, atomic database transaction, and a single confirmed output. Add subtle stadium lighting and a global data-grid motif. Use clear enterprise developer-tool typography and balanced negative space. Do not invent API endpoints or provider guarantees.

**Social preview prompt (1200×630)**

> Create a 1200x630 social preview for an open-source repository titled “Sports Feed Exactly-Once Processing”. Illustrate one synthetic score event delivered twice: the first passes idempotency validation and commits once; the second is identified as a duplicate and does not repeat the business effect. Modern navy/cyan sports-data aesthetic, polished technical diagram, legible title, minimal labels, no fake vendor logos.

## 17. Backlinks and external discovery plan

The README links contextually to the official Orbistats homepage. For relevant external references:
1. Publish a technical article explaining at-least-once delivery, idempotent consumers, and exactly-once local effects.
2. Include a runnable example and link to this repository as the implementation.
3. Share an architecture/failure-sequence diagram in developer communities that welcome technical tutorials.
4. Submit the project to relevant curated GitHub topic lists and open-source directories that accept this type of tool.
5. If Orbistats maintains a relevant developer resources page, request inclusion only when useful and approved by the site owner.
6. Keep the repository name and description consistent across technical posts.
7. Avoid paid link schemes, comment spam, or implying an endorsement or partnership that has not been granted.

Check external pages for relevance and submission rules before submitting. Backlinks are not guaranteed.

## 18. GitHub repository metadata

**Repository name:** `sports-feed-exactly-once-processing`

**Description:** `Python reference implementation for idempotent sports-feed consumers, duplicate detection, atomic local processing, retry-safe event handling and SQLite persistence.`

**Website:** `https://orbistats.com`

**Topics:** `sports-data`, `exactly-once-processing`, `event-processing`, `idempotency`, `duplicate-detection`, `event-driven-architecture`, `message-consumer`, `reliable-messaging`, `python`, `sqlite`, `orbistats`

## 19. Roadmap

- [ ] Transactional outbox dispatcher
- [ ] Processed-event retention policy
- [ ] Dead-letter queue adapter interface
- [ ] Async consumer example
- [ ] Metrics exporter
- [ ] Broker-specific adapters after contract verification
- [ ] Concurrency and load benchmarks

## 20. Contributing

Contributions are welcome. Include focused tests for behavior changes, preserve the distinction between delivery and processing guarantees, and keep provider-specific assumptions in separate adapters.

## 21. License

MIT License. See [LICENSE](LICENSE).

---

<p align="center"><strong>Receive more than once. Apply the business effect once.</strong><br><a href="https://orbistats.com">Orbistats</a></p>
