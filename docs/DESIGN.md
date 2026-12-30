# Design notes

The inbox ledger and local projection are written in one SQLite transaction. This provides exactly-once local effects within this database boundary, not global exactly-once delivery.

Use a stable provider event ID only when its uniqueness and retry semantics are documented. Scope keys by provider, tenant, match, or feed partition as required.

For remote side effects, write an outbox record in the same transaction and dispatch asynchronously with a destination idempotency key. SQLite is a single-process reference choice; distributed deployments need explicit partition ownership, transaction isolation, retention, replay, and failover decisions.
