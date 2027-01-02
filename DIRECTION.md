# Local-first Durable Job Queue development plan

Make worker failure and redelivery easy to understand with one SQLite file.
Document the application rules for idempotent side effects.

**Design reference** · [River](https://riverqueue.com/docs/reliable-workers)

The [roadmap](ROADMAP.md) records status, acceptance criteria, and verification commands.

## Complete · Recovery demonstration

Two worker instances now demonstrate lease transfer after a simulated effect.

The demo rejects the stale token and records one fake destination effect across two attempts.

## Next · Operator view

Explain retries and dead letters with lease owner, next attempt, and filtered timelines.

**Acceptance check** · Exercise a retry storm and a poison job.
Match dashboard counts against SQL.
Hide payloads by default.

## Later · Capacity guide

Measure queue latency and SQLite contention as worker count rises on one local disk.

**Acceptance check** · Report repeated runs, busy retries, throughput, and p95 wait.
Document the tested host's saturation point.

[Back to the README](README.md)
