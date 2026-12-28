# Local-first Durable Job Queue development plan

Make worker failure and redelivery easy to understand with a single SQLite file. Document what the application must do to make side effects idempotent.

**Design reference** · [River](https://riverqueue.com/docs/reliable-workers)

These are proposed milestones. Each stage includes a check that demonstrates the result.

## Next · Recovery demonstration

Run two workers, terminate one after a simulated effect and show the lease transfer in the event log.

**Acceptance check** · Prove a stale token cannot acknowledge work and a deduplicated fixture records one external effect despite two attempts.

## Then · Operator view

Explain retries and dead letters with lease owner, next attempt and a filtered timeline.

**Acceptance check** · Exercise a retry storm and a poison job. Check dashboard counts against SQL and verify that payloads are hidden by default.

## Later · Capacity guide

Measure queue latency and SQLite contention as worker count rises on a shared local disk.

**Acceptance check** · Report repeated runs, busy retries, throughput and p95 wait. Document the saturation point on the tested host only.

[Back to the README](README.md)
