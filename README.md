# Local-first Durable Job Queue

Run a durable job queue with Go and a SQLite file. Enqueue work, stop a worker mid-job, and inspect how leases, retries, and fencing tokens handle recovery.

[Detailed reference](REFERENCE.md) · [Architecture](REFERENCE.md#architecture) · [Commands](REFERENCE.md#commands)

[Development plan and acceptance checks](DIRECTION.md)

## Setup

Requires Go 1.26.

Run these commands from the repository root.

```text
go build -o jobqueue .
./jobqueue enqueue -kind email -payload '{"to":"user@example.com"}' -priority 20
./jobqueue work -kind email
./jobqueue inspect
./jobqueue web
```

Use `-priority` to place urgent work ahead of normal work.

Higher values run first.

The default priority is zero.

Use `-run-at` or `-run-after` to delay leasing.

Run the deterministic showcase with this command.

```text
go run . demo
```

The demo prints a command that opens the dashboard for its database.

Run a worker with a browser dashboard on the same database.

```text
./jobqueue work -kind email &
./jobqueue web
```

Open the printed address in a browser.

Keep the store small while a worker runs with this command.

```text
./jobqueue work -kind email -retention-age 168h -retention-max-events 1000 &
```

The worker removes old terminal jobs every hour.

Run several workers on one database file.

```text
./jobqueue work -kind email &
./jobqueue work -kind email &
./jobqueue web
```

Each worker claims jobs atomically from the shared file.

No job runs twice, even when workers start together.

Load sample jobs with this command.

```text
go run . seed -db queue.db
go run . inspect -db queue.db
```

Inspect and requeue a dead-lettered job with these commands.

```text
go run . history <id> -db queue.db
go run . requeue <id> -db queue.db
```

Apply a retention policy with this command.

```text
go run . prune -age 168h -db queue.db
```

Export job histories before pruning when an archive must include old terminal work.

```text
go run . export -db queue.db -out history.jsonl
go run . verify -in history.jsonl
```

The `verify` command reads the archive into memory.

It does not open the live queue database.

## Verification

Run the full test suite with this command.

```text
go test -v -count=1 -race ./...
```

Run static checks with these commands.

```text
go vet ./...
go build ./...
```

Run queue benchmarks with this command.

```text
go test ./internal/queue -run '^$' -bench Benchmark -benchmem -count=1
```

Verification status: local tests, race tests, formatting, vet, and build pass.

CI runs module verification on a clean Ubuntu module cache.

The managed local cache cannot complete module verification without write access.

CI runs the same checks on Ubuntu with the race detector.

The web tests cover the dashboard, the JSON API, payload escaping, and access control.

The export tests cover versioned JSON Lines output, stable history order, and filters.

The archive tests cover valid histories, corrupt records, references, transitions, and retained suffixes.

The verification test proves that the live database snapshot stays unchanged.

The shared-file tests cover multi-process leases, recovery, and worker scaling.

The retention tests cover the age limit, the event cap, and idempotent runs.

The worker tests cover scheduled auto-retention beside normal processing.

The lease tests cover deadline extension, fencing, and long-running handlers.

## Limitations

SQLite serializes writes through one store connection.

A sustained backlog can exceed the writer's capacity.

Jobs and events remain until an operator removes them.

The `prune` command removes terminal jobs and old events.

Auto-retention runs only while a worker with limits is running.

Stop every worker, and old terminal jobs stay until the next prune.

A high-priority stream can delay lower-priority jobs until aging lifts them.

Workers share one file, so scaling across hosts needs a shared filesystem.

The dashboard requeues dead letters, but it does not enqueue, edit, or delete jobs.

Export does not recover history removed by retention.

Run export before pruning when an archive must preserve old terminal jobs.

Basic Auth sends the password in clear text without TLS.

Add a reverse proxy with HTTPS for any shared deployment.

Handlers must honor context cancellation when a worker loses its lease.

The verifier checks archives in memory.

It does not repopulate SQLite or recover data removed by retention.

A retained event suffix passes with a warning about missing earlier events.
