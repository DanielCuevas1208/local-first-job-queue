# Local-first Durable Job Queue

Study a payment notification that retries after a worker crash.
The queue uses Go, SQLite, leases, retries, fencing tokens, and an append-only event log.

[Architecture and reference](REFERENCE.md) · [Roadmap](ROADMAP.md) · [Release notes](RELEASE_NOTES.md)

## Prerequisites

Install Go 1.26 or later.

Run commands from the repository root.

## Runnable example

Run the deterministic showcase.

```text
go run . demo -run 3s
```

The command creates a temporary SQLite database and removes it after the run.

## Expected result

The recovery section prints a lease transfer and one accepted external effect.

```text
Recovery demonstration
----------------------
  worker A applied receipt-001, then terminated before acknowledgement.
  worker B recovered the lease and reused receipt-001 (deduplicated=true).
  event log: enqueued -> leased -> recovered -> leased -> acknowledged
  stale token acknowledgement: rejected (complete job: lease lost)
  external effects recorded: 1
```

## Operate a queue

Build the command.

```text
go build -o jobqueue .
```

Enqueue work, start a worker, and inspect the queue.

```text
./jobqueue enqueue -kind email -payload '{"to":"user@example.com"}' -priority 20
./jobqueue work -kind email
./jobqueue inspect
```

Use `-run-after` for delayed work and `-idempotency-key` for duplicate submissions.

Inspect a job, requeue a dead letter, or prune terminal history.

```text
./jobqueue history <id> -db queue.db
./jobqueue requeue <id> -db queue.db
./jobqueue prune -age 168h -db queue.db
```

Export history before pruning.

```text
./jobqueue export -db queue.db -out history.jsonl
./jobqueue verify -in history.jsonl
```

The verifier reads the archive without opening the live queue database.

## Verification

Run the available local checks.

```text
go mod verify
go test -v -count=1 -race ./...
go vet ./...
go build ./...
go test ./internal/queue -run '^$' -bench Benchmark -benchmem -count=1
```

Use [GitHub Actions](https://github.com/DanielCuevas1208/local-first-job-queue/actions/workflows/ci.yml) as the merge gate.

## Limitations

SQLite serializes writes, so a sustained backlog can exceed local writer capacity.

Workers need a shared filesystem when they run on separate hosts.

Handlers must honor context cancellation after lease loss.

The fake destination demonstrates cooperation through an idempotency key.
It does not provide an outbox or transactional delivery.

Retention removes terminal jobs and event history permanently.

Export cannot recover history removed by retention.

Basic Auth needs HTTPS from a reverse proxy for shared deployments.

## Further reading

Read the [architecture and command reference](REFERENCE.md).

Track completed work and future slices in the [roadmap](ROADMAP.md).

Review the [release notes](RELEASE_NOTES.md) for the current demonstration evidence.
