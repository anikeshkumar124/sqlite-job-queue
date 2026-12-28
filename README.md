# SQLite Job Queue

A durable local task queue demonstrating reliable backend patterns with the Python standard library and SQLite.

## Features

- Transactional worker claims using `BEGIN IMMEDIATE` to avoid duplicate simultaneous claims.
- Persistent JSON payloads and results, idempotency keys with conflict detection.
- Expiring worker leases, token fencing to reject stale completions, retry backoff and dead-letter state.
- WAL mode, ready-job index, queue status and job inspection.
- Eight unit tests for lease recovery, retry limits, exclusivity, persistence and idempotency.

## Try it

Requires Python 3.10+. No additional packages.

```sh
python queuecli.py --self-test
python queuecli.py put '{"operation":"summarize","document_id":"demo"}' --key example-1
python queuecli.py claim --lease 120
python queuecli.py stats
```

The claim command returns the job ID and lease token. Substitute those values in:

```sh
python queuecli.py finish JOB_ID LEASE_TOKEN --result '{"status":"ok"}'
python queuecli.py inspect JOB_ID
```

To report failure instead, use `python queuecli.py fail JOB_ID LEASE_TOKEN "temporary error"`. A subsequent claim recovers expired leases and can select jobs whose retry delay has elapsed.

## State machine

```text
queued --> leased --> done
             |
             +--> queued (retry or expired lease)
             |
             +--> dead (attempt limit exhausted)
```

The database is the source of truth. Claims increment attempts atomically, and completing or failing a job requires its current, unexpired token. Idempotency keys prevent accidental duplicate enqueue operations, not duplicate effects in the worker.

## Scope

An educational, single-host queue using SQLite. Delivery is at-least-once when workers crash; handlers must be idempotent. There is no background daemon, distributed consensus, automatic worker execution, authentication, or lease renewal. Do not enqueue secrets in a shared database. AI-assisted implementation; independently validate before production use.
