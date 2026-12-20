# AFAOS: Fault-tolerant event processing pipeline

[![tests](https://github.com/manojk7918/afaos_system/actions/workflows/test.yml/badge.svg)](https://github.com/manojk7918/afaos_system/actions/workflows/test.yml)

A small Python backend that takes transaction events from a queue and records them in an audit database, without losing events when something fails. Built with help from an AI assistant.

## Architecture

```mermaid
flowchart LR
    T[trigger.py] --> S[(Redis Stream)]
    S --> O["orchestrator.py<br/>lock + rate limiter"]
    O -->|1. save| L["ledger.py"]
    L --> D[(SQLite, WAL mode)]
    O -->|2. XACK after saving| S
    S -.->|not acknowledged for 30 s| F[fault_recovery.py]
    F -->|save, then XACK| L
    F -.->|keeps failing| Q[[dead-letter queue]]
```

## How an event flows

1. The event is added to a **Redis Stream** (the queue).
2. The **orchestrator** reads it through a consumer group.
3. A **sliding-window rate limiter** allows 3 events per 10 seconds. Extra events wait.
4. The event is saved to **SQLite**.
5. Only after saving, the event is **acknowledged** (`XACK`).
6. If it was not acknowledged for 30 seconds, **fault_recovery** takes it over (`XCLAIM`) and saves it.
7. An event that keeps failing goes to a **dead-letter queue**.

## Design points

| Point | How |
|---|---|
| No lost events | Acknowledge only after the database commit |
| No duplicate rows | Stream message ID is the primary key |
| One active worker | Redis lock with expiry, renewed by a heartbeat, released only by its owner |
| Two services writing | SQLite WAL mode and a write timeout |

## Run

```bash
make up          # start the services
make send        # send a test payment
make test        # run the tests
make demo        # kill the worker midway and watch recovery (adds 6 test rows)
make benchmark   # load test, does not touch real data
curl http://localhost:8000/metrics
```

## Measured results

`make benchmark` on 20 December 2026, on one laptop with Docker. A simulated crash means the worker read an event and never acknowledged it.

| Measure | Result |
|---|---|
| Events sent | 1,000 |
| Simulated crashes (50 before saving, 50 after saving) | 100 |
| Events per second, one worker, rate limit off | 124 |
| Stuck events recovered | 100 of 100 |
| Lost events | 0 |
| Duplicate rows | 0 |
| Rate limit of 3 per 10 s, 100 rapid tries | 3 allowed |

The 100 stuck events were processed in 0.32 s once recovery ran (the test uses a 0.1 s idle time). With the real settings, `make demo` recovered a killed worker's event **32 seconds** after the kill, because recovery waits for 30 seconds of inactivity.

## Limits

- Single worker and a single SQLite file: not built for high volume.
- The rate limiter allows requests if it cannot reach Redis.
- `circuit_breaker.py` and the other utility scripts are standalone; the worker does not use them.
- No authentication on Redis or the API: for local use only.
