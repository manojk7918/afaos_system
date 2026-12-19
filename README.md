# AFAOS: Fault-tolerant event processing pipeline

A small Python backend that takes transaction events from a queue and records them in an audit database, without losing events when something fails. Built with help from an AI assistant.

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
docker compose up -d --build
docker exec afaos_orchestrator python3 trigger.py      # send a test payment
curl http://localhost:8000/metrics                     # health and counts
docker exec afaos_orchestrator python3 test_orchestrator.py
```

## Limits

- Single worker and a single SQLite file: not built for high volume.
- The rate limiter allows requests if it cannot reach Redis.
- `circuit_breaker.py` and the other utility scripts are standalone; the worker does not use them.
- No authentication on Redis or the API: for local use only.
