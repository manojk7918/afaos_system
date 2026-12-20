"""Load test with simulated crashes: make benchmark

Uses Redis database 14 and a temporary SQLite file, so real data is not touched.
A "crash" here means a worker reads an event and never acknowledges it.
"""
import asyncio
import logging
import os
import tempfile
import time

from fault_recovery import DistributedFaultRecoveryManager
from orchestrator import IntegratedOrchestrator

REDIS_URL = f"redis://{os.getenv('REDIS_HOST', '127.0.0.1')}:6379/14"
STREAM, GROUP, DLQ = "bench:stream", "bench:group", "bench:dlq"
EVENTS = 1000


async def main():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "bench.db")
        # A very high limit, so this measures processing speed and not the rate limit.
        worker = IntegratedOrchestrator("bench-worker", REDIS_URL, db_path, STREAM, GROUP,
                                        "bench:lock", max_requests=10 ** 9)
        await worker.initialize_system()
        logging.getLogger().setLevel(logging.CRITICAL)  # printing 1,000 logs would distort the timing
        await worker.redis.flushdb()
        await worker.ensure_consumer_group()
        recovery = DistributedFaultRecoveryManager(REDIS_URL, db_path, STREAM, GROUP, DLQ)
        await recovery.initialize()

        for i in range(EVENTS):
            await worker.redis.xadd(STREAM, {"reference_id": f"BENCH-{i}", "type": "payment"})

        start = time.perf_counter()
        crashed_before_save = crashed_after_save = 0
        for i in range(EVENTS):
            response = await worker.redis.xreadgroup(GROUP, "bench-worker", {STREAM: ">"}, count=1)
            msg_id, payload = response[0][1][0]
            if i % 20 == 0:
                crashed_before_save += 1
            elif i % 20 == 10:
                await worker.process_transaction_event(msg_id, payload)
                crashed_after_save += 1
            else:
                await worker.handle_message(msg_id, payload)
        normal_events = EVENTS - crashed_before_save - crashed_after_save
        throughput = EVENTS / (time.perf_counter() - start)

        await asyncio.sleep(0.2)
        start = time.perf_counter()
        recovered = 0
        while True:
            count = await recovery.audit_and_recover_abandoned_tasks(idle_timeout_ms=100)
            if not count:
                break
            recovered += count
        recovery_seconds = time.perf_counter() - start

        db = worker.db_conn
        rows = db.execute("SELECT COUNT(*) FROM execution_audit_logs").fetchone()[0]
        unique = db.execute("SELECT COUNT(DISTINCT workflow_id) FROM execution_audit_logs").fetchone()[0]
        pending = (await worker.redis.xpending(STREAM, GROUP))["pending"]

        allowed = 0
        for _ in range(100):
            allowed += await worker.rate_limiter.is_allowed("burst", max_requests=3, window_seconds=10)

        print(f"Events sent:                       {EVENTS}")
        print(f"Processed normally:                {normal_events}")
        print(f"Simulated crash before saving:     {crashed_before_save}")
        print(f"Simulated crash after saving:      {crashed_after_save}")
        print(f"Events per second (one worker):    {throughput:.0f}")
        print(f"Stuck events recovered:            {recovered}")
        print(f"Time to recover them (seconds):    {recovery_seconds:.2f}")
        print(f"Rows saved:                        {rows}")
        print(f"Lost events:                       {EVENTS - unique}")
        print(f"Duplicate rows:                    {rows - unique}")
        print(f"Still unacknowledged:              {pending}")
        print(f"Rate limit 3 per 10s, 100 tries:   {allowed} allowed")

        await worker.redis.flushdb()
        await recovery.close()
        await worker.close()


if __name__ == "__main__":
    asyncio.run(main())
