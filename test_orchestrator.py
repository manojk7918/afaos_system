"""Tests for the main promises of the system. They need a running Redis.

They use Redis database 15 and a temporary SQLite file, so real data is not touched.
"""
import asyncio
import os
import tempfile
import unittest
from fault_recovery import DistributedFaultRecoveryManager
from orchestrator import IntegratedOrchestrator

REDIS_URL = f"redis://{os.getenv('REDIS_HOST', '127.0.0.1')}:6379/15"
STREAM, GROUP, DLQ = "test:stream", "test:group", "test:dlq"


class TestAFAOS(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.worker = self.new_worker("worker-1")
        await self.worker.initialize_system()
        # The rate limiter must use the same test database.
        await self.worker.redis.flushdb()
        await self.worker.ensure_consumer_group()
        self.recovery = DistributedFaultRecoveryManager(
            REDIS_URL, self.db_path, STREAM, GROUP, DLQ, max_deliveries=3)
        await self.recovery.initialize()

    async def asyncTearDown(self):
        await self.worker.redis.flushdb()
        await self.recovery.close()
        await self.worker.close()
        self.tmp.cleanup()

    def new_worker(self, name, **extra):
        return IntegratedOrchestrator(name, REDIS_URL, self.db_path, STREAM, GROUP, "test:lock", **extra)

    async def deliver(self):
        """Add one event and let the worker read it, without processing it yet."""
        await self.worker.redis.xadd(STREAM, {"reference_id": "TXN-1", "type": "payment"})
        response = await self.worker.redis.xreadgroup(GROUP, "worker-1", {STREAM: ">"}, count=1)
        return response[0][1][0]

    def rows(self):
        return self.worker.db_conn.execute("SELECT COUNT(*) FROM execution_audit_logs").fetchone()[0]

    async def pending(self):
        return (await self.worker.redis.xpending(STREAM, GROUP))["pending"]

    async def test_saved_event_is_acknowledged(self):
        msg_id, payload = await self.deliver()
        self.assertTrue(await self.worker.handle_message(msg_id, payload))
        self.assertEqual((self.rows(), await self.pending()), (1, 0))

    async def test_failed_save_is_not_acknowledged(self):
        msg_id, payload = await self.deliver()
        self.worker.db_conn.execute("DROP TABLE execution_audit_logs")
        self.assertFalse(await self.worker.handle_message(msg_id, payload))
        self.assertEqual(await self.pending(), 1)

    async def test_same_event_is_saved_only_once(self):
        msg_id, payload = await self.deliver()
        await self.worker.process_transaction_event(msg_id, payload)
        await self.worker.process_transaction_event(msg_id, payload)
        self.assertEqual(self.rows(), 1)

    async def test_recovery_saves_a_stuck_event(self):
        await self.deliver()  # the worker "crashes" before saving
        await asyncio.sleep(0.2)
        self.assertEqual(await self.recovery.audit_and_recover_abandoned_tasks(idle_timeout_ms=100), 1)
        self.assertEqual((self.rows(), await self.pending()), (1, 0))

    async def test_event_that_keeps_failing_goes_to_dead_letter_queue(self):
        await self.deliver()
        self.recovery.db_conn.execute("DROP TABLE execution_audit_logs")
        for _ in range(3):
            await asyncio.sleep(0.2)
            await self.recovery.audit_and_recover_abandoned_tasks(idle_timeout_ms=100)
        self.assertEqual(await self.worker.redis.llen(DLQ), 1)
        self.assertEqual(await self.pending(), 0)

    async def test_rate_limit_allows_exactly_three(self):
        results = [await self.worker.rate_limiter.is_allowed("t", max_requests=3, window_seconds=10)
                   for _ in range(5)]
        self.assertEqual(results, [True, True, True, False, False])

    async def test_throttled_event_waits_and_is_saved(self):
        self.worker.max_requests, self.worker.window_seconds = 1, 1
        for _ in range(2):
            msg_id, payload = await self.deliver()
            self.assertTrue(await self.worker.handle_message(msg_id, payload))
        self.assertEqual((self.rows(), await self.pending()), (2, 0))

    async def test_lock_is_exclusive_and_renewable(self):
        second = self.new_worker("worker-2")
        await second.initialize_system()
        self.assertTrue(await self.worker.acquire_distributed_lock())
        self.assertFalse(await second.acquire_distributed_lock())
        self.assertTrue(await self.worker.renew_lock())
        self.assertFalse(await second.renew_lock())
        await second.close()  # must not remove the first worker's lock
        self.assertEqual(await self.worker.redis.get("test:lock"), "worker-1")


if __name__ == "__main__":
    unittest.main()
