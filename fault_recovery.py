import os
import json
import asyncio
import logging
from redis.asyncio import Redis
from ledger import STREAM_KEY, GROUP_NAME, DEAD_LETTER_KEY, open_ledger, save_event

# Configure structured logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class DistributedFaultRecoveryManager:
    def __init__(self, redis_url=None, db_path=None, stream_key=STREAM_KEY,
                 group_name=GROUP_NAME, dead_letter_key=DEAD_LETTER_KEY, max_deliveries=5):
        redis_host = os.getenv("REDIS_HOST", "127.0.0.1")
        redis_port = os.getenv("REDIS_PORT", "6379")
        self.redis_url = redis_url or f"redis://{redis_host}:{redis_port}"
        self.db_path = db_path or os.getenv("DB_PATH", "afaos_audit.db")
        self.redis = None
        self.db_conn = None
        self.stream_key = stream_key
        self.group_name = group_name
        self.dead_letter_key = dead_letter_key
        self.max_deliveries = max_deliveries
        self.recovery_worker_name = "fault_recovery_daemon"

    async def initialize(self):
        """Establish high-concurrency asynchronous pool bindings."""
        self.redis = Redis.from_url(self.redis_url, decode_responses=True)
        self.db_conn = open_ledger(self.db_path)
        logging.info(f"⚙️ Distributed Fault Recovery Engine initialized on {self.redis_url}.")

    async def audit_and_recover_abandoned_tasks(self, idle_timeout_ms=30000) -> int:
        """
        Finds events that were read but never acknowledged (the PEL), takes them over
        with XCLAIM, saves them, and only then acknowledges. Returns how many were saved.
        """
        pending = await self.redis.xpending_range(
            self.stream_key, self.group_name, min="-", max="+", count=100, idle=idle_timeout_ms)
        recovered = 0

        for task in pending:
            msg_id = task["message_id"]
            tries = task["times_delivered"]
            logging.warning(f"⚠️ Stuck event {msg_id} (idle {task['time_since_delivered']}ms, tries {tries})")

            claimed = await self.redis.xclaim(
                self.stream_key, self.group_name, self.recovery_worker_name,
                min_idle_time=idle_timeout_ms, message_ids=[msg_id])

            for claim_id, payload in claimed:
                if tries >= self.max_deliveries:
                    # It keeps failing: park it in the dead-letter queue for a person to check.
                    await self.redis.lpush(self.dead_letter_key, json.dumps({"id": claim_id, "payload": payload}))
                    await self.redis.xack(self.stream_key, self.group_name, claim_id)
                    logging.error(f"☠️ Event {claim_id} moved to the dead-letter queue.")
                    continue
                try:
                    save_event(self.db_conn, claim_id, payload, self.recovery_worker_name)
                except Exception as e:
                    logging.error(f"❌ Could not save {claim_id}, will retry later: {e}")
                    continue
                await self.redis.xack(self.stream_key, self.group_name, claim_id)
                recovered += 1
                logging.info(f"🏁 [RECOVERY COMPLETED]: Saved and acknowledged event {claim_id}.")

        return recovered

    async def run_forever(self, interval_sec=10, idle_timeout_ms=30000):
        while True:
            try:
                await self.audit_and_recover_abandoned_tasks(idle_timeout_ms)
            except Exception as e:
                if "NOGROUP" in str(e):
                    logging.info("ℹ️ Waiting for the worker to create the stream.")
                else:
                    logging.error(f"❌ Recovery check failed: {e}")
            await asyncio.sleep(interval_sec)

    async def close(self):
        """Drop socket maps cleanly during lifecycle exit."""
        if self.redis:
            await self.redis.aclose()
        if self.db_conn:
            self.db_conn.close()
        logging.info("🔒 Fault recovery engine connections closed safely.")

async def main():
    manager = DistributedFaultRecoveryManager()
    await manager.initialize()
    try:
        await manager.run_forever()
    finally:
        await manager.close()

if __name__ == "__main__":
    asyncio.run(main())
