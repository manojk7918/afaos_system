import os
import asyncio
import logging
import json
import signal
import uuid
from datetime import datetime, timezone
from redis.asyncio import Redis
from rate_limiter import DistributedRateLimiter  # Day 33 gatekeeper
from ledger import STREAM_KEY, GROUP_NAME, open_ledger, save_event

# --- STRUCTURED JSON LOGGING SETUP ---
class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": "afaos_orchestrator",
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
        }
        return json.dumps(log_record)

# Initialize root JSON logging handler
handler = logging.StreamHandler()
handler.setFormatter(JSONFormatter())

logger = logging.getLogger()
logger.setLevel(logging.INFO)
# Clear any default handlers to avoid duplicate log entries
logger.handlers = [handler]

# Lua scripts run inside Redis as one step: "check the owner, then act".
RENEW_LOCK = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('expire', KEYS[1], ARGV[2]) else return 0 end"
RELEASE_LOCK = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"


class IntegratedOrchestrator:
    def __init__(self, instance_id=None, redis_url=None, db_path=None,
                 stream_key=STREAM_KEY, group_name=GROUP_NAME,
                 lock_key="lock:workflow:fa15b023-5e8c-411a-bd63-902fd7b8e1a4",
                 lock_ttl=60, max_requests=3, window_seconds=10):
        self.instance_id = instance_id or str(uuid.uuid4())

        # Read environment variables set by Docker-Compose, fallback to localhost for bare-metal
        redis_host = os.getenv("REDIS_HOST", "127.0.0.1")
        redis_port = os.getenv("REDIS_PORT", "6379")

        self.redis_url = redis_url or f"redis://{redis_host}:{redis_port}"
        self.db_path = db_path or os.getenv("DB_PATH", "afaos_audit.db")
        self.stream_key = stream_key
        self.group_name = group_name
        self.lock_key = lock_key
        self.lock_ttl = lock_ttl
        self.max_requests = max_requests
        self.window_seconds = window_seconds

        # Core layers
        self.redis = None
        self.rate_limiter = None
        self.db_conn = None

    async def initialize_system(self):
        """Bootstrap database tables, Redis connections, and distributed rate-limiter."""
        logging.info(f"Initializing permanent relational storage engine layer: {self.db_path}")
        self.db_conn = open_ledger(self.db_path)

        logging.info(f"Initializing high-concurrency Asynchronous Redis Connection Pools on {self.redis_url}...")
        self.redis = Redis.from_url(self.redis_url, decode_responses=True)

        # Initialize the gatekeeper companion module
        self.rate_limiter = DistributedRateLimiter(redis_url=self.redis_url)
        await self.rate_limiter.initialize()

    async def acquire_distributed_lock(self) -> bool:
        """Secure single-instance distributed lock execution safety."""
        is_locked = await self.redis.set(self.lock_key, self.instance_id, ex=self.lock_ttl, nx=True)
        if is_locked:
            logging.info(f"🔒 [LOCK ACQUIRED]: Successfully locked key '{self.lock_key}' for instance {self.instance_id}")
            return True
        return False

    async def renew_lock(self) -> bool:
        """Push the lock expiry forward, only if this instance still owns it."""
        return bool(await self.redis.eval(RENEW_LOCK, 1, self.lock_key, self.instance_id, self.lock_ttl))

    async def keep_lock_alive(self, worker_task):
        """Heartbeat: renew the lock while the worker runs. Stop the worker if the lock is lost."""
        while True:
            await asyncio.sleep(self.lock_ttl / 3)
            if not await self.renew_lock():
                logging.error("❌ Lock lost. Stopping this worker.")
                worker_task.cancel()
                return

    async def ensure_consumer_group(self):
        try:
            await self.redis.xgroup_create(self.stream_key, self.group_name, id="0", mkstream=True)
        except Exception as e:
            if "BUSYGROUP" not in str(e):
                raise
            logging.info(f"👥 [CONSUMER GROUP ACTIVE]: Group '{self.group_name}' already exists.")

    async def process_transaction_event(self, event_id: str, payload: dict) -> bool:
        """Save one event to SQLite. Returns False if it could not be saved."""
        try:
            save_event(self.db_conn, event_id, payload, self.instance_id)
            logging.info(f"💾 [SQLITE PERSISTED]: Event {event_id} committed securely to disk archive.")
            return True
        except Exception as e:
            logging.error(f"❌ Failed to archive transaction log down to disk: {e}")
            return False

    async def handle_message(self, msg_id: str, payload: dict) -> bool:
        """Wait for the rate limit, save, and only then acknowledge."""
        # Over the limit: wait and try again. Nothing is dropped.
        while not await self.rate_limiter.is_allowed(
                client_id=self.instance_id, max_requests=self.max_requests, window_seconds=self.window_seconds):
            await asyncio.sleep(1)

        if not await self.process_transaction_event(msg_id, payload):
            # No acknowledgement: the event stays pending and fault_recovery retries it.
            return False

        await self.redis.xack(self.stream_key, self.group_name, msg_id)
        return True

    async def run_event_listener_loop(self):
        """Continuously polls for incoming events while routing through admission gatekeeper."""
        await self.ensure_consumer_group()
        logging.info("🚀 Orchestrator active and parsing transactions.")

        try:
            while True:
                # Read stream payloads as a consumer worker node
                response = await self.redis.xreadgroup(
                    self.group_name, self.instance_id, {self.stream_key: ">"}, count=1, block=1000)

                for _stream, messages in response or []:
                    for msg_id, payload in messages:
                        logging.info(f"📥 Inbound Stream event intercepted: {msg_id}")
                        await self.handle_message(msg_id, payload)

                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            pass

    async def close(self):
        """Cleanly close all communication pipes and databases."""
        if self.redis:
            # Release lock context safely before leaving
            if await self.redis.eval(RELEASE_LOCK, 1, self.lock_key, self.instance_id):
                logging.info("🔒 [LOCK RELEASED]: System lock key dropped cleanly during shutdown.")
            await self.redis.aclose()
        if self.rate_limiter:
            await self.rate_limiter.close()
        if self.db_conn:
            self.db_conn.close()
        logging.info("🔒 System connections shut down gracefully.")

async def main():
    orchestrator = IntegratedOrchestrator()
    await orchestrator.initialize_system()

    if not await orchestrator.acquire_distributed_lock():
        logging.error("❌ Concurrency lock execution conflict! Another orchestrator instance is running. Aborting.")
        orchestrator.db_conn.close()
        return

    worker = asyncio.create_task(orchestrator.run_event_listener_loop())
    heartbeat = asyncio.create_task(orchestrator.keep_lock_alive(worker))
    # "docker stop" sends SIGTERM: stop cleanly so the lock is released.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, worker.cancel)

    try:
        await worker
    except asyncio.CancelledError:
        pass
    finally:
        heartbeat.cancel()
        await orchestrator.close()

if __name__ == "__main__":
    asyncio.run(main())
