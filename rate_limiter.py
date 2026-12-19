import asyncio
import time
import logging
import uuid
from redis.asyncio import Redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Runs inside Redis as one step: drop old entries, count, and record the request only if allowed.
SLIDING_WINDOW = """
redis.call('zremrangebyscore', KEYS[1], 0, ARGV[1])
local count = redis.call('zcard', KEYS[1])
if count >= tonumber(ARGV[2]) then return {0, count} end
redis.call('zadd', KEYS[1], ARGV[3], ARGV[4])
redis.call('expire', KEYS[1], ARGV[5])
return {1, count + 1}
"""

class DistributedRateLimiter:
    def __init__(self, redis_url="redis://127.0.0.1:6379"):
        self.redis_url = redis_url
        self.redis = None

    async def initialize(self):
        """Establish connection pools to the memory cache layer."""
        self.redis = Redis.from_url(self.redis_url, decode_responses=True)
        logging.info("⚙️ Rate-Limiting Gatekeeper initialized.")

    async def is_allowed(self, client_id: str, max_requests: int = 5, window_seconds: int = 10) -> bool:
        """
        Validates if a specific transaction client can proceed using a sliding window.
        Returns True if allowed, False if throttled.
        """
        current_time = time.time()
        key = f"rate_limit:{client_id}"

        # Clear out requests that fell outside the old sliding time window
        clear_before = current_time - window_seconds

        try:
            allowed, count = await self.redis.eval(
                SLIDING_WINDOW, 1, key,
                clear_before, max_requests, current_time, str(uuid.uuid4()), window_seconds + 5)

            if not allowed:
                logging.warning(f"🚨 [RATE LIMIT EXCEEDED]: Client '{client_id}' throttled! Current count: {count}/{max_requests}")
                return False

            logging.info(f"✅ [REQUEST ALLOWED]: Client '{client_id}' passed gatekeeper check. Count: {count}/{max_requests}")
            return True
            
        except Exception as e:
            logging.error(f"❌ Rate limiter fallback failure: {e}")
            return True # Fail-open in production to maintain service availability

    async def close(self):
        if self.redis:
            await self.redis.aclose()
            logging.info("🔒 Rate limiter connections dropped cleanly.")

async def main():
    limiter = DistributedRateLimiter()
    await limiter.initialize()
    
    # Simulate a rapid traffic burst from client 'orchestrator_node_1'
    client = "orchestrator_node_1"
    print(f"\n🚀 Launching rate-limiting burst simulation for: {client}...")
    
    try:
        for i in range(7):
            allowed = await limiter.is_allowed(client_id=client, max_requests=5, window_seconds=10)
            if not allowed:
                print(f"🛑 Drop packet {i+1}: Rate limit active.")
            await asyncio.sleep(0.2) # Fast burst hitting the gatekeeper
    finally:
        await limiter.close()

if __name__ == "__main__":
    asyncio.run(main())
