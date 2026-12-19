"""Send one test payment into the queue: docker exec afaos_orchestrator python3 trigger.py"""
import asyncio
import os
import uuid
import redis.asyncio as aioredis
from ledger import STREAM_KEY

async def main():
    host = os.getenv("REDIS_HOST", "127.0.0.1")
    client = aioredis.from_url(f"redis://{host}:6379", decode_responses=True)
    reference = f"TXN-{uuid.uuid4().hex[:6]}"
    msg_id = await client.xadd(STREAM_KEY, {"reference_id": reference, "type": "payment", "amount": "5000"})
    print(f"Sent {reference} to the stream as {msg_id}")
    await client.aclose()

asyncio.run(main())
