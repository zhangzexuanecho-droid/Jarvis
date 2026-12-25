"""Container heartbeat probe for the email worker."""

import asyncio
import os
import sys

from redis.asyncio import Redis

HEARTBEAT_KEY = "jarvis:heartbeat:email_worker"


async def _check() -> bool:
    redis = Redis.from_url(
        os.environ["REDIS_URL"],
        decode_responses=True,
    )
    try:
        return bool(await redis.get(HEARTBEAT_KEY))
    finally:
        await redis.aclose()


def main() -> None:
    """Exit successfully only when a fresh worker heartbeat exists."""

    if not asyncio.run(_check()):
        sys.exit(1)


if __name__ == "__main__":
    main()
