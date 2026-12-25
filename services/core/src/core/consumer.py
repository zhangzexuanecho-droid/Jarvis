"""Redis Streams consumer for email.processed.v1 events."""

import asyncio
import traceback
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import UUID, uuid4

import structlog
from redis.exceptions import RedisError
from shared_contracts import EmailProcessedEvent

from core.service import CoreService, TriageOutcome

EMAIL_EVENT_STREAM = "jarvis:events:email"
CONSUMER_GROUP = "cg-core"
CONSUMER_NAME = "core-1"
DLQ_STREAM = "jarvis:dlq:email"
RETRY_KEY_PREFIX = "jarvis:retry"
RETRY_TTL_SECONDS = 24 * 60 * 60
MAX_PROCESS_ATTEMPTS = 3
REDIS_READ_RETRY_SECONDS = 1.5

logger = structlog.get_logger("core.consumer")


class RedisStreamClient(Protocol):
    """Async Redis commands used by the stream consumer."""

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "0",
        mkstream: bool = False,
    ) -> object: ...

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> object: ...

    async def xack(self, name: str, groupname: str, *ids: str) -> int: ...

    async def xadd(
        self,
        name: str,
        fields: Mapping[str, str],
    ) -> bytes | str: ...

    async def incr(self, name: str) -> int: ...

    async def expire(self, name: str, time: int) -> bool: ...

    async def delete(self, *names: str) -> int: ...

    async def ping(self) -> bool: ...

    async def aclose(self) -> None: ...


def _decode(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, str):
        return value
    raise ValueError("Redis stream values must be strings or bytes")


def _decode_event(fields: Mapping[str, object]) -> EmailProcessedEvent:
    raw_event = fields.get("event")
    if raw_event is None:
        raise ValueError("Redis stream entry does not contain an event field")
    return EmailProcessedEvent.model_validate_json(_decode(raw_event))


def _normalize_fields(raw_fields: Mapping[object, object]) -> dict[str, object]:
    normalized: dict[str, object] = {}
    for raw_key, raw_value in raw_fields.items():
        value: object = _decode(raw_value) if isinstance(raw_value, (bytes, str)) else raw_value
        normalized[_decode(raw_key)] = value
    return normalized


def _extract_entries(response: object) -> list[tuple[str, dict[str, object]]]:
    stream_groups: list[tuple[object, object]] = []
    if isinstance(response, Mapping):
        stream_groups.extend(response.items())
    elif isinstance(response, Sequence) and not isinstance(
        response,
        (str, bytes, bytearray),
    ):
        for stream_group in response:
            if not isinstance(stream_group, Sequence) or isinstance(
                stream_group,
                (str, bytes, bytearray),
            ):
                continue
            if len(stream_group) == 2:
                stream_groups.append((stream_group[0], stream_group[1]))

    if not stream_groups:
        return []

    entries: list[tuple[str, dict[str, object]]] = []
    for _stream_name, raw_entries in stream_groups:
        if not isinstance(raw_entries, Sequence) or isinstance(
            raw_entries,
            (str, bytes, bytearray),
        ):
            continue
        for raw_entry in raw_entries:
            if not isinstance(raw_entry, Sequence) or isinstance(
                raw_entry,
                (str, bytes, bytearray),
            ):
                continue
            if len(raw_entry) != 2:
                continue
            raw_message_id, raw_fields = raw_entry
            if not isinstance(raw_fields, Mapping):
                continue
            entries.append((_decode(raw_message_id), _normalize_fields(raw_fields)))
    return entries


class RedisStreamConsumer:
    """At-least-once stream loop with database-idempotent side effects and DLQ."""

    def __init__(
        self,
        redis: RedisStreamClient,
        service: CoreService,
        *,
        consumer_name: str = CONSUMER_NAME,
    ) -> None:
        self._redis = redis
        self._service = service
        self._consumer_name = consumer_name

    async def ensure_group(self) -> None:
        """Create the consumer group at stream offset zero or reuse it."""

        try:
            await self._redis.xgroup_create(
                EMAIL_EVENT_STREAM,
                CONSUMER_GROUP,
                id="0",
                mkstream=True,
            )
        except RedisError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def run(self, *, block_ms: int = 5000, count: int = 10) -> None:
        """Consume events forever until the owning lifespan task is cancelled."""

        await self._initialize_read_position(count=count)
        pending_recovery = False

        while True:
            try:
                if pending_recovery:
                    await self._drain_pending(count=count)
                    pending_recovery = False

                response = await self._redis.xreadgroup(
                    groupname=CONSUMER_GROUP,
                    consumername=self._consumer_name,
                    streams={EMAIL_EVENT_STREAM: ">"},
                    count=count,
                    block=block_ms,
                )
                for message_id, fields in _extract_entries(response):
                    await self.handle_message(message_id, fields)
            except RedisError as exc:
                no_group = "NOGROUP" in str(exc).upper()
                logger.warning(
                    "redis_stream_read_failed",
                    error_type=type(exc).__name__,
                    no_group=no_group,
                )
                if no_group:
                    try:
                        await self.ensure_group()
                        await self._drain_pending(count=count)
                        pending_recovery = False
                    except RedisError as recovery_exc:
                        logger.warning(
                            "redis_stream_group_recovery_failed",
                            error_type=type(recovery_exc).__name__,
                        )
                        pending_recovery = True
                else:
                    pending_recovery = True
                await asyncio.sleep(REDIS_READ_RETRY_SECONDS)

    async def _initialize_read_position(self, *, count: int) -> None:
        while True:
            try:
                await self.ensure_group()
                await self._drain_pending(count=count)
                return
            except RedisError as exc:
                logger.warning(
                    "redis_stream_startup_failed",
                    error_type=type(exc).__name__,
                )
                await asyncio.sleep(REDIS_READ_RETRY_SECONDS)

    async def _drain_pending(self, *, count: int) -> None:
        """Drain unacknowledged entries assigned to this consumer before new reads."""

        while True:
            response = await self._redis.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=self._consumer_name,
                streams={EMAIL_EVENT_STREAM: "0"},
                count=count,
            )
            entries = _extract_entries(response)
            if not entries:
                return
            for message_id, fields in entries:
                await self.handle_message(message_id, fields)

    async def _retry_count(self, message_id: str) -> int:
        retry_key = f"{RETRY_KEY_PREFIX}:{message_id}"
        attempts = await self._redis.incr(retry_key)
        await self._redis.expire(retry_key, RETRY_TTL_SECONDS)
        return int(attempts)

    async def _clear_retry(self, message_id: str) -> None:
        await self._redis.delete(f"{RETRY_KEY_PREFIX}:{message_id}")

    async def _dead_letter(
        self,
        *,
        message_id: str,
        fields: Mapping[str, object],
        trace_id: UUID,
        error: BaseException,
        error_trace: str,
    ) -> None:
        raw_event = fields.get("event", "")
        raw_event_text = (
            raw_event.decode("utf-8", errors="replace")
            if isinstance(raw_event, bytes)
            else str(raw_event)
        )
        try:
            await self._redis.xadd(
                DLQ_STREAM,
                {
                    "event": raw_event_text,
                    "error": error_trace,
                },
            )
            await self._redis.xack(EMAIL_EVENT_STREAM, CONSUMER_GROUP, message_id)
            await self._clear_retry(message_id)
        except RedisError:
            logger.exception(
                "dlq_redis_write_failed",
                stream_message_id=message_id,
            )
            return

        try:
            await self._service.record_dlq_alert(
                trace_id=trace_id,
                stream_message_id=message_id,
                error_type=type(error).__name__,
            )
        except Exception:
            logger.exception(
                "dlq_alert_failed",
                stream_message_id=message_id,
                error_type=type(error).__name__,
            )

    async def handle_message(
        self,
        message_id: str,
        fields: Mapping[str, object],
    ) -> None:
        """Process, retry, DLQ, and ACK one stream entry."""

        try:
            event = _decode_event(fields)
        except Exception as exc:
            trace_id = uuid4()
            structlog.contextvars.clear_contextvars()
            structlog.contextvars.bind_contextvars(trace_id=str(trace_id))
            await self._dead_letter(
                message_id=message_id,
                fields=fields,
                trace_id=trace_id,
                error=exc,
                error_trace=traceback.format_exc(),
            )
            return

        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(trace_id=str(event.trace_id))

        for _ in range(MAX_PROCESS_ATTEMPTS):
            try:
                outcome = await self._service.process_email(event)
            except Exception as exc:
                attempts = await self._retry_count(message_id)
                if attempts >= MAX_PROCESS_ATTEMPTS:
                    await self._dead_letter(
                        message_id=message_id,
                        fields=fields,
                        trace_id=event.trace_id,
                        error=exc,
                        error_trace=traceback.format_exc(),
                    )
                    return
                await asyncio.sleep(2 ** (attempts - 1))
                continue

            await self._redis.xack(EMAIL_EVENT_STREAM, CONSUMER_GROUP, message_id)
            await self._clear_retry(message_id)
            self._log_success(message_id, outcome)
            return

    @staticmethod
    def _log_success(message_id: str, outcome: TriageOutcome) -> None:
        logger.info(
            "email_event_processed",
            stream_message_id=message_id,
            email_id=str(outcome.email_id),
            priority=outcome.priority.value,
            duplicate=outcome.duplicate,
            notified=outcome.notified,
        )
