"""Polling loop that parses, classifies, and publishes email events."""

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

import httpx
import structlog
from redis.asyncio import Redis
from shared_contracts import (
    EmailProcessedEvent,
    EmailProcessedPayload,
    configure_logging,
)

from email_worker.config import Settings, get_settings
from email_worker.imap_client import EmailProvider, ImapEmailProvider, MailboxState
from email_worker.llm_client import LLMGatewayClient
from email_worker.models import (
    ClassificationDecision,
    ParsedEmail,
    RawEmailMessage,
)
from email_worker.parser import parse_email
from email_worker.rules import RuleEngine

EMAIL_EVENT_STREAM = "jarvis:events:email"
IMAP_STATE_KEY = "jarvis:email_worker:imap_state"
HEARTBEAT_KEY = "jarvis:heartbeat:email_worker"

logger = structlog.get_logger("email_worker.main")


class WorkerRedis(Protocol):
    """Redis commands required by the email worker."""

    async def get(self, name: str) -> bytes | str | None: ...

    async def set(self, name: str, value: str, *, ex: int | None = None) -> object: ...

    async def xadd(
        self,
        name: str,
        fields: dict[str, str],
    ) -> bytes | str: ...

    async def ping(self) -> bool: ...

    async def aclose(self) -> None: ...


class ClassificationClient(Protocol):
    """LLM gateway classifier boundary."""

    async def classify(
        self,
        email: ParsedEmail,
        *,
        trace_id: str,
    ) -> ClassificationDecision: ...


@dataclass
class ImapState:
    """Persisted IMAP cursor stored as JSON in Redis."""

    uidvalidity: int
    last_uid: int


class EmailWorker:
    """Execute the deterministic ingestion funnel one poll cycle at a time."""

    def __init__(
        self,
        *,
        redis: WorkerRedis,
        provider: EmailProvider,
        rules: RuleEngine,
        llm_client: ClassificationClient,
        poll_interval_seconds: int,
        clock: datetime | None = None,
    ) -> None:
        self._redis = redis
        self._provider = provider
        self._rules = rules
        self._llm_client = llm_client
        self._poll_interval = poll_interval_seconds
        self._clock = clock

    def _now(self) -> datetime:
        return (self._clock or datetime.now(UTC)).astimezone(UTC)

    async def _load_state(self) -> ImapState | None:
        raw = await self._redis.get(IMAP_STATE_KEY)
        if raw is None:
            return None
        try:
            decoded = raw.decode() if isinstance(raw, bytes) else raw
            payload = json.loads(decoded)
            return ImapState(
                uidvalidity=int(payload["uidvalidity"]),
                last_uid=int(payload["last_uid"]),
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            logger.warning("invalid_imap_state", error_type=type(exc).__name__)
            return None

    async def _save_state(self, state: ImapState) -> None:
        await self._redis.set(
            IMAP_STATE_KEY,
            json.dumps(
                {
                    "uidvalidity": state.uidvalidity,
                    "last_uid": state.last_uid,
                },
                separators=(",", ":"),
            ),
        )

    async def _initial_state(self, mailbox: MailboxState) -> ImapState:
        state = ImapState(
            uidvalidity=mailbox.uidvalidity,
            last_uid=mailbox.max_uid,
        )
        await self._save_state(state)
        logger.info(
            "imap_state_initialized",
            uidvalidity=mailbox.uidvalidity,
        )
        return state

    async def _publish_event(
        self,
        email: ParsedEmail,
        decision: ClassificationDecision,
        *,
        trace_id: str,
    ) -> bytes | str:
        now = self._now()
        event = EmailProcessedEvent(
            event_id=uuid4(),
            trace_id=UUID(trace_id),
            event_type="email.processed.v1",
            idempotency_key=email.idempotency_key,
            occurred_at=now,
            payload=EmailProcessedPayload(
                message_id=email.message_id,
                source=email.source,
                sender_email=email.sender_email,
                sender_name=email.sender_name,
                subject=email.subject,
                received_at=email.received_at,
                snippet=email.snippet,
                category=decision.category,
                priority=decision.priority,
                summary_zh=decision.summary_zh,
                action_required=decision.action_required,
                detected_deadline=decision.detected_deadline,
                classification_method=decision.classification_method,
                matched_rule_name=decision.matched_rule_name,
            ),
        )
        stream_id = await self._redis.xadd(
            EMAIL_EVENT_STREAM,
            {"event": event.model_dump_json()},
        )
        logger.info(
            "email_event_published",
            priority=decision.priority.value,
            classification_method=decision.classification_method.value,
            matched_rule_name=decision.matched_rule_name,
        )
        return stream_id

    async def _process_message(
        self,
        raw_message: RawEmailMessage,
        state: ImapState,
    ) -> tuple[ImapState, bool]:
        trace_id = str(uuid4())
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(trace_id=trace_id)
        email = parse_email(
            raw_message,
            self._rules.source_patterns,
            clock=self._now(),
        )
        rule_outcome = self._rules.evaluate(email)
        if rule_outcome is not None and rule_outcome.dropped:
            await self._provider.mark_seen(raw_message.uid)
            next_state = ImapState(
                uidvalidity=state.uidvalidity,
                last_uid=raw_message.uid,
            )
            await self._save_state(next_state)
            logger.info(
                "email_dropped_by_rule",
                matched_rule_name=rule_outcome.rule_name,
            )
            return next_state, False

        if rule_outcome is not None and rule_outcome.decision is not None:
            decision = rule_outcome.decision
        else:
            decision = await self._llm_client.classify(
                email,
                trace_id=trace_id,
            )

        await self._publish_event(email, decision, trace_id=trace_id)
        await self._provider.mark_seen(raw_message.uid)
        next_state = ImapState(
            uidvalidity=state.uidvalidity,
            last_uid=raw_message.uid,
        )
        await self._save_state(next_state)
        return next_state, True

    async def poll_once(self) -> int:
        """Run one poll cycle and return the number of published emails."""

        structlog.contextvars.clear_contextvars()
        state = await self._load_state()
        mailbox: MailboxState | None = None
        if state is None:
            mailbox = await self._provider.get_mailbox_state()
            state = await self._initial_state(mailbox)

        if mailbox is None:
            mailbox = await self._provider.get_mailbox_state()
        if mailbox.uidvalidity != state.uidvalidity:
            state = ImapState(
                uidvalidity=mailbox.uidvalidity,
                last_uid=mailbox.max_uid,
            )
            await self._save_state(state)
            logger.warning(
                "imap_uidvalidity_changed",
                uidvalidity=mailbox.uidvalidity,
            )
            return 0

        raw_messages = await self._provider.fetch_new_emails(state.last_uid)
        published = 0
        for raw_message in sorted(raw_messages, key=lambda item: item.uid):
            if raw_message.uid <= state.last_uid:
                continue
            try:
                state, was_published = await self._process_message(
                    raw_message,
                    state,
                )
            except Exception as exc:
                logger.error(
                    "email_processing_failed",
                    uid=raw_message.uid,
                    error_type=type(exc).__name__,
                )
                break
            if was_published:
                published += 1
        return published

    async def _write_heartbeat(self) -> None:
        await self._redis.set(
            HEARTBEAT_KEY,
            self._now().isoformat(),
            ex=self._poll_interval * 3,
        )

    async def run(self) -> None:
        """Poll forever and refresh the Redis heartbeat after every cycle."""

        while True:
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(
                    "email_poll_cycle_failed",
                    error_type=type(exc).__name__,
                )
            try:
                await self._write_heartbeat()
            except Exception as exc:
                logger.error(
                    "email_heartbeat_failed",
                    error_type=type(exc).__name__,
                )
            await asyncio.sleep(self._poll_interval)


async def run_worker(settings: Settings | None = None) -> None:
    """Create production dependencies and run the worker until cancelled."""

    configure_logging("email-worker")
    active_settings = settings or get_settings()
    redis = Redis.from_url(
        active_settings.redis_url.get_secret_value(),
        decode_responses=True,
    )
    try:
        await redis.ping()
        rules = RuleEngine.from_file(active_settings.rules_path)
        provider = ImapEmailProvider(active_settings)
        http_client = httpx.AsyncClient()
        try:
            llm_client = LLMGatewayClient(active_settings, http_client)
            worker = EmailWorker(
                redis=redis,
                provider=provider,
                rules=rules,
                llm_client=llm_client,
                poll_interval_seconds=active_settings.poll_interval_seconds,
            )
            await worker.run()
        finally:
            await http_client.aclose()
    finally:
        await redis.aclose()


def main() -> None:
    """CLI entrypoint for `python -m email_worker.main`."""

    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
