"""Offline unit tests for email_worker parsing, rules, fallback, and publishing."""

import hashlib
import json
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from email.header import Header
from email.message import EmailMessage
from pathlib import Path
from typing import cast

import httpx
import pytest
import structlog
from email_worker.config import Settings
from email_worker.imap_client import EmailProvider, ImapEmailProvider, MailboxState
from email_worker.llm_client import LLMGatewayClient
from email_worker.main import (
    EMAIL_EVENT_STREAM,
    IMAP_STATE_KEY,
    EmailWorker,
)
from email_worker.models import (
    ClassificationDecision,
    ParsedEmail,
    RawEmailMessage,
    SourcePatterns,
)
from email_worker.parser import html_to_text, parse_email
from email_worker.rules import RuleEngine
from pydantic import AnyHttpUrl, SecretStr
from shared_contracts import (
    ClassificationMethod,
    EmailCategory,
    EmailProcessedEvent,
    EmailSource,
    Priority,
    configure_logging,
)

RULES_PATH = (
    Path(__file__).parents[1]
    / "services"
    / "email_worker"
    / "src"
    / "email_worker"
    / "rules_default.yaml"
)
PATTERNS = SourcePatterns(
    ntu_domains=("ntu.edu.sg",),
    personal_domains=("gmail.com",),
)


@pytest.fixture(autouse=True)
def isolate_email_logging() -> Iterator[None]:
    configure_logging("email-worker")
    structlog.contextvars.clear_contextvars()
    try:
        yield
    finally:
        structlog.contextvars.clear_contextvars()


def make_settings() -> Settings:
    return Settings(
        llm_gateway_url=AnyHttpUrl("http://llm-gateway:8001"),
        llm_gw_auth_token=SecretStr("llm-worker-secret"),
        mail_app_password=SecretStr("mail-secret-password"),
        mail_host="imap.example.test",
        mail_port=993,
        mail_user="sink@example.test",
        poll_interval_seconds=60,
        redis_url=SecretStr("redis://redis:6379/0"),
        rules_path=RULES_PATH,
    )


def make_raw_message(
    *,
    uid: int = 10,
    sender: str = "admissions@ntu.edu.sg",
    subject: str = "Course registration deadline",
    body: str = "Registration closes on Friday.",
    message_id: str = "<message-123@ntu.edu.sg>",
    include_html: bool = False,
) -> RawEmailMessage:
    message = EmailMessage()
    message["From"] = f"{Header('招生办公室', 'utf-8').encode()} <{sender}>"
    message["To"] = "sink@example.test"
    message["Delivered-To"] = "sink@example.test"
    message["Subject"] = Header(subject, "utf-8").encode()
    message["Date"] = "Fri, 25 Dec 2026 09:00:00 +0800"
    message["Message-ID"] = message_id
    message.set_content(body)
    if include_html:
        message.add_alternative(
            (
                "<html><head><style>.hidden{display:none}</style></head>"
                "<body><h1>HTML heading</h1>"
                "<script>do_not_keep()</script><p>HTML paragraph</p></body></html>"
            ),
            subtype="html",
        )
    return RawEmailMessage(uid=uid, raw_bytes=message.as_bytes())


def make_parsed_email(
    *,
    uid: int = 1,
    source: EmailSource = EmailSource.NTU,
    subject: str = "Ambiguous subject",
    body: str = "Ambiguous body",
) -> ParsedEmail:
    message_id = f"<parsed-{uid}@example.test>"
    return ParsedEmail(
        uid=uid,
        message_id=message_id,
        idempotency_key=hashlib.sha256(message_id.encode()).hexdigest(),
        sender_email=("sender@ntu.edu.sg" if source is EmailSource.NTU else "sender@example.test"),
        sender_name="Sender",
        subject=subject,
        received_at=datetime(2026, 12, 25, 1, 0, tzinfo=UTC),
        source=source,
        snippet=body[:300],
        body_excerpt=body[:2000],
    )


def make_rule_engine() -> RuleEngine:
    return RuleEngine.from_file(RULES_PATH)


class FakeWorkerRedis:
    """In-memory Redis commands used by the email worker."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.xadd_calls: list[tuple[str, dict[str, str]]] = []
        self.fail_xadd = False
        self.ttls: dict[str, int] = {}
        self.closed = False

    async def get(self, name: str) -> str | None:
        return self.values.get(name)

    async def set(
        self,
        name: str,
        value: str,
        *,
        ex: int | None = None,
    ) -> bool:
        self.values[name] = value
        if ex is not None:
            self.ttls[name] = ex
        return True

    async def xadd(
        self,
        name: str,
        fields: Mapping[str, str],
    ) -> str:
        if self.fail_xadd:
            raise RuntimeError("stream unavailable")
        self.xadd_calls.append((name, dict(fields)))
        return f"{len(self.xadd_calls)}-0"

    async def ping(self) -> bool:
        return True

    async def aclose(self) -> None:
        self.closed = True


class FakeProvider(EmailProvider):
    """Scriptable IMAP provider double."""

    def __init__(
        self,
        messages: list[RawEmailMessage],
        *,
        uidvalidity: int = 7,
        max_uid: int = 0,
    ) -> None:
        self.messages = messages
        self.mailbox_state = MailboxState(
            uidvalidity=uidvalidity,
            max_uid=max_uid,
        )
        self.seen_uids: list[int] = []
        self.fetch_calls: list[int] = []
        self.state_calls = 0

    async def get_mailbox_state(self) -> MailboxState:
        self.state_calls += 1
        return self.mailbox_state

    async def fetch_new_emails(self, since_uid: int) -> list[RawEmailMessage]:
        self.fetch_calls.append(since_uid)
        return [message for message in self.messages if message.uid > since_uid]

    async def mark_seen(self, uid: int) -> None:
        self.seen_uids.append(uid)


class FakeLLMClient:
    """LLM boundary double that records calls and trace identifiers."""

    def __init__(self, decision: ClassificationDecision | None = None) -> None:
        self.decision = decision or ClassificationDecision(
            category=EmailCategory.OTHER,
            priority=Priority.P1,
            summary_zh="模型分类摘要",
            action_required=False,
            detected_deadline=None,
            classification_method=ClassificationMethod.LLM_DEEPSEEK,
            matched_rule_name=None,
        )
        self.calls: list[tuple[ParsedEmail, str]] = []

    async def classify(
        self,
        email: ParsedEmail,
        *,
        trace_id: str,
    ) -> ClassificationDecision:
        self.calls.append((email, trace_id))
        return self.decision


class ExplodingLLMClient:
    async def classify(
        self,
        email: ParsedEmail,
        *,
        trace_id: str,
    ) -> ClassificationDecision:
        raise AssertionError("Rule-matched email must not reach the LLM client")


def test_mime_parser_decodes_headers_and_prefers_plain_text() -> None:
    raw = make_raw_message(include_html=True)

    parsed = parse_email(raw, PATTERNS)

    assert parsed.message_id == "<message-123@ntu.edu.sg>"
    assert parsed.subject == "Course registration deadline"
    assert parsed.sender_name == "招生办公室"
    assert parsed.sender_email == "admissions@ntu.edu.sg"
    assert parsed.source is EmailSource.NTU
    assert parsed.received_at == datetime(2026, 12, 25, 1, 0, tzinfo=UTC)
    assert parsed.body_excerpt == "Registration closes on Friday."
    assert len(parsed.snippet) <= 300
    assert len(parsed.body_excerpt) <= 2000
    assert parsed.idempotency_key == hashlib.sha256(b"<message-123@ntu.edu.sg>").hexdigest()
    assert len(parsed.idempotency_key) == 64
    assert parsed.idempotency_key == parsed.idempotency_key.lower()


def test_html_only_email_strips_scripts_styles_and_truncates() -> None:
    message = EmailMessage()
    message["From"] = "updates@gmail.com"
    message["To"] = "sink@example.test"
    message["Subject"] = "Weekly HTML update"
    message["Date"] = "Fri, 25 Dec 2026 09:00:00 +0000"
    message["Message-ID"] = "<html-only@example.test>"
    long_text = "Visible paragraph " * 150
    message.set_content(
        (
            "<html><head><style>style-marker{color:red}</style></head>"
            "<body><script>script_marker()</script>"
            f"<p>{long_text}</p></body></html>"
        ),
        subtype="html",
    )
    raw = RawEmailMessage(uid=11, raw_bytes=message.as_bytes())

    parsed = parse_email(raw, PATTERNS)

    assert parsed.source is EmailSource.PERSONAL
    assert "script_marker" not in parsed.body_excerpt
    assert "style-marker" not in parsed.body_excerpt
    assert len(parsed.snippet) == 300
    assert len(parsed.body_excerpt) == 2000
    assert html_to_text("<style>x</style><b> A   B </b>") == "A B"


@pytest.mark.asyncio
async def test_rule_hit_publishes_event_without_calling_llm(
    capsys: pytest.CaptureFixture[str],
) -> None:
    redis = FakeWorkerRedis()
    provider = FakeProvider([make_raw_message()])
    worker = EmailWorker(
        redis=redis,
        provider=provider,
        rules=make_rule_engine(),
        llm_client=ExplodingLLMClient(),
        poll_interval_seconds=60,
    )

    published = await worker.poll_once()
    captured = capsys.readouterr().out

    assert published == 1
    assert provider.state_calls == 1
    assert provider.seen_uids == [10]
    assert len(redis.xadd_calls) == 1
    stream_name, fields = redis.xadd_calls[0]
    assert stream_name == EMAIL_EVENT_STREAM
    assert fields.keys() == {"event"}
    event = EmailProcessedEvent.model_validate_json(fields["event"])
    assert event.payload.classification_method is ClassificationMethod.RULE_ENGINE
    assert event.payload.matched_rule_name == "ntu-academic-deadline"
    assert event.payload.priority is Priority.P1
    state = json.loads(redis.values[IMAP_STATE_KEY])
    assert state == {"uidvalidity": 7, "last_uid": 10}
    assert "招生办公室" not in captured
    assert "Course registration deadline" not in captured
    assert "Registration closes on Friday" not in captured


@pytest.mark.asyncio
async def test_ambiguous_email_calls_llm_with_trace_and_auth_headers() -> None:
    captured_requests: list[httpx.Request] = []
    settings = make_settings()

    async def echo_response(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        return httpx.Response(
            200,
            json={
                "category": "ADMINISTRATIVE",
                "priority": "P1",
                "summary_zh": "需要处理行政通知。",
                "action_required": True,
                "detected_deadline": None,
                "model_used": "deepseek-chat",
                "prompt_tokens": 10,
                "completion_tokens": 5,
                "estimated_cost_usd": 0.001,
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(echo_response))
    llm_client = LLMGatewayClient(settings, http_client)
    redis = FakeWorkerRedis()
    provider = FakeProvider(
        [
            make_raw_message(
                uid=21,
                sender="friend@example.com",
                subject="A personal note",
                body="Private ambiguous body",
                message_id="<ambiguous@example.com>",
            )
        ]
    )
    worker = EmailWorker(
        redis=redis,
        provider=provider,
        rules=make_rule_engine(),
        llm_client=llm_client,
        poll_interval_seconds=60,
    )
    try:
        published = await worker.poll_once()
    finally:
        await http_client.aclose()

    assert published == 1
    assert len(captured_requests) == 1
    request = captured_requests[0]
    assert request.url.path == "/v1/classify/email"
    assert request.headers["authorization"] == "Bearer llm-worker-secret"
    trace_id = request.headers["x-trace-id"]
    request_body = cast(dict[str, object], json.loads(request.content))
    assert request_body["body_excerpt"] == "Private ambiguous body"
    event = EmailProcessedEvent.model_validate_json(redis.xadd_calls[0][1]["event"])
    assert str(event.trace_id) == trace_id
    assert event.payload.classification_method is ClassificationMethod.LLM_DEEPSEEK
    assert event.payload.priority is Priority.P1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "expected_method"),
    [
        (429, ClassificationMethod.FALLBACK_BUDGET_EXCEEDED),
        (502, ClassificationMethod.FALLBACK_LLM_ERROR),
    ],
)
async def test_llm_http_failures_degrade_without_dropping_email(
    status_code: int,
    expected_method: ClassificationMethod,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json={"detail": "provider error"})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = LLMGatewayClient(make_settings(), http_client)
    email = make_parsed_email(source=EmailSource.NTU)
    try:
        decision = await client.classify(email, trace_id="trace")
    finally:
        await http_client.aclose()

    assert decision.classification_method is expected_method
    assert decision.priority is Priority.P1
    assert decision.category is EmailCategory.OTHER
    assert decision.summary_zh.startswith("[AI额度已达上限/暂不可用")
    assert decision.summary_zh.endswith(email.subject)


@pytest.mark.asyncio
async def test_llm_timeout_degrades_to_fallback_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = LLMGatewayClient(make_settings(), http_client)
    email = make_parsed_email(source=EmailSource.UNKNOWN)
    try:
        decision = await client.classify(email, trace_id="trace")
    finally:
        await http_client.aclose()

    assert decision.classification_method is ClassificationMethod.FALLBACK_LLM_ERROR
    assert decision.priority is Priority.P2
    assert len(decision.summary_zh) <= 200


@pytest.mark.asyncio
async def test_email_is_marked_seen_only_after_successful_xadd() -> None:
    redis = FakeWorkerRedis()
    redis.fail_xadd = True
    provider = FakeProvider([make_raw_message(uid=12)])
    worker = EmailWorker(
        redis=redis,
        provider=provider,
        rules=make_rule_engine(),
        llm_client=ExplodingLLMClient(),
        poll_interval_seconds=60,
    )

    assert await worker.poll_once() == 0
    assert provider.seen_uids == []
    assert json.loads(redis.values[IMAP_STATE_KEY])["last_uid"] == 0

    redis.fail_xadd = False
    assert await worker.poll_once() == 1
    assert provider.seen_uids == [12]
    assert json.loads(redis.values[IMAP_STATE_KEY])["last_uid"] == 12


def test_provider_uses_body_peek_for_fetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands: list[tuple[object, ...]] = []
    raw_four = make_raw_message(
        uid=4,
        subject="Peeked subject four",
        message_id="<peeked-four@ntu.edu.sg>",
    )
    raw_five = make_raw_message(
        uid=5,
        subject="Peeked subject five",
        message_id="<peeked-five@ntu.edu.sg>",
    )

    class FakeIMAP:
        def __init__(self, *args: object, **kwargs: object) -> None:
            self.logged_out = False

        def login(self, user: str, password: str) -> tuple[str, list[bytes]]:
            return "OK", []

        def select(self, mailbox: str, readonly: bool = False) -> tuple[str, list[bytes]]:
            assert readonly is True
            return "OK", [b"1"]

        def uid(
            self,
            command: str,
            *args: object,
        ) -> tuple[str, list[object]]:
            commands.append((command, *args))
            if command == "search":
                assert args[0] is None
                return "OK", [b"4 5"]
            if command == "fetch":
                raw = raw_four.raw_bytes if args[0] == "4" else raw_five.raw_bytes
                metadata = f"1 (UID {args[0]} BODY[] {{{len(raw)}}}".encode()
                return "OK", [(metadata, raw), b")"]
            raise AssertionError(f"Unexpected UID command: {command}")

        def logout(self) -> None:
            self.logged_out = True

    monkeypatch.setattr(
        "email_worker.imap_client.imaplib.IMAP4_SSL",
        FakeIMAP,
    )
    provider = ImapEmailProvider(make_settings())

    import asyncio

    messages = asyncio.run(provider.fetch_new_emails(3))

    assert [message.uid for message in messages] == [4, 5]
    fetch_calls = [command for command in commands if command[0] == "fetch"]
    assert fetch_calls == [
        ("fetch", "4", "(BODY.PEEK[])"),
        ("fetch", "5", "(BODY.PEEK[])"),
    ]
    assert commands[0] == ("search", None, "UID 4:*")
    assert not any(command[0] == "store" for command in commands)
    parsed_four = parse_email(messages[0], PATTERNS)
    parsed_five = parse_email(messages[1], PATTERNS)
    assert parsed_four.sender_email == "admissions@ntu.edu.sg"
    assert parsed_four.subject == "Peeked subject four"
    assert parsed_four.message_id == "<peeked-four@ntu.edu.sg>"
    assert parsed_five.subject == "Peeked subject five"
    assert parsed_five.message_id == "<peeked-five@ntu.edu.sg>"


def test_source_detection_reads_all_received_headers_and_clamps_sender() -> None:
    malformed_sender = f"{'a' * 400}@example.com"
    message = EmailMessage()
    message.add_header("Received", "from relay.example by mx1.example")
    message.add_header(
        "Received",
        "from forwarding.example by gateway.ntu.edu.sg",
    )
    message["From"] = malformed_sender
    message["To"] = "sink@example.test"
    message["Subject"] = "Forwarded notice"
    message["Date"] = "Fri, 25 Dec 2026 09:00:00 +0000"
    message["Message-ID"] = "<forwarded@example.test>"
    message.set_content("Forwarded body")
    raw = RawEmailMessage(uid=99, raw_bytes=message.as_bytes())

    parsed = parse_email(raw, PATTERNS)

    assert parsed.source is EmailSource.NTU
    assert len(parsed.sender_email) == 320
    assert parsed.sender_email == malformed_sender.lower()[:320]
