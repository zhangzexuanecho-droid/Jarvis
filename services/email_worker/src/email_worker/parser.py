"""RFC 822, MIME, and HTML email parsing and normalization."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from email import policy
from email.header import decode_header
from email.message import EmailMessage, MIMEPart
from email.parser import BytesParser
from email.utils import parseaddr, parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any

from shared_contracts import EmailSource

from email_worker.models import ParsedEmail, RawEmailMessage, SourcePatterns

_WHITESPACE = re.compile(r"\s+")
_SNIPPET_LIMIT = 300
_BODY_LIMIT = 2000


def _decode_header_value(value: str | None) -> str:
    if not value:
        return ""
    decoded: list[str] = []
    for fragment, charset in decode_header(value):
        if isinstance(fragment, bytes):
            decoded.append(fragment.decode(charset or "utf-8", errors="replace"))
        else:
            decoded.append(fragment)
    return "".join(decoded)


def _collapse_text(value: str) -> str:
    return _WHITESPACE.sub(" ", value).strip()


class _VisibleTextParser(HTMLParser):
    """Collect visible text while suppressing script and style elements."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._suppressed_depth = 0

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        if tag.lower() in {"script", "style"}:
            self._suppressed_depth += 1

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in {"script", "style"} and self._suppressed_depth > 0:
            self._suppressed_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._suppressed_depth == 0:
            self.parts.append(data)


def html_to_text(value: str) -> str:
    """Remove scripts/styles and convert HTML into collapsed plain text."""

    parser = _VisibleTextParser()
    parser.feed(value)
    parser.close()
    return _collapse_text(" ".join(parser.parts))


def _part_to_text(part: MIMEPart[Any, Any]) -> str:
    try:
        content = part.get_content()
    except (LookupError, UnicodeError):
        raw_payload = part.get_payload(decode=True)
        if not isinstance(raw_payload, bytes):
            return ""
        charset = part.get_content_charset() or "utf-8"
        content = raw_payload.decode(charset, errors="replace")
    if isinstance(content, str):
        return content
    return ""


def _extract_body(message: EmailMessage) -> str:
    plain_part = message.get_body(preferencelist=("plain",))
    if plain_part is not None:
        plain_text = _collapse_text(_part_to_text(plain_part))
        if plain_text:
            return plain_text

    html_part = message.get_body(preferencelist=("html",))
    if html_part is not None:
        return html_to_text(_part_to_text(html_part))
    return ""


def _received_at(message: EmailMessage, fallback: datetime) -> datetime:
    date_header = message.get("Date")
    if not isinstance(date_header, str) or not date_header.strip():
        return fallback.astimezone(UTC)
    try:
        parsed = parsedate_to_datetime(date_header)
    except (TypeError, ValueError, OverflowError):
        return fallback.astimezone(UTC)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def detect_source(message: EmailMessage, patterns: SourcePatterns) -> EmailSource:
    """Classify the source from forwarded headers and the sender domain."""

    relevant_headers = (
        "To",
        "Delivered-To",
        "X-Forwarded-To",
        "X-Forwarded-For",
        "Resent-From",
        "Return-Path",
        "From",
        "Received",
    )
    header_blob = " ".join(
        str(value).lower()
        for header_name in relevant_headers
        for value in (message.get_all(header_name, []) or [])
    )
    if any(domain.lower() in header_blob for domain in patterns.ntu_domains):
        return EmailSource.NTU

    _, sender_email = parseaddr(_decode_header_value(message.get("From")))
    sender_domain = sender_email.lower().rsplit("@", 1)[-1] if "@" in sender_email else ""
    if any(
        sender_domain == domain.lower() or sender_domain.endswith(f".{domain.lower()}")
        for domain in patterns.personal_domains
    ):
        return EmailSource.PERSONAL
    return EmailSource.UNKNOWN


def parse_email(
    raw: RawEmailMessage,
    patterns: SourcePatterns,
    *,
    clock: datetime | None = None,
) -> ParsedEmail:
    """Parse and normalize one raw RFC 822 email message."""

    message = BytesParser(policy=policy.default).parsebytes(raw.raw_bytes)
    if not isinstance(message, EmailMessage):
        raise ValueError("Raw email did not parse into an EmailMessage")

    decoded_from = _decode_header_value(message.get("From"))
    sender_name_raw, sender_email_raw = parseaddr(decoded_from)
    sender_name = _collapse_text(sender_name_raw) or None
    sender_email = sender_email_raw.strip().lower()[:320] or "unknown@unknown.invalid"
    subject = _collapse_text(_decode_header_value(message.get("Subject"))) or "(No Subject)"

    raw_message_id = _collapse_text(_decode_header_value(message.get("Message-ID")))
    if not raw_message_id:
        raw_digest = hashlib.sha256(raw.raw_bytes).hexdigest()
        raw_message_id = f"<generated-{raw_digest}@jarvis.local>"

    body = _extract_body(message)
    fallback_now = clock or datetime.now(UTC)
    return ParsedEmail(
        uid=raw.uid,
        message_id=raw_message_id,
        idempotency_key=hashlib.sha256(raw_message_id.encode("utf-8")).hexdigest(),
        sender_email=sender_email,
        sender_name=sender_name,
        subject=subject,
        received_at=_received_at(message, fallback_now),
        source=detect_source(message, patterns),
        snippet=body[:_SNIPPET_LIMIT],
        body_excerpt=body[:_BODY_LIMIT],
    )
