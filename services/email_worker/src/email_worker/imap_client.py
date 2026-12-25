"""Read-only SSL IMAP provider with blocking calls isolated in worker threads."""

import asyncio
import imaplib
import re
import ssl
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import cast

from email_worker.config import Settings
from email_worker.models import RawEmailMessage

_UIDVALIDITY = re.compile(rb"UIDVALIDITY\s+(\d+)")


@dataclass(frozen=True)
class MailboxState:
    """IMAP UIDVALIDITY and current highest UID."""

    uidvalidity: int
    max_uid: int


class EmailProvider(ABC):
    """Provider boundary used by the polling worker."""

    @abstractmethod
    async def get_mailbox_state(self) -> MailboxState:
        """Return current UIDVALIDITY and maximum UID."""

    @abstractmethod
    async def fetch_new_emails(self, since_uid: int) -> list[RawEmailMessage]:
        """Fetch messages with UID greater than since_uid using BODY.PEEK."""

    @abstractmethod
    async def mark_seen(self, uid: int) -> None:
        """Mark a successfully published UID as seen."""


def _extract_raw_message(response_data: list[object]) -> bytes:
    chunks: list[bytes] = []
    for item in response_data:
        if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], bytes):
            chunks.append(item[1])
    if not chunks:
        raise ValueError("IMAP FETCH returned no message bytes")
    return b"".join(chunks)


class ImapEmailProvider(EmailProvider):
    """Gmail-compatible SSL IMAP provider."""

    def __init__(self, settings: Settings) -> None:
        self._host = settings.mail_host
        self._port = settings.mail_port
        self._user = settings.mail_user
        self._password = settings.mail_app_password.get_secret_value()

    def _connect(self) -> imaplib.IMAP4_SSL:
        client = imaplib.IMAP4_SSL(
            self._host,
            self._port,
            ssl_context=ssl.create_default_context(),
            timeout=30,
        )
        client.login(self._user, self._password)
        return client

    @staticmethod
    def _uids(client: imaplib.IMAP4_SSL, criteria: str) -> list[int]:
        status, raw_uids = client.uid("search", cast(str, None), criteria)
        if status != "OK":
            raise RuntimeError(f"IMAP UID search failed: {status}")
        return sorted(
            int(uid) for value in raw_uids if value for uid in value.split() if uid.isdigit()
        )

    def _get_state_sync(self) -> MailboxState:
        client = self._connect()
        try:
            status, _ = client.select("INBOX", readonly=True)
            if status != "OK":
                raise RuntimeError(f"IMAP SELECT failed: {status}")
            status, values = client.status("INBOX", "(UIDVALIDITY)")
            if status != "OK":
                raise RuntimeError(f"IMAP STATUS failed: {status}")
            uidvalidity = 0
            for value in values:
                if isinstance(value, bytes):
                    match = _UIDVALIDITY.search(value)
                    if match is not None:
                        uidvalidity = int(match.group(1))
            uids = self._uids(client, "ALL")
            return MailboxState(
                uidvalidity=uidvalidity,
                max_uid=uids[-1] if uids else 0,
            )
        finally:
            client.logout()

    def _fetch_sync(self, since_uid: int) -> list[RawEmailMessage]:
        client = self._connect()
        try:
            status, _ = client.select("INBOX", readonly=True)
            if status != "OK":
                raise RuntimeError(f"IMAP SELECT failed: {status}")
            candidate_uids = self._uids(client, f"UID {since_uid + 1}:*")
            result: list[RawEmailMessage] = []
            for uid in candidate_uids:
                if uid <= since_uid:
                    continue
                fetch_status, data = client.uid(
                    "fetch",
                    str(uid),
                    "(BODY.PEEK[])",
                )
                if fetch_status != "OK":
                    raise RuntimeError(f"IMAP UID FETCH failed for UID {uid}")
                result.append(
                    RawEmailMessage(
                        uid=uid,
                        raw_bytes=_extract_raw_message(data),
                    )
                )
            return result
        finally:
            client.logout()

    def _mark_seen_sync(self, uid: int) -> None:
        client = self._connect()
        try:
            status, _ = client.select("INBOX", readonly=False)
            if status != "OK":
                raise RuntimeError(f"IMAP SELECT failed: {status}")
            store_status, _ = client.uid(
                "store",
                str(uid),
                "+FLAGS",
                r"(\Seen)",
            )
            if store_status != "OK":
                raise RuntimeError(f"IMAP UID STORE failed for UID {uid}")
        finally:
            client.logout()

    async def get_mailbox_state(self) -> MailboxState:
        return await asyncio.to_thread(self._get_state_sync)

    async def fetch_new_emails(self, since_uid: int) -> list[RawEmailMessage]:
        return await asyncio.to_thread(self._fetch_sync, since_uid)

    async def mark_seen(self, uid: int) -> None:
        await asyncio.to_thread(self._mark_seen_sync, uid)
