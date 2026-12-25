"""Strict single-user Telegram update handling and long polling."""

import asyncio
import hashlib
from uuid import uuid4

import structlog
from shared_contracts import TelegramCallbackRequest

from telegram_gateway.bot_client import JsonObject, TelegramAPIError, TelegramBotClient
from telegram_gateway.config import Settings
from telegram_gateway.core_client import CoreAPIClient

logger = structlog.get_logger("telegram_gateway.handler")


def _dict_value(value: object, key: str) -> object | None:
    if not isinstance(value, dict):
        return None
    return value.get(key)


class TelegramUpdateHandler:
    """Enforce the single-user boundary before commands or callbacks."""

    def __init__(
        self,
        settings: Settings,
        *,
        bot_client: TelegramBotClient,
        core_client: CoreAPIClient,
    ) -> None:
        self._allowed_user_id = settings.allowed_telegram_user_id
        self._bot_client = bot_client
        self._core_client = core_client

    @staticmethod
    def _inbound_user_id(update: JsonObject) -> int | None:
        callback_query = update.get("callback_query")
        message = update.get("message")
        event = callback_query if isinstance(callback_query, dict) else message
        sender = _dict_value(event, "from")
        user_id = _dict_value(sender, "id")
        return user_id if isinstance(user_id, int) else None

    async def handle_update(self, update: JsonObject) -> bool:
        """Check the whitelist before dispatching any Telegram update."""

        user_id = self._inbound_user_id(update)
        if user_id != self._allowed_user_id:
            user_hash = (
                "missing"
                if user_id is None
                else hashlib.sha256(str(user_id).encode("utf-8")).hexdigest()[:12]
            )
            logger.warning(
                "unauthorized_telegram_access",
                user_hash=user_hash,
            )
            return False

        trace_id = uuid4()
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(trace_id=str(trace_id))
        callback_query = update.get("callback_query")
        message = update.get("message")
        if isinstance(callback_query, dict):
            await self._handle_callback(callback_query, trace_id=str(trace_id))
        elif isinstance(message, dict):
            await self._handle_message(message, trace_id=str(trace_id))
        return True

    async def _handle_message(
        self,
        message: JsonObject,
        *,
        trace_id: str,
    ) -> None:
        text = message.get("text")
        if not isinstance(text, str):
            return
        command = text.strip().split(maxsplit=1)[0].split("@", 1)[0].lower()
        if command in {"/start", "/help"}:
            logger.info("telegram_command_received", command=command)
            await self._bot_client.send_plain_message(
                self._allowed_user_id,
                (
                    "Jarvis Phase 1 is online.\n"
                    "Commands: /status, /help\n"
                    "Use the inline buttons on urgent notifications to act."
                ),
            )
        elif command == "/status":
            logger.info("telegram_command_received", command=command)
            await self._send_status(trace_id=trace_id)

    async def _send_status(self, *, trace_id: str) -> None:
        summary = await self._core_client.get_status_summary(
            trace_id=trace_id,
        )
        if summary is None:
            await self._bot_client.send_plain_message(
                self._allowed_user_id,
                "Status is temporarily unavailable. Please try again shortly.",
            )
            return
        budget = summary.budget
        await self._bot_client.send_plain_message(
            self._allowed_user_id,
            (
                f"Jarvis status — {summary.date_sgt} SGT\n"
                f"P0: {summary.p0_count}, P1: {summary.p1_count}, "
                f"P2: {summary.p2_count}\n"
                f"Pending batch: {summary.pending_batch_count}\n"
                f"DeepSeek budget: ${budget.spent_usd:.2f} / "
                f"${budget.daily_budget_usd:.2f}; "
                f"remaining ${budget.remaining_usd:.2f}; "
                f"requests {budget.request_count}"
            ),
        )

    async def _handle_callback(
        self,
        callback_query: JsonObject,
        *,
        trace_id: str,
    ) -> None:
        callback_id = callback_query.get("id")
        data = callback_query.get("data")
        message = callback_query.get("message")
        message_id = _dict_value(message, "message_id")
        chat = _dict_value(message, "chat")
        chat_id = _dict_value(chat, "id")
        if (
            not isinstance(callback_id, str)
            or not isinstance(data, str)
            or not isinstance(message_id, int)
            or not isinstance(chat_id, int)
        ):
            return

        request = TelegramCallbackRequest(
            telegram_user_id=self._allowed_user_id,
            callback_data=data,
            telegram_message_id=message_id,
            telegram_chat_id=chat_id,
        )
        result = await self._core_client.send_callback(
            request,
            trace_id=trace_id,
        )
        if result is None:
            await self._bot_client.answer_callback_query(
                callback_id,
                "Core is temporarily unavailable.",
            )
            return

        await self._bot_client.answer_callback_query(
            callback_id,
            result.toast_message,
        )
        original_text = _dict_value(message, "text")
        base_text = original_text if isinstance(original_text, str) else ""
        await self._bot_client.edit_message_text(
            chat_id=chat_id,
            message_id=message_id,
            text=f"{base_text}\n\n{result.updated_text_suffix}",
        )


class TelegramPoller:
    """Long-poll Telegram updates and feed them through the whitelist handler."""

    def __init__(
        self,
        bot_client: TelegramBotClient,
        handler: TelegramUpdateHandler,
        *,
        timeout_seconds: int = 25,
    ) -> None:
        self._bot_client = bot_client
        self._handler = handler
        self._timeout_seconds = timeout_seconds

    async def run(self) -> None:
        """Poll until the owning lifespan task is cancelled."""

        offset: int | None = None
        while True:
            try:
                updates = await self._bot_client.get_updates(
                    offset=offset,
                    timeout_seconds=self._timeout_seconds,
                )
            except TelegramAPIError as exc:
                logger.warning(
                    "telegram_poll_failed",
                    error_type=type(exc).__name__,
                )
                await asyncio.sleep(1.5)
                continue
            for update in updates:
                update_id = update.get("update_id")
                if isinstance(update_id, int):
                    offset = update_id + 1
                try:
                    await self._handler.handle_update(update)
                except TelegramAPIError as exc:
                    logger.warning(
                        "telegram_update_handling_failed",
                        error_type=type(exc).__name__,
                    )
