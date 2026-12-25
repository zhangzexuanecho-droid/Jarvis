"""Async wrapper around the official Telegram Bot HTTP API."""

import html
from typing import cast

import httpx
import structlog
from shared_contracts import TelegramPushRequest

from telegram_gateway.config import Settings

type JsonObject = dict[str, object]

TELEGRAM_REQUEST_TIMEOUT = httpx.Timeout(10.0, connect=5.0)
TELEGRAM_MESSAGE_LIMIT = 4096

logger = structlog.get_logger("telegram_gateway.bot_client")


class TelegramAPIError(RuntimeError):
    """Raised when the Telegram Bot API rejects a request."""


class TelegramBotClient:
    """Send and receive Telegram updates through the official HTTPS Bot API."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient) -> None:
        self._base_url = (
            f"https://api.telegram.org/bot{settings.telegram_bot_token.get_secret_value()}"
        )
        self._allowed_user_id = settings.allowed_telegram_user_id
        self._http_client = http_client

    async def _post(
        self,
        method: str,
        payload: JsonObject,
        *,
        timeout: httpx.Timeout = TELEGRAM_REQUEST_TIMEOUT,
    ) -> httpx.Response:
        try:
            return await self._http_client.post(
                f"{self._base_url}/{method}",
                json=payload,
                timeout=timeout,
            )
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_http_transport_failed",
                method=method,
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram Bot API transport failed") from None

    @staticmethod
    def _result(response: httpx.Response) -> JsonObject:
        try:
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_http_response_failed",
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram Bot API request failed") from None
        except ValueError as exc:
            raise TelegramAPIError("Telegram Bot API request failed") from exc
        if not isinstance(body, dict) or body.get("ok") is not True:
            raise TelegramAPIError("Telegram Bot API returned an error")
        result = body.get("result")
        if not isinstance(result, dict):
            raise TelegramAPIError("Telegram Bot API result was not an object")
        return cast(JsonObject, result)

    async def send_message(
        self,
        *,
        chat_id: int,
        text: str,
        plain_text: str | None = None,
        reply_markup: JsonObject | None = None,
        parse_html: bool = True,
    ) -> int:
        """Send one message, retrying without parse_mode after a Telegram 400."""

        safe_text = text[:TELEGRAM_MESSAGE_LIMIT]
        safe_plain_text = (plain_text or text)[:TELEGRAM_MESSAGE_LIMIT]
        payload: JsonObject = {
            "chat_id": chat_id,
            "text": safe_text,
        }
        if parse_html:
            payload["parse_mode"] = "HTML"
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        response = await self._post("sendMessage", payload)
        if parse_html and response.status_code == 400:
            logger.warning("telegram_parse_mode_fallback")
            plain_payload: JsonObject = {
                "chat_id": chat_id,
                "text": safe_plain_text,
            }
            if reply_markup is not None:
                plain_payload["reply_markup"] = reply_markup
            response = await self._post("sendMessage", plain_payload)

        result = self._result(response)
        message_id = result.get("message_id")
        if not isinstance(message_id, int):
            raise TelegramAPIError("Telegram sendMessage returned no message_id")
        return message_id

    async def send_notification(self, request: TelegramPushRequest) -> int:
        """Render one internal notification and send it to the allowed user."""

        escaped_title = html.escape(request.title)
        escaped_body = html.escape(request.body_markdown)
        html_text = f"<b>{escaped_title}</b>\n\n{escaped_body}"
        plain_text = f"{request.title}\n\n{request.body_markdown}"
        reply_markup: JsonObject | None = None
        if request.buttons:
            reply_markup = {
                "inline_keyboard": [
                    [
                        {
                            "text": button.text,
                            "callback_data": button.callback_data,
                        }
                        for button in row
                    ]
                    for row in request.buttons
                ]
            }
        return await self.send_message(
            chat_id=self._allowed_user_id,
            text=html_text,
            plain_text=plain_text,
            reply_markup=reply_markup,
            parse_html=True,
        )

    async def send_plain_message(self, chat_id: int, text: str) -> int:
        """Send an unformatted message for commands and degraded status replies."""

        return await self.send_message(
            chat_id=chat_id,
            text=text,
            parse_html=False,
        )

    async def answer_callback_query(
        self,
        callback_query_id: str,
        text: str,
    ) -> None:
        """Display a Telegram callback toast."""

        response = await self._post(
            "answerCallbackQuery",
            {
                "callback_query_id": callback_query_id,
                "text": text,
            },
        )
        try:
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_http_response_failed",
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram answerCallbackQuery failed") from None
        except ValueError as exc:
            raise TelegramAPIError("Telegram answerCallbackQuery failed") from exc
        if not isinstance(body, dict) or body.get("ok") is not True:
            raise TelegramAPIError("Telegram answerCallbackQuery returned an error")

    async def edit_message_text(
        self,
        *,
        chat_id: int,
        message_id: int,
        text: str,
    ) -> None:
        """Edit a notification and explicitly remove its inline keyboard."""

        response = await self._post(
            "editMessageText",
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "reply_markup": {"inline_keyboard": []},
            },
        )
        try:
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_http_response_failed",
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram editMessageText failed") from None
        except ValueError as exc:
            raise TelegramAPIError("Telegram editMessageText failed") from exc
        if not isinstance(body, dict) or body.get("ok") is not True:
            raise TelegramAPIError("Telegram editMessageText returned an error")

    async def get_updates(
        self,
        *,
        offset: int | None,
        timeout_seconds: int,
    ) -> list[JsonObject]:
        """Fetch long-poll updates from the Bot API."""

        params: dict[str, str | int] = {
            "timeout": timeout_seconds,
            "allowed_updates": '["message","callback_query"]',
        }
        if offset is not None:
            params["offset"] = offset
        try:
            response = await self._http_client.get(
                f"{self._base_url}/getUpdates",
                params=params,
                timeout=httpx.Timeout(timeout_seconds + 5.0, connect=5.0),
            )
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_poll_transport_failed",
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram getUpdates transport failed") from None
        try:
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPError as exc:
            logger.warning(
                "telegram_poll_response_failed",
                error_type=type(exc).__name__,
            )
            raise TelegramAPIError("Telegram getUpdates failed") from None
        except ValueError as exc:
            raise TelegramAPIError("Telegram getUpdates failed") from exc
        if not isinstance(body, dict) or body.get("ok") is not True:
            raise TelegramAPIError("Telegram getUpdates returned an error")
        result = body.get("result")
        if not isinstance(result, list):
            raise TelegramAPIError("Telegram getUpdates result was not a list")
        return [cast(JsonObject, update) for update in result if isinstance(update, dict)]
