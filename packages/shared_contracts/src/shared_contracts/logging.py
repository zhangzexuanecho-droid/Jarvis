"""Structured JSON logging and HTTP trace correlation."""

import logging
from uuid import RFC_4122, UUID, uuid4

import structlog
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response
from structlog.typing import EventDict, Processor, WrappedLogger

TRACE_ID_HEADER = "X-Trace-ID"


def _make_service_name_processor(service_name: str) -> Processor:
    def _inject_service_name(
        _logger: WrappedLogger,
        _method_name: str,
        event_dict: EventDict,
    ) -> EventDict:
        event_dict.setdefault("service_name", service_name)
        return event_dict

    return _inject_service_name


def configure_logging(service_name: str, level: int = logging.INFO) -> None:
    """Configure JSON logs with a fixed service name."""

    if not service_name:
        raise ValueError("service_name must not be empty")

    processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        _make_service_name_processor(service_name),
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True, key="timestamp"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer(sort_keys=True),
    ]
    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_trace_id() -> str | None:
    """Return the trace identifier bound to the current execution context."""

    trace_id = structlog.contextvars.get_contextvars().get("trace_id")
    return trace_id if isinstance(trace_id, str) else None


def _trace_id_from_header(value: str | None) -> UUID:
    if value is not None:
        try:
            parsed = UUID(value)
        except ValueError:
            return uuid4()
        if parsed.version == 4 and parsed.variant == RFC_4122:
            return parsed
    return uuid4()


class TraceIDMiddleware(BaseHTTPMiddleware):
    """Extract or create a UUIDv4 trace identifier for each HTTP request."""

    async def dispatch(
        self,
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        trace_id = str(_trace_id_from_header(request.headers.get(TRACE_ID_HEADER)))
        with structlog.contextvars.bound_contextvars(trace_id=trace_id):
            response = await call_next(request)
        response.headers[TRACE_ID_HEADER] = trace_id
        return response
