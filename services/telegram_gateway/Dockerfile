FROM python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY packages/shared_contracts packages/shared_contracts
COPY services/telegram_gateway services/telegram_gateway

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --package telegram-gateway

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

RUN groupadd --gid 1000 jarvis \
    && useradd --uid 1000 --gid jarvis --create-home --shell /usr/sbin/nologin jarvis

WORKDIR /app

COPY --from=builder --chown=jarvis:jarvis /app/.venv /app/.venv

USER jarvis

EXPOSE 8002

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8002/healthz', timeout=3).close()"

CMD ["uvicorn", "telegram_gateway.main:app", "--host", "0.0.0.0", "--port", "8002"]
