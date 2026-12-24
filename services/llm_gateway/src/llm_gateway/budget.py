"""Redis-backed daily USD budget circuit breaker."""

import math
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Protocol

from shared_contracts import BudgetStatusResponse

SPEND_KEY_PREFIX = "jarvis:llm:spend"
COUNT_KEY_PREFIX = "jarvis:llm:count"
KEY_TTL_SECONDS = 48 * 60 * 60


class BudgetError(RuntimeError):
    """Base error for budget accounting failures."""


class BudgetExceededError(BudgetError):
    """Raised when the UTC daily spending limit has been reached."""

    def __init__(self, *, spent_usd: float, daily_budget_usd: float) -> None:
        self.spent_usd = spent_usd
        self.daily_budget_usd = daily_budget_usd
        super().__init__(
            f"Daily LLM budget exceeded: spent ${spent_usd:.6f} of ${daily_budget_usd:.6f}"
        )


class BudgetAccountingError(BudgetError):
    """Raised when stored values or usage cannot produce a valid cost."""


class RedisPipeline(Protocol):
    """Redis transaction pipeline operations used by the budget manager."""

    def incrbyfloat(self, name: str, amount: float) -> object: ...

    def incr(self, name: str) -> object: ...

    def expire(self, name: str, time: int) -> object: ...

    async def execute(self) -> list[object]: ...


class RedisClient(Protocol):
    """Async Redis operations required by the budget manager."""

    async def get(self, name: str) -> bytes | str | None: ...

    def pipeline(self, transaction: bool = True) -> RedisPipeline: ...

    async def ping(self) -> bool: ...

    async def aclose(self) -> None: ...


def _finite_nonnegative(value: object, *, label: str) -> float:
    if isinstance(value, bool):
        raise BudgetAccountingError(f"{label} must be numeric")
    if isinstance(value, (int, float)):
        parsed = float(value)
    elif isinstance(value, (str, bytes)):
        try:
            parsed = float(value)
        except ValueError as exc:
            raise BudgetAccountingError(f"{label} must be numeric") from exc
    else:
        raise BudgetAccountingError(f"{label} must be numeric")
    if not math.isfinite(parsed) or parsed < 0.0:
        raise BudgetAccountingError(f"{label} must be finite and non-negative")
    return parsed


def _nonnegative_count(value: object) -> int:
    if isinstance(value, bool):
        raise BudgetAccountingError("Redis request count must be an integer")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, (str, bytes)):
        try:
            parsed = int(value)
        except ValueError as exc:
            raise BudgetAccountingError("Redis request count must be an integer") from exc
    else:
        raise BudgetAccountingError("Redis request count must be an integer")
    if parsed < 0:
        raise BudgetAccountingError("Redis request count must be non-negative")
    return parsed


class BudgetManager:
    """Enforce and account for daily DeepSeek spending in Redis."""

    def __init__(
        self,
        redis: RedisClient,
        *,
        daily_budget_usd: float,
        input_cost_per_1m: float,
        output_cost_per_1m: float,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not math.isfinite(daily_budget_usd) or daily_budget_usd <= 0.0:
            raise ValueError("daily_budget_usd must be finite and greater than zero")
        if not math.isfinite(input_cost_per_1m) or input_cost_per_1m < 0.0:
            raise ValueError("input_cost_per_1m must be finite and non-negative")
        if not math.isfinite(output_cost_per_1m) or output_cost_per_1m < 0.0:
            raise ValueError("output_cost_per_1m must be finite and non-negative")

        self._redis = redis
        self._daily_budget_usd = daily_budget_usd
        self._input_cost_per_1m = input_cost_per_1m
        self._output_cost_per_1m = output_cost_per_1m
        self._clock = clock or (lambda: datetime.now(UTC))

    @staticmethod
    def _date_utc(now: datetime | None = None, clock: Callable[[], datetime] | None = None) -> str:
        current = now if now is not None else clock() if clock is not None else datetime.now(UTC)
        if current.tzinfo is None or current.utcoffset() is None:
            raise ValueError("budget timestamps must be timezone-aware")
        return current.astimezone(UTC).date().isoformat()

    @staticmethod
    def _spend_key(date_utc: str) -> str:
        return f"{SPEND_KEY_PREFIX}:{date_utc}"

    @staticmethod
    def _count_key(date_utc: str) -> str:
        return f"{COUNT_KEY_PREFIX}:{date_utc}"

    def _current_date(self, now: datetime | None) -> str:
        return self._date_utc(now=now, clock=self._clock)

    async def current_spend(self, now: datetime | None = None) -> float:
        """Read today's UTC spend from Redis."""

        date_utc = self._current_date(now)
        raw = await self._redis.get(self._spend_key(date_utc))
        return 0.0 if raw is None else _finite_nonnegative(raw, label="Redis spend value")

    async def current_count(self, now: datetime | None = None) -> int:
        """Read today's successful request count from Redis."""

        date_utc = self._current_date(now)
        raw = await self._redis.get(self._count_key(date_utc))
        return 0 if raw is None else _nonnegative_count(raw)

    async def ensure_budget_available(self, now: datetime | None = None) -> None:
        """Raise when today's spend has reached the configured daily cap."""

        spent = await self.current_spend(now)
        if spent >= self._daily_budget_usd:
            raise BudgetExceededError(
                spent_usd=spent,
                daily_budget_usd=self._daily_budget_usd,
            )

    def calculate_cost(self, prompt_tokens: int, completion_tokens: int) -> float:
        """Convert token usage to a finite USD cost."""

        if (
            isinstance(prompt_tokens, bool)
            or not isinstance(prompt_tokens, int)
            or prompt_tokens < 0
        ):
            raise BudgetAccountingError("prompt_tokens must be a non-negative integer")
        if (
            isinstance(completion_tokens, bool)
            or not isinstance(completion_tokens, int)
            or completion_tokens < 0
        ):
            raise BudgetAccountingError("completion_tokens must be a non-negative integer")

        try:
            cost = (
                prompt_tokens * self._input_cost_per_1m / 1_000_000
                + completion_tokens * self._output_cost_per_1m / 1_000_000
            )
        except OverflowError as exc:
            raise BudgetAccountingError("calculated LLM cost overflowed") from exc
        if not math.isfinite(cost) or cost < 0.0:
            raise BudgetAccountingError("calculated LLM cost must be finite and non-negative")
        return cost

    async def record_usage(
        self,
        prompt_tokens: int,
        completion_tokens: int,
        now: datetime | None = None,
    ) -> float:
        """Atomically add a successful call's cost and count, refreshing 48-hour TTLs."""

        cost = self.calculate_cost(prompt_tokens, completion_tokens)
        date_utc = self._current_date(now)
        spend_key = self._spend_key(date_utc)
        count_key = self._count_key(date_utc)

        pipeline = self._redis.pipeline(transaction=True)
        pipeline.incrbyfloat(spend_key, cost)
        pipeline.expire(spend_key, KEY_TTL_SECONDS)
        pipeline.incr(count_key)
        pipeline.expire(count_key, KEY_TTL_SECONDS)
        results = await pipeline.execute()

        if results:
            _finite_nonnegative(results[0], label="Redis spend increment")
        return cost

    async def get_status(self, now: datetime | None = None) -> BudgetStatusResponse:
        """Return today's spend, remaining budget, and successful request count."""

        current_now = now if now is not None else self._clock()
        date_utc = self._date_utc(current_now)
        spent = await self.current_spend(current_now)
        request_count = await self.current_count(current_now)
        return BudgetStatusResponse(
            date_utc=date_utc,
            spent_usd=spent,
            daily_budget_usd=self._daily_budget_usd,
            remaining_usd=max(0.0, self._daily_budget_usd - spent),
            request_count=request_count,
        )
