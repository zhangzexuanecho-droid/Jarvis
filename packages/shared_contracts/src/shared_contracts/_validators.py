"""Validation helpers shared by Jarvis contract modules."""

from datetime import date, datetime


def validate_iso_deadline(value: str | None) -> str | None:
    """Validate an optional ISO 8601 date or datetime string."""

    if value is None:
        return None
    try:
        date.fromisoformat(value)
    except ValueError:
        try:
            datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("detected_deadline must be an ISO 8601 date or datetime") from exc
    return value
