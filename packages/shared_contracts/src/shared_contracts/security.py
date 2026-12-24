"""Authentication dependencies for internal service endpoints."""

import hmac
from collections.abc import Callable
from typing import Annotated

from fastapi import Header, HTTPException, status


def verify_bearer_token(expected_token: str) -> Callable[..., None]:
    """Build a FastAPI dependency that validates a bearer token in constant time."""

    if not expected_token.strip():
        raise ValueError("expected_token must not be empty")

    def dependency(
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> None:
        scheme, separator, supplied_token = (authorization or "").partition(" ")
        is_valid = (
            separator == " "
            and scheme.lower() == "bearer"
            and bool(supplied_token)
            and hmac.compare_digest(
                supplied_token.encode("utf-8"),
                expected_token.encode("utf-8"),
            )
        )
        if not is_valid:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    return dependency
