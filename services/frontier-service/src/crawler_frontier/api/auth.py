"""Authenticate and authorize callers of Frontier's internal API."""

import hmac
import os
from typing import Annotated

from fastapi import Header, HTTPException


def _authorize(secret: str | None, allowed: str) -> None:
    api_secret = os.environ.get("API_INTERNAL_SECRET", "")
    fetcher_secret = os.environ.get("FETCHER_INTERNAL_SECRET", "")
    if not api_secret.strip() or not fetcher_secret.strip() or api_secret == fetcher_secret:
        raise HTTPException(status_code=503, detail="Internal authentication unavailable")
    if not secret:
        raise HTTPException(status_code=401, detail="Invalid internal credentials")
    candidate = secret.encode("utf-8")
    is_api = hmac.compare_digest(candidate, api_secret.encode("utf-8"))
    is_fetcher = hmac.compare_digest(candidate, fetcher_secret.encode("utf-8"))
    if not (is_api or is_fetcher):
        raise HTTPException(status_code=401, detail="Invalid internal credentials")
    if (allowed == "api" and not is_api) or (allowed == "fetcher" and not is_fetcher):
        raise HTTPException(status_code=403, detail="Forbidden")


def require_api(secret: Annotated[str | None, Header(alias="X-Internal-Secret")] = None) -> None:
    _authorize(secret, "api")


def require_fetcher(secret: Annotated[str | None, Header(alias="X-Internal-Secret")] = None) -> None:
    _authorize(secret, "fetcher")
