"""OpenAPI models and shared descriptions for API error responses."""

from typing import Any

from pydantic import BaseModel


class ErrorResponse(BaseModel):
    detail: str


class ValidationErrorResponse(BaseModel):
    detail: list[dict[str, Any]]


COMMON_RESPONSES = {
    422: {"model": ErrorResponse | ValidationErrorResponse, "description": "Invalid request"},
    429: {"model": ErrorResponse, "description": "Rate limit exceeded", "headers": {
        "Retry-After": {"description": "Seconds until retry", "schema": {"type": "integer", "minimum": 1}},
    }},
    502: {"model": ErrorResponse, "description": "Internal service returned an invalid response or connection failed"},
    503: {"model": ErrorResponse, "description": "Configuration or internal service unavailable"},
    504: {"model": ErrorResponse, "description": "Internal service timed out"},
}

AUTH_RESPONSE = {
    401: {"model": ErrorResponse, "description": "Missing or invalid API key", "headers": {
        "WWW-Authenticate": {"description": "API key challenge", "schema": {"type": "string"}},
    }},
}

NOT_FOUND_RESPONSE = {404: {"model": ErrorResponse, "description": "Resource not found"}}
