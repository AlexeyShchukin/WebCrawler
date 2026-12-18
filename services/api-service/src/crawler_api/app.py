"""Public API application."""

from fastapi import FastAPI

app = FastAPI(
    title="Web Crawler API",
    description="Public API for crawler control and search.",
    version="0.1.0",
)


@app.get("/health", include_in_schema=False)
async def health() -> dict[str, str]:
    return {"status": "ok"}
