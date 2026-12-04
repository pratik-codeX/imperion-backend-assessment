import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

from app.api.v1.health import router as health_router
from app.api.v1.leads import router as leads_router
from app.api.v1.webhooks import router as webhooks_router
from app.core.logging import configure_structured_logging, log_context
from app.database import dispose_engine

configure_structured_logging()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    configure_structured_logging()
    yield
    await dispose_engine()


app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="0.1.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def correlation_id_middleware(request: Request, call_next) -> Response:
    incoming = (request.headers.get("X-Correlation-ID") or "").strip()
    correlation_id = incoming if 0 < len(incoming) <= 128 else str(uuid.uuid4())
    with log_context(correlation_id=correlation_id):
        response = await call_next(request)
    response.headers.setdefault("X-Correlation-ID", correlation_id)
    return response

app.include_router(health_router)
app.include_router(webhooks_router)
app.include_router(leads_router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "booted"}


# TODO: Wire v1 tenant-scoped lead routers and GET /health/ready dependency checks here.
