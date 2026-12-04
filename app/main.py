from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.v1.health import router as health_router
from app.api.v1.leads import router as leads_router
from app.api.v1.webhooks import router as webhooks_router
from app.database import dispose_engine


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    yield
    await dispose_engine()


app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(health_router)
app.include_router(webhooks_router)
app.include_router(leads_router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "booted"}


# TODO: Wire v1 tenant-scoped lead routers and GET /health/ready dependency checks here.
