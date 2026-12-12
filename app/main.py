from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes.health import router as health_router
from app.api.routes.sync import router as sync_router
from app.api.routes.woocommerce import router as woocommerce_router
from app.core.config import settings
from app.core.metrics import MetricsMiddleware, start_metrics_server


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    start_metrics_server()
    yield


app = FastAPI(title=settings.app_name, version="0.2.0", lifespan=lifespan)
app.add_middleware(MetricsMiddleware)
app.include_router(health_router)
app.include_router(woocommerce_router)
app.include_router(sync_router)
