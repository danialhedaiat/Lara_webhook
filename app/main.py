from fastapi import FastAPI

from app.api.routes.sync import router as sync_router
from app.api.routes.woocommerce import router as woocommerce_router
from app.core.config import settings

app = FastAPI(title=settings.app_name, version="0.2.0")
app.include_router(woocommerce_router)
app.include_router(sync_router)
