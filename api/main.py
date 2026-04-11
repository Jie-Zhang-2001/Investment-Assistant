import sys
import logging
from contextlib import asynccontextmanager

sys.path.insert(0, "/app")

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI
from sqlalchemy import text

from core.config import settings
from core.db import AsyncSessionLocal
from core.logging_config import configure_logging
from routes.analyze import router as analyze_router
from routes.watchlist import router as watchlist_router

logger = logging.getLogger(__name__)


async def sweep_watchlist() -> None:
    async with AsyncSessionLocal() as session:
        result = await session.execute(text("SELECT ticker FROM watchlist"))
        tickers = [row[0] for row in result]
    logger.info("watchlist_sweep tickers=%s count=%d", tickers, len(tickers))


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging(settings.log_level)

    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(sweep_watchlist, "interval", hours=1, id="watchlist_sweep")
    scheduler.start()
    logger.info("scheduler_started")

    yield

    scheduler.shutdown()
    logger.info("scheduler_stopped")


app = FastAPI(
    title="Investment Assistant API",
    description="Multi-agent investment research platform",
    version="0.2.0",
    lifespan=lifespan,
)

app.include_router(analyze_router)
app.include_router(watchlist_router)


@app.get("/health", tags=["meta"])
async def health():
    return {"status": "ok"}


@app.get("/", tags=["meta"])
async def root():
    return {"status": "ok"}
