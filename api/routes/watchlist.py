import logging

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from core.db import get_session
from schemas.signals import WatchlistCreate, WatchlistItem

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/watchlist", tags=["watchlist"])


@router.post("", response_model=WatchlistItem, status_code=201)
async def add_ticker(
    body: WatchlistCreate,
    session: AsyncSession = Depends(get_session),
):
    ticker = body.ticker.upper()
    result = await session.execute(
        text(
            """
            INSERT INTO watchlist (ticker)
            VALUES (:ticker)
            ON CONFLICT (ticker) DO UPDATE SET ticker = EXCLUDED.ticker
            RETURNING id, ticker, added_at
            """
        ),
        {"ticker": ticker},
    )
    await session.commit()
    row = result.mappings().one()
    logger.info("watchlist_add ticker=%s", ticker)
    return WatchlistItem(**dict(row))


@router.delete("/{ticker}", status_code=204)
async def remove_ticker(
    ticker: str,
    session: AsyncSession = Depends(get_session),
):
    ticker = ticker.upper()
    result = await session.execute(
        text("DELETE FROM watchlist WHERE ticker = :ticker RETURNING id"),
        {"ticker": ticker},
    )
    await session.commit()
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail=f"{ticker} not in watchlist")
    logger.info("watchlist_remove ticker=%s", ticker)
