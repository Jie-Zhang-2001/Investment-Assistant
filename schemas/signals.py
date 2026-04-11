from datetime import datetime

from pydantic import BaseModel, ConfigDict


class FeatureFreshness(BaseModel):
    feature: str
    stale: bool
    missing: bool
    staleness_seconds: float | None
    ttl_seconds: int


class StalenessMap(BaseModel):
    technical: FeatureFreshness
    fundamental: FeatureFreshness
    alpha: FeatureFreshness
    conviction: FeatureFreshness
    earnings: FeatureFreshness
    filings: FeatureFreshness


class SignalBundle(BaseModel):
    ticker: str
    analyzed_at: datetime
    agents_active: list[str]
    technical: dict | None = None
    fundamental: dict | None = None
    alpha: dict | None = None
    conviction: dict | None = None
    earnings: dict | None = None
    filings: dict | None = None
    staleness: StalenessMap
    reasoning_chain: list[str] = []


class WatchlistCreate(BaseModel):
    ticker: str


class WatchlistItem(BaseModel):
    id: int
    ticker: str
    added_at: datetime

    model_config = ConfigDict(from_attributes=True)


class EpisodeRow(BaseModel):
    episode_id: str
    agent_name: str
    ticker: str
    duration_ms: int | None
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)
