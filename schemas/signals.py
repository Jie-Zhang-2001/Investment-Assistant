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
    intraday_alert: FeatureFreshness
    drift_alert: FeatureFreshness
    regime_alert: FeatureFreshness
    prescore_divergence: FeatureFreshness


class SignalBundle(BaseModel):
    ticker: str
    analyzed_at: datetime
    # conviction_score and horizon populated once synthesizer runs (M15+)
    conviction_score: float | None = None
    horizon: str | None = None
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
