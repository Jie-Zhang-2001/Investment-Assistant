from schemas.signals import FeatureFreshness, StalenessMap
from streams.feature_store import FeatureStore, TTL_MAP

FEATURE_TYPES = list(TTL_MAP.keys())


def build_staleness_map(ticker: str, redis_client) -> StalenessMap:
    store = FeatureStore(redis_client)
    entries = {}
    for feature in FEATURE_TYPES:
        staleness_secs = store.staleness_seconds(ticker, feature)
        missing = staleness_secs is None
        stale = store.is_stale(ticker, feature)
        entries[feature] = FeatureFreshness(
            feature=feature,
            stale=stale,
            missing=missing,
            staleness_seconds=staleness_secs,
            ttl_seconds=TTL_MAP[feature],
        )
    return StalenessMap(**entries)
