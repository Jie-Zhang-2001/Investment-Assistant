# Ultimate Investment Assistant

**System Design Document | 3-Agent Core Trio**

v5.0 — April 2026 | Agents 3 + 1 + 4 · Kafka + PyFlink · K3s · 18 Milestones

| **3** Core Agents | **12** Free Data Sources | **18** Milestones across 6 Phases |
|---|---|---|

---

## What's New in v5.0
aa
- **Scope reduced to core trio**: Agents 3, 1, and 4 — the highest signal-per-complexity-week combination. Agents 2, 5, 6, 7 deferred as future additions.
- **Kafka + PyFlink streaming included**: built in Phase 3 after Agent 3 batch pipeline is verified. Streaming path is additive — Agent 3 produces identical conviction scores on either path.
- **K3s production deployment**: full Kubernetes deployment in Phase 4, replacing the interim Docker Compose + Nginx approach. Manifests are K8s from day one.
- **Backtesting harness added as M18**: generates a hit rate, Brier score, and long/short spread — citable numbers for interviews.
- **28-week total timeline**: 14 weeks shorter than the 7-agent v4.0 plan.
- **Clear exit ramp at M12**: foundation + Agent 3 + Kafka/Flink + K3s + Grafana is a complete, demo-ready project in 16 weeks.

---

## Why the Core Trio

The relationship between agents and value follows steep diminishing returns. Three agents covers the primary decision space:

| Agent | Signal type | Marginal value |
|---|---|---|
| Agent 3 — Technical + Fundamental | Primary quantitative conviction score | Core engine — nothing replaces it |
| Agent 1 — Earnings Call Analyst | Qualitative tone, guidance delta, EPS surprise | High — quarterly earnings are the dominant price catalyst |
| Agent 4 — SEC Filing Deep-Dive | Forensic red flags, language drift | High — shares EDGAR poller with Agent 1; near-zero marginal infra cost |

Agents 1 and 4 share the same `events:filings` EDGAR poller and the same Redis Stream. Agent 4 is almost free once Agent 1 is built. The conviction synthesizer has genuinely different signal types to arbitrate: a quantitative conviction score (A3), a qualitative earnings tone score (A1), and a forensic red flag count (A4). That is a real multi-agent system with meaningful conflict resolution, not window dressing.

**Agents deferred (not cancelled):** Agents 2, 5, 6, 7 slot cleanly into the existing infrastructure as future additions. Once M18 is complete, each new agent is a 2–3 week addition to an already-running production system.

---

## 1. System Overview

The Ultimate Investment Assistant combines 3 specialist research agents into a single decision-support platform. Each agent operates independently on a specific analytical domain, publishes its findings as events to a shared event bus (Redis Streams), writes structured outputs to a unified memory layer, and feeds a master conviction synthesizer that produces a unified investment brief per ticker.

The system is designed to run on a single machine with free-tier APIs for a solo developer, and to scale horizontally to a distributed architecture for production deployment. Version 5.0 delivers a fully deployed, monitored, backtested system with real-time streaming in 28 weeks — compared to 42 weeks for the full 7-agent plan.

### Architecture Summary

| Layer | Component | Technology | Role |
|---|---|---|---|
| Orchestration | Master orchestrator | LangGraph + FastAPI | Routes queries, manages state, fans out to agents |
| Event Bus | Agent communication | Redis Streams | Event-driven triggers, inter-agent messaging, DLQ |
| Streaming | Real-time price pipeline | Kafka + PyFlink + Alpaca WebSocket | Real-time OHLCV; Flink computes regime + indicators; sinks to Redis |
| Intelligence | 3 specialist agents | LangChain + OpenAI | Domain-specific research and analysis |
| Memory | Shared memory layer | PostgreSQL + pgvector + Redis | Structured data, vector search, real-time cache |
| Feature Store | Live signal cache | Redis (Hashes + TTL) | Sub-ms access to latest agent outputs per ticker |
| Synthesis | Conviction synthesizer | LangGraph + Pydantic | Thompson sampling weights, conflict resolution, self-calibration |
| Delivery | API + UI | FastAPI + Streamlit | REST endpoints and interactive dashboard |
| Production | Kubernetes cluster | K3s on dedicated server | Helm charts, Traefik ingress, HPA, Prometheus + Grafana |

### Core Design Principles

- **Event-driven agents** — agents react to upstream events via Redis Streams rather than polling on fixed schedules.
- **Agent isolation** — each agent has its own data pipeline, prompt templates, output schema, and Redis Stream consumer group. Agents can be developed, tested, and deployed independently.
- **Regime-first signal interpretation** — Agent 3's four-layer architecture ensures every technical and momentum signal is interpreted in the context of market regime before conflict resolution.
- **Bounded LLM role** — LLMs receive structured sub-scores and detected conflicts. They write theses; the data pipeline writes the math.
- **Shared memory** — all agent outputs are written to PostgreSQL with ticker + timestamp keys. Redis serves as a hot cache for the latest signal per ticker.
- **Grounded outputs** — every claim written to shared memory must have a source URL or chunk reference attached. The synthesizer discards ungrounded claims.
- **Self-calibrating** — the conviction synthesizer tracks prediction accuracy over 30/60/90-day horizons and adjusts agent weights using Thompson sampling.
- **Streaming as upgrade, not requirement** — Agent 3 produces identical conviction scores on the batch path (yfinance) or streaming path (Kafka + Flink). The streaming path adds real-time indicator updates and teaches streaming engineering concepts.

---

## 2. Event Bus & Feature Store Architecture

### Redis Streams as the Event Bus

| Stream Name | Producer | Consumer(s) | Event Payload |
|---|---|---|---|
| `events:prices` | yfinance poller (batch) or Kafka bridge (streaming) | Agent 3 | ticker, ohlcv, volume, timestamp, source |
| `events:filings` | EDGAR poller (cron) | Agent 1, Agent 4 | ticker, filing_type, filing_url, date |
| `events:agent_output` | Agents 3, 1, 4 | Conviction Synthesizer | ticker, agent_name, output_json, timestamp |
| `events:alerts` | Conviction Synthesizer | Dashboard | ticker, alert_type, severity, message |
| `events:dlq` | All agents (on failure) | Alert / retry handler | original_stream, original_payload, error, attempt_count |

> **Why Redis Streams over Kafka for the event bus?** Kafka is used for the high-throughput real-time price pipeline where its buffering and replay semantics are justified. For inter-agent communication — a dozen tickers at polling frequency — Redis Streams provides identical semantics (ordered append-only logs, consumer groups, ack, replay) with zero additional infrastructure since Redis is already in the stack.

### Redis Feature Store

| Key Pattern | TTL | Owner | Purpose |
|---|---|---|---|
| `feat:{ticker}:technical` | 15 min | Agent 3 | Trend, momentum, volume, risk sub-scores + regime; data_source=batch or streaming |
| `feat:{ticker}:fundamental` | 24 hours | Agent 3 | Valuation, growth, quality, financial health sub-scores |
| `feat:{ticker}:alpha` | 24 hours | Agent 3 | Relative strength, earnings reaction, breakout scores |
| `feat:{ticker}:conviction` | 24 hours | Agent 3 | Conviction score, dominant driver, horizon, pre_score |
| `feat:{ticker}:earnings` | 90 days | Agent 1 | Tone score, guidance delta, EPS surprise, memo summary |
| `feat:{ticker}:filings` | 90 days | Agent 4 | Red flag count by severity, latest filing date, top flag summary |
| `synth:accuracy:{horizon}` | None | Synthesizer | Thompson sampling Beta(alpha, beta) per agent per horizon |

---

## 3. Kafka + PyFlink Real-Time Price Pipeline

The streaming pipeline is built in Phase 3, after Agent 3 is fully functional on the batch path. This sequencing is deliberate: you debug Flink against a known-good baseline rather than simultaneously debugging indicators and watermarks.

### Architecture

| Component | Technology | Role |
|---|---|---|
| Price Ingest | Alpaca WebSocket + asyncio | Subscribe to free IEX stream for watchlist tickers; reconnect with exponential backoff |
| Message Bus | Apache Kafka (single broker, KRaft mode) | Topic `prices.raw` partitioned by ticker; buffer for Flink; replay for debugging |
| Stream Processing | PyFlink 1.19 DataStream API | Sliding windows (1m/5m/15m); event-time watermarks; TA-Lib UDFs for indicators + regime; RocksDB state; exactly-once checkpointing |
| Feature Sink | Redis (Hash + TTL) | Write computed features to `feat:{ticker}:technical` with `data_source=streaming` |
| Redis Bridge | Kafka consumer → Redis XADD | Forward price events to `events:prices` stream for Agent 3 consumer group |
| Batch Fallback | yfinance Celery poller | Continues running; Agent 3 checks `data_source` field — uses streaming features when fresh, batch when stale |

### PyFlink Job Design

The job consumes `prices.raw` with `KafkaSource`, assigns event-time watermarks with 5-second max out-of-orderness, and runs three sliding window sizes simultaneously (1-min, 5-min, 15-min) using `SlidingEventTimeWindows`. PyFlink UDFs wrap TA-Lib functions: RSI, MACD histogram, EMA (20/50/200), OBV, ATR. Regime computation runs inside the 15-min window: price vs 200 EMA → `trend_regime`; ATR/price vs rolling percentile → `vol_regime`. RocksDB state backend is configured for fault tolerance; checkpointing runs every 30 seconds to local persistent storage. Exactly-once delivery is enforced via Kafka transactional source and idempotent Redis sink.

**Streaming vs batch accuracy requirement:** RSI and regime values from Flink must match yfinance batch within 0.5 pts over one full trading day — verified by comparison script in M8.

---

## 4. Agent Design Specifications

---

### Agent 3: Technical + Fundamental Fusion *(Anchor Agent — v4 Architecture)*

**Purpose:** Agent 3 is the system's primary per-ticker decision engine. It combines price/volume behavior, market regime, valuation, growth, business quality, balance-sheet health, relative strength, and earnings-related proxy signals into a single structured output: conviction score, dominant driver, recommended time horizon, bull thesis, bear thesis, and explainable feature breakdown.

#### 4.1 Design Philosophy

Agent 3 reasons in four orthogonal layers before the LLM sees any data. Each layer answers a different question. The LLM writes the thesis; the data pipeline writes the math.

- **Layer A — Regime:** What kind of market and stock environment are we in? Gates all downstream signal interpretation. RSI=72 above the 200 EMA in a bull regime means momentum continuation. RSI=72 below the 200 EMA in a bear regime means exhaustion warning. Same number, opposite meaning.
- **Layer B — Technical state:** Is price behavior constructive or deteriorating? Minimal orthogonal set — trend, momentum, volume, structure. No redundant oscillators.
- **Layer C — Fundamental state:** Is the business cheap, growing, high-quality, and financially sound? Four buckets: valuation, growth, quality, financial health.
- **Layer D — Alpha context:** Is the stock outperforming the market? How has the market historically priced this stock's earnings?

#### 4.2 Data Sources

| Need | Source | Free tier |
|---|---|---|
| Historical OHLCV + SPY | yfinance | Free |
| Real-time stream | Alpaca IEX WebSocket | Free (paper account) |
| Fundamentals (primary) | Alpha Vantage | 25 req/day standard |
| Fundamentals (fallback) | yfinance | Free |
| Earnings timestamps | SEC EDGAR | Free; 10 req/sec limit |

> **Alpha Vantage 25/day strategy:** Cache all fundamentals in `fundamental_snapshots` and re-fetch only when the 24h TTL expires. Prioritize T1 fundamental fields (P/E, revenue growth, gross margin). Use yfinance for any field Alpha Vantage misses or rate-limits. Refresh one ticker at a time spread across the day via APScheduler, not all at once via cron. A Redis token bucket (INCR + EXPIRE) enforces the daily limit with a Grafana gauge showing consumption.

#### 4.3 Feature Architecture

**Layer A — Regime Features**

Stock trend regime: price vs 200 EMA, 50/200 EMA cross state (golden/death cross), 50-day EMA slope, 200-day EMA slope.

Stock volatility regime: ATR/price, 20d realized vol, 60d realized vol, short/long vol ratio.

Market regime (SPY reference): SPY vs SPY 200 EMA, SPY 50/200 cross state.

Output fields: `trend_regime` (bull/bear/sideways), `vol_regime` (low/normal/high), `market_regime`, `regime_confidence` (0–1).

**Layer B — Technical Features**

Indicator priority tiers:

| Tier | Indicators |
|---|---|
| T1 — Build first | Price vs 20/50/200 EMA, EMA slopes, RSI(14), MACD histogram, OBV, ATR/price, relative volume (vol / 20d avg), 52-week high/low proximity |
| T2 — Build second | 1m/3m rate of change, breakout distance from prior 20d range, daily range expansion/contraction, realized vol percentile |
| T3 — Optional | Bollinger Bands, gap statistics |

Regime-adjusted classification enforced: RSI > 70 in bull regime → `momentum_continuation`; RSI > 70 in bear regime → `exhaustion_warning`. Stochastic omitted — redundant with RSI + MACD histogram.

**Layer C — Fundamental Features (Four Buckets)**

Valuation: P/E, EV/EBITDA, P/FCF, P/S.
Growth: revenue YoY, revenue QoQ, EPS YoY, EPS QoQ.
Quality: gross margin, operating margin, ROE, ROIC (if available), margin stability.
Financial health: D/E, current ratio, net debt/EBITDA (if available).

Every raw ratio normalized to sector-relative percentile rank (0–100) using `sector_reference_metrics` table. Sub-scores: `valuation_score`, `growth_score`, `quality_score`, `financial_health_score`.

**Layer D — Alpha Context Features**

Relative strength vs SPY: 1m/3m/6m return minus SPY 1m/3m/6m return. Fetched from SPY data already in the M3 poller — zero extra API calls.

Earnings reaction proxy (stored in `earnings_reactions` table): last 4 earnings gap % (open vs prior close), 5-day post-earnings drift, mean reaction, reaction variance. Backfilled from historical OHLCV on first run; updated daily.

Volume-confirmed breakout: price above prior 20d range with volume > 1.5× 20d average → `breakout_confirmation_score`.

#### 4.4 Event Integration

- Consumes: `events:prices` (batch: yfinance poller every 15 min; streaming: Kafka bridge from Flink)
- Produces: `events:agent_output` with `agent_name=technical_fundamental`
- Feature store writes: `feat:{ticker}:technical` (15 min), `feat:{ticker}:fundamental` (24h), `feat:{ticker}:alpha` (24h), `feat:{ticker}:conviction` (24h)

#### 4.5 Deterministic Pre-Scorer

Computed before any LLM call. Makes the conviction score auditable, debuggable, and horizon-adjustable without prompt changes.

**Horizon-adjusted weights:**

| Horizon | Regime | Technical | Fundamentals | Alpha |
|---|---|---|---|---|
| Short (days–weeks) | 20% | 45% | 15% | 20% |
| Medium (weeks–months) | 15% | 30% | 35% | 20% |
| Long (months–years) | 10% | 15% | 60% | 15% |

**Conflict detection rules:**

- Strong trend (technical > 70) but collapsing growth (growth_score < 30) → flag
- Cheap valuation (valuation > 75) but deteriorating margins (quality < 25) → flag
- Strong earnings reaction history (alpha > 70) but weak balance sheet (financial_health < 30) → flag
- RSI overbought (>70) inside strong bull regime → note as momentum continuation, not reversal risk
- RSI overbought (>70) inside bear regime → flag as exhaustion warning

#### 4.6 LLM Role (Bounded and Explicit)

The LLM receives structured sub-scores and conflict list only. It does not construct features.

**Prompt contract — inputs:** ticker, user_horizon, regime summary, pre_score, technical sub-scores, fundamental sub-scores, alpha sub-scores, detected conflicts, stale_inputs with source ages.

**Required outputs:** conviction_score (0–100), confidence (0–1), dominant_driver (trend/valuation/growth/quality/earnings/mixed), recommended_horizon (short/medium/long), bull_thesis, bear_thesis, key_conflicts_resolved, stale_inputs_flagged.

**Prompt rules:** prioritize regime before momentum labels; do not average contradictory signals blindly; prefer long-horizon fundamentals for long-term views; treat short-horizon technical deterioration as timing risk not thesis invalidation; explicitly flag stale data.

#### 4.7 Pydantic Output Schema

```python
from pydantic import BaseModel
from typing import Literal
from datetime import datetime

class RegimeState(BaseModel):
    trend_regime: Literal["bull", "bear", "sideways"]
    volatility_regime: Literal["low", "normal", "high"]
    market_regime: Literal["bull", "bear", "sideways"]
    confidence: float

class TechnicalScores(BaseModel):
    trend_score: float
    momentum_score: float
    volume_score: float
    risk_score: float
    relative_strength_1m: float
    relative_strength_3m: float
    relative_strength_6m: float

class FundamentalScores(BaseModel):
    valuation_score: float
    growth_score: float
    quality_score: float
    financial_health_score: float

class AlphaScores(BaseModel):
    earnings_reaction_score: float
    breakout_confirmation_score: float
    relative_strength_composite: float

class Agent3Output(BaseModel):
    ticker: str
    as_of: datetime
    data_source: Literal["batch", "streaming"]
    regime: RegimeState
    technical: TechnicalScores
    fundamental: FundamentalScores
    alpha: AlphaScores
    pre_score: float
    conviction_score: float
    confidence: float
    dominant_driver: str
    recommended_horizon: Literal["short", "medium", "long"]
    bull_thesis: str
    bear_thesis: str
    conflicts_resolved: list[str]
    stale_inputs: list[str]
    source_map: dict[str, str]
```

#### 4.8 Observability Metrics

```
agent3_runs_total
agent3_failures_total{reason}
agent3_latency_seconds{stage}
agent3_stale_inputs_total{source}
agent3_feature_missing_total{layer}
agent3_provider_calls_total{provider}
agent3_pre_score_histogram
agent3_conviction_score_histogram
agent3_data_source_total{source}       # batch vs streaming split
```

---

### Agent 1: Earnings Call Analyst

**Purpose:** Convert unstructured earnings call transcripts into structured analytical signals with temporal awareness across quarters. Detects management tone shifts, extracts structured financial metrics, identifies guidance deltas, and generates sourced bull/bear investment memos.

**Event Integration:**
- Consumes: `events:filings` (filtered to 10-Q, 10-K, 8-K with earnings content)
- Produces: `events:agent_output` with `agent_name=earnings`
- Feature Store: `feat:{ticker}:earnings` with 90-day TTL

**Pipeline:**

1. EDGAR poller (Celery cron, hourly) polls for new filings → publishes to `events:filings`
2. Agent 1 consumer group fetches transcript text via EDGAR HTTPS; resolves CIK from ticker
3. Chunks into 1,000-token segments (100-token overlap) using tiktoken; preserves speaker + section metadata
4. Embeds via OpenAI `text-embedding-3-small`; stores in pgvector `transcript_chunks` table
5. GPT-4o function calling: extracts EPS (actual vs estimate), revenue (actual vs estimate), gross margin, guidance label, key forward statements — all with source chunk references
6. Tone scoring per section: GPT-4o prompted classifier → `tone_score` float -1 to 1 per section
7. Tone drift: retrieves prior 4 quarters of tone scores from PostgreSQL; computes cosine drift; flags sections with drift > 0.15
8. Guidance delta: raise / maintain / lower vs prior quarter
9. Bull/bear memo generation via LangChain chain; mandatory source citations enforced; ungrounded claims rejected
10. Writes to `tone_scores` table, `agent_outputs`, updates `feat:{ticker}:earnings`, publishes to `events:agent_output`

| Component | Technology |
|---|---|
| EDGAR integration | httpx async + CIK resolver |
| Chunking | tiktoken |
| Embeddings | OpenAI text-embedding-3-small |
| Vector store | pgvector transcript_chunks table |
| LLM | GPT-4o function calling (extraction) + LangChain chain (memo) |
| Structured output | Pydantic v2 |

> **Hardest engineering problem:** Tone drift detection requires holding 4 quarters of prior tone vectors in context simultaneously. Solution: store per-section tone scores as float arrays in PostgreSQL and compute cosine drift at inference time, passing only the delta as structured context to the LLM — not raw prior transcripts.

---

### Agent 4: SEC Filing Deep-Dive

**Purpose:** Forensic-level document analysis on SEC filings to surface what management buries in footnotes. Detects language drift at the sentence level — not just new sections, but softened clauses within existing risk disclosures.

**Event Integration:**
- Consumes: `events:filings` (same stream as Agent 1; same EDGAR poller; zero new infrastructure)
- Produces: `events:agent_output` with `agent_name=sec_filings`
- Feature Store: `feat:{ticker}:filings` with 90-day TTL

**Pipeline:**

1. Agent 4 consumer group on `events:filings` (separate from Agent 1 consumer group — processed independently)
2. Fetches full filing HTML via EDGAR HTTPS; parses using BeautifulSoup; extracts sections by SEC item label (Item 1A, Item 7, Notes to Financial Statements)
3. Chunks each section; embeds via OpenAI `text-embedding-3-small`; stores in pgvector `filing_sections` with ticker, filing_type, period, section, filing_date
4. Retrieves prior period sections from pgvector for same ticker + section
5. Per-sentence cosine distance: splits current and prior sections into sentences using spaCy sentencizer; embeds each sentence; flags sentence pairs with drift > 0.15
6. GPT-4o analysis of changed sentences only: classifies as new risk added / risk removed / language softened / accounting policy change / related-party disclosure
7. Severity scoring: critical / elevated / informational
8. Writes to `red_flags` table; updates `feat:{ticker}:filings`; publishes to `events:agent_output`

> **Hardest engineering problem:** The "softened footnote" problem — a clause changed from "will result in material loss" to "may result in loss" is highly significant. Standard embedding similarity on whole paragraphs misses this. Solution: per-sentence cosine drift threshold at 0.15 — changed sentences are flagged and passed to the LLM, unchanged sentences are discarded. The LLM only reads what actually changed, dramatically reducing noise and token cost.

---

## 5. Shared Memory Layer

| Store | Technology | Contents |
|---|---|---|
| Relational + Vector DB | PostgreSQL 16 + pgvector | Agent outputs, agent3_feature_snapshots, price_bars, fundamental_snapshots, sector_reference_metrics, earnings_reactions, tone_scores, transcript_chunks, filing_sections, red_flags, conviction_history, agent_episodes, backtest_results |
| Cache + Event Bus + Feature Store | Redis 7 | feat:{ticker}:* feature hashes, Redis Streams (events:*), synth:accuracy:* Thompson sampling state, Alpha Vantage token bucket, DLQ stream |

### PostgreSQL Schema

| Table | Key Columns | Purpose |
|---|---|---|
| `agent_outputs` | id, ticker, agent_name, output_json, created_at | All agent outputs as structured JSON |
| `agent3_feature_snapshots` | id, ticker, as_of, regime_json, technical_json, fundamental_json, alpha_json, score_json, data_freshness_json, data_source | Agent 3 ML seed table — enables training without log reconstruction |
| `price_bars` | ticker, date, open, high, low, close, volume | Raw OHLCV; source for batch technical computation |
| `fundamental_snapshots` | ticker, date, source, field, value | Raw fundamentals before normalization; source tagged for Alpha Vantage vs yfinance |
| `sector_reference_metrics` | sector, field, median, p25, p75, date | Sector normalization reference table |
| `earnings_reactions` | ticker, earnings_date, gap_pct, drift_5d | Historical earnings gaps for Layer D alpha context |
| `transcript_chunks` | id, ticker, quarter, speaker, section, chunk_text, embedding vector(1536), filing_date | Agent 1 pgvector embeddings |
| `tone_scores` | id, ticker, quarter, section, score, created_at | Per-section tone scores across quarters |
| `filing_sections` | id, ticker, filing_type, period, section, chunk_text, embedding vector(1536), filing_date | Agent 4 pgvector embeddings |
| `red_flags` | id, ticker, filing_type, period, section, severity, description, source_sentence, prior_sentence, source_url | Agent 4 red flag findings |
| `conviction_history` | id, ticker, score, agent_weights_json, horizon, created_at, outcome_30d, outcome_60d, outcome_90d | Synthesizer predictions + forward outcomes for Thompson sampling |
| `agent_episodes` | episode_id UUID, agent_name, ticker, inputs_snapshot JSONB, reasoning_chain JSONB, tools_called JSONB, output_snapshot JSONB, data_staleness JSONB, duration_ms, created_at | Full decision audit trail per agent run |
| `backtest_results` | id, ticker, as_of, conviction_score, dominant_driver, regime, forward_return_30d, forward_return_90d | Historical replay results for backtesting harness |

---

## 6. Self-Calibrating Conviction Synthesizer

The synthesizer consumes outputs from all 3 agents and produces the final investment brief with self-calibrating Thompson sampling weights.

### Synthesis Algorithm

1. Load 3 agent signals from Redis feature store: `feat:{ticker}:conviction` (A3), `feat:{ticker}:earnings` (A1), `feat:{ticker}:filings` (A4); PostgreSQL fallback for stale or missing
2. Staleness check: A3 threshold 1h, A1 threshold 90d, A4 threshold 90d; stale_inputs passed to LLM
3. Thompson sampling weights: draw from Beta(alpha, beta) per agent per horizon; weight floor 5%
4. Conflict detection across agents:
   - A3 conviction > 70 but A4 critical red flag count > 0 → flag
   - A1 guidance_delta = lower but A3 conviction > 65 → flag
   - A1 tone drift strongly negative (section drift > 0.30) but A3 momentum_score > 70 → flag
5. GPT-4o chain-of-thought: receives all 3 summaries + weights + conflicts + stale flags; produces final brief
6. Write `conviction_history` row with all agent weights and score
7. APScheduler outcome tracker: daily job fetches forward price at T+30d/60d/90d; updates outcome columns; updates Beta distributions; enforces weight floor

### Thompson Sampling State

```
synth:accuracy:short    → Hash {a3_alpha, a3_beta, a1_alpha, a1_beta, a4_alpha, a4_beta}
synth:accuracy:medium   → Hash {a3_alpha, a3_beta, a1_alpha, a1_beta, a4_alpha, a4_beta}
synth:accuracy:long     → Hash {a3_alpha, a3_beta, a1_alpha, a1_beta, a4_alpha, a4_beta}
```

Initialize all at Beta(1,1) — uniform prior. After each T+30d outcome: correct direction prediction increments alpha; incorrect increments beta. Weight for each agent at synthesis time is sampled from its current Beta distribution, then floor-clipped to 5%.

---

## 7. Episodic Memory & Decision Audit

Every agent decision is logged with its full reasoning chain — inputs consumed, tools called, conclusions reached. This closes the diagnostic gap in the self-calibration loop: when a prediction is wrong, the episode shows whether it was due to stale data, a failed conflict resolution, or a missing signal.

**Implementation:** Python decorator on each agent's main run function. Snapshots Redis feature store reads, captures LangChain chain-of-thought via callbacks, records tool call latencies, writes `agent_episodes` on completion. One-line change per agent; ~50 lines of decorator code total.

**Retention:** agent_episodes pruned after 180 days via pg_cron. Synthesizer episodes retained 1 year.

| Field | Content |
|---|---|
| `episode_id` | UUID primary key |
| `agent_name` | technical_fundamental / earnings / sec_filings / synthesizer |
| `ticker` | Target instrument |
| `inputs_snapshot` | JSONB snapshot of all feature store values consumed |
| `reasoning_chain` | JSONB ordered list of reasoning steps (LangChain chain-of-thought) |
| `tools_called` | JSONB list of API + LLM calls with latencies |
| `output_snapshot` | JSONB full structured output |
| `data_staleness` | JSONB age of each input at decision time |
| `duration_ms` | Total agent run duration |

---

## 8. Project Milestones

**Total: 28 weeks part-time (~15 hours/week)**

**Exit ramp at M12:** Foundation + Agent 3 (batch + streaming) + K3s + Grafana is a complete, production-grade, demo-ready project in ~16 weeks. Every milestone after M12 adds capability to an already-running system.

---

### Phase 1 — Foundation (Weeks 1–3)

#### M1 — Infrastructure Scaffold (2 weeks)

**Deliverable:** `docker compose up` green. Redis Streams roundtrip test passes. pgvector active. Dummy episode in agent_episodes. DLQ consumer logging unacked messages.

Tasks:
- Docker Compose: PostgreSQL 16 + pgvector, Redis 7, FastAPI skeleton, Streamlit shell, Celery worker + beat
- Alembic migrations: all tables — agent_outputs, agent_episodes, conviction_history, agent3_feature_snapshots, price_bars, fundamental_snapshots, sector_reference_metrics, earnings_reactions, transcript_chunks, filing_sections, red_flags, backtest_results
- Redis Streams event bus client: producer + consumer group wrapper with ack, retry, dead-letter routing to `events:dlq`
- Redis feature store client: typed read/write helpers with TTL per key pattern, staleness checker
- Episodic memory decorator (~50 lines): snapshots feature store reads, captures LangChain chain-of-thought, records tool latencies, writes agent_episodes on completion
- `.env.example`, secrets management, structlog JSON logging, Pytest scaffold with Redis + PostgreSQL fixtures

**Technologies:** PostgreSQL 16 + pgvector, Redis 7, FastAPI, Alembic, Pydantic v2, Docker Compose, structlog

---

#### M2 — Orchestrator + Watchlist API (1 week)

**Deliverable:** `POST /analyze/AAPL` returns correctly-shaped empty signal bundle with staleness flags. All routes documented via FastAPI auto-docs.

Tasks:
- LangGraph master orchestrator: routes ticker queries, fans out to all active agents in parallel with timeout handling, merges results
- FastAPI routes: `GET /health`, `POST /analyze/{ticker}`, `GET /signals/{ticker}`, `GET /brief/{ticker}`, `POST /watchlist`, `DELETE /watchlist/{ticker}`, `GET /episodes/{ticker}`
- Watchlist CRUD in PostgreSQL; APScheduler hourly sweep of watchlist tickers
- Staleness checker: reads all `feat:{ticker}:*` TTLs, returns per-agent freshness map with stale/missing flags
- Pytest integration test: correct response schema, correct staleness flags, 200 status

**Technologies:** LangGraph 0.2.x, FastAPI, httpx, APScheduler, Pytest

---

### Phase 2 — Agent 3: Batch Pipeline (Weeks 4–9)

#### M3 — OHLCV Ingest + Layer A Regime (1.5 weeks)

**Deliverable:** `events:prices` populating every 15 min. `feat:AAPL:technical.trend_regime` correct vs manual check. `data_source=batch` field present — will flip to streaming in Phase 3.

Tasks:
- Celery cron poller (every 15 min): yfinance OHLCV + SPY for all watchlist tickers → events:prices → price_bars table
- Layer A stock trend regime: price vs 200 EMA, 50/200 EMA cross state, 50-day EMA slope, 200-day EMA slope
- Layer A stock volatility regime: ATR/price, 20d/60d realized vol, short/long vol ratio
- Layer A market regime: SPY vs SPY 200 EMA, SPY 50/200 cross state
- Output: trend_regime, vol_regime, market_regime, regime_confidence; write to `feat:{ticker}:technical` with `data_source=batch`
- Unit tests: bull regime correct above 200 EMA with positive slope; bear correct below with negative slope

**Technologies:** yfinance 0.2.x, Celery, TA-Lib, pandas, Redis Streams

---

#### M4 — Layer B Technical Features (1 week)

**Deliverable:** `feat:AAPL:technical` fully populated within seconds of price event. RSI=72 produces different classification in bull vs bear regime — verified by unit test.

Tasks:
- T1 trend: price vs 20/50/200 EMA, EMA slopes, distance from 50d/200d EMA (%), 52-week high/low proximity, 20-day breakout level
- T1 momentum: RSI(14), MACD histogram, 1m rate of change, 3m rate of change
- T1 volume: OBV, relative volume (vol / 20d avg), up-day vs down-day volume concentration
- T1 risk: ATR/price, 20d realized vol percentile vs 252d window
- Regime-adjusted classification enforced per indicator
- Compute trend_score, momentum_score, volume_score, risk_score (0–100 each)
- Publish to events:agent_output; episodic decorator active

**Technologies:** TA-Lib 0.4.x, pandas, Redis Streams, Pydantic v2

---

#### M5 — Layer C Fundamentals + Layer D Alpha (1.5 weeks)

**Deliverable:** `feat:AAPL:fundamental` and `feat:AAPL:alpha` populated. Sector percentile ranks correct. Earnings reactions present for last 4 quarters. Alpha Vantage call counter visible in logs against 25/day budget.

Tasks:
- Alpha Vantage daily poller: valuation, growth, quality, health fields; aggressive caching; Redis token bucket enforcing 25/day limit
- yfinance fallback for rate-limited or missing fields; source tagged in fundamental_snapshots
- Seed sector_reference_metrics: sector median + p25/p75 per ratio via yfinance batch
- Normalize each ratio to sector-relative percentile; compute four fundamental sub-scores
- Write to feat:{ticker}:fundamental (24h TTL) and fundamental_snapshots table
- Layer D relative strength: 1m/3m/6m return minus SPY (from existing SPY data in M3 poller — zero extra API calls)
- Layer D earnings reaction proxy: backfill last 4 earnings gaps + 5d drift from historical OHLCV into earnings_reactions; daily update check
- Layer D breakout confirmation: price above prior 20d range with volume > 1.5× 20d avg
- Write to feat:{ticker}:alpha (24h TTL)

**Technologies:** Alpha Vantage, yfinance, pandas, Pydantic v2, PostgreSQL

---

#### M6 — Pre-Scorer + LLM Synthesis + Full Output (1 week)

**Deliverable:** `POST /analyze/AAPL` returns full `Agent3Output`. pre_score vs conviction delta visible. Episode in agent_episodes. agent3_feature_snapshots row written. Streamlit dashboard working locally.

Tasks:
- Deterministic pre-scorer with horizon-adjusted weights
- Conflict detection rules across all four layers
- LangChain chain: structured sub-scores + pre_score + conflicts → GPT-4o → bounded output
- Validate full Agent3Output Pydantic schema with sub-model hierarchy
- Write to agent_outputs, agent3_feature_snapshots (ML seed row per run)
- Write feat:{ticker}:conviction (24h TTL)
- Episodic decorator captures full decision audit
- Prometheus custom metrics: all agent3_* counters
- Basic Streamlit dashboard: conviction gauge, layer sub-score grid, regime badge, bull/bear thesis, episode explorer, watchlist sidebar

**Technologies:** LangChain, OpenAI GPT-4o, Pydantic v2, LangGraph, Streamlit, Prometheus

---

### Phase 3 — Kafka + PyFlink Streaming (Weeks 10–12)

#### M7 — Alpaca WebSocket → Kafka Ingest (1 week)

**Deliverable:** Alpaca ticks flowing into Kafka `prices.raw` during market hours. `events:prices` receiving both real-time and batch events. Fallback verified by stopping Kafka — Agent 3 conviction scores unchanged.

Tasks:
- Add `docker-compose.kafka.yml` overlay: single Kafka broker KRaft mode; `prices.raw` topic with ticker as partition key; topic auto-creation disabled
- Python asyncio producer: Alpaca IEX WebSocket subscription for all watchlist tickers; reconnect with exponential backoff; serializes trade events as JSON
- Kafka consumer bridge (~30 lines): reads `prices.raw` → Redis XADD to `events:prices` stream
- yfinance Celery poller continues running as fallback; both paths feed same `events:prices` stream
- Fallback test: stop Kafka container; verify yfinance poller keeps `events:prices` alive; Agent 3 produces identical output

**Technologies:** Apache Kafka (KRaft), Alpaca WebSocket, asyncio, confluent-kafka-python

---

#### M8 — PyFlink Real-Time Feature Computation (2 weeks)

**Deliverable:** `feat:AAPL:technical` updating with `data_source=streaming` in real-time during market hours. RSI and regime values match yfinance batch within 0.5 pts. Checkpoint recovery verified. Flink dashboard at localhost:8081 showing job health.

Tasks:
- Add Flink session cluster to `docker-compose.kafka.yml`: one JobManager + one TaskManager (apache/flink:1.19-java11 + PyFlink); Flink dashboard port 8081
- PyFlink DataStream job: KafkaSource with event-time watermarks (5s max out-of-orderness)
- Sliding window assigners: 1-min, 5-min, 15-min OHLCV aggregation via SlidingEventTimeWindows
- PyFlink UDFs wrapping TA-Lib: RSI, MACD histogram, EMA 20/50/200, OBV, ATR per window per ticker
- Regime computation inside 15-min window: trend_regime, vol_regime computed in Flink state
- Redis sink: writes feat:{ticker}:technical hash with `data_source=streaming`
- RocksDB state backend; exactly-once checkpointing every 30s
- Agent 3 updated: checks `data_source` field; uses streaming features when fresh, falls back to batch recomputation if stale
- Accuracy validation script: compare Flink vs yfinance batch for 5 tickers over 1 trading day; assert < 0.5 pt difference on RSI and regime
- Checkpoint recovery test: kill TaskManager mid-job; restart; verify resumption from last checkpoint

**Technologies:** Apache Flink 1.19, PyFlink, TA-Lib UDFs, RocksDB, KafkaSource, SlidingEventTimeWindows

---

### Phase 4 — K3s Deployment + Full Observability (Weeks 13–16)

#### M9 — Server Setup + Stateful Services (1 week)

**Deliverable:** K3s cluster running on dedicated server. PostgreSQL, Redis, Kafka all Running with data surviving pod restarts. Alembic migrations applied to K3s PostgreSQL.

Tasks:
- Ubuntu 24.04 LTS headless; SSH key auth; disable password login; static IP or DHCP reservation
- K3s: `curl -sfL https://get.k3s.io | sh`; copy kubeconfig to dev machine; verify `kubectl get nodes`
- Install Helm 3 on dev machine
- Deploy PostgreSQL + pgvector via Helm (bitnami/postgresql): PVC via local-path provisioner; resource limits 1Gi RAM / 500m CPU; liveness probe `pg_isready`; run Alembic migrations
- Deploy Redis via Helm (bitnami/redis): persistence enabled; maxmemory 512mb; allkeys-lru; liveness probe `redis-cli ping`
- Deploy Kafka via Helm (bitnami/kafka): single broker KRaft; PVC for log segments; liveness probe `kafka-broker-api-versions`
- Data persistence test: delete each pod; wait for reschedule; verify data survived PVC re-attach on all three

**Server requirements:** 8 GB RAM (16 GB recommended), 128 GB SSD, Ubuntu 22.04 or 24.04 LTS, Ethernet

**Technologies:** K3s, Helm 3, PVC, bitnami/postgresql, bitnami/redis, bitnami/kafka

---

#### M10 — App Deployments + Ingress + Rolling Updates (1 week)

**Deliverable:** Dashboard live at `invest.local` from any LAN device. Flink dashboard at `invest.local/flink`. Zero-downtime deploy verified. `deploy.sh` runs end-to-end in under 3 minutes.

Tasks:
- Multi-stage Dockerfiles: FastAPI, Streamlit, Celery worker, Celery beat, PyFlink job
- Local registry on K3s node (registry:2); Makefile: `make build && make push`
- K8s Deployments: FastAPI (2 replicas), Streamlit (1), Celery worker (2), Celery beat (1); PyFlink as K8s Job
- ConfigMaps: polling intervals, staleness thresholds, horizon weights, AV daily budget; Secrets: all API keys
- ClusterIP Services for inter-pod communication; readiness probes: `/health` for FastAPI
- Traefik Ingress: `invest.local/api` → FastAPI, `invest.local/dashboard` → Streamlit, `invest.local/flink` → Flink dashboard
- RollingUpdate: maxSurge 1, maxUnavailable 0; zero-downtime deploy test
- HPA for Celery workers: 1–4 replicas at 70% CPU
- `deploy.sh`: build → push → kubectl apply → rollout status
- Rollback test: `kubectl rollout undo deployment/fastapi`

**Technologies:** K3s Traefik, HPA, RollingUpdate, ConfigMap, Secrets, deploy.sh

---

#### M11 — Prometheus + Grafana Observability (1 week)

**Deliverable:** Full observability at `invest.local/grafana`. All Agent 3 Prometheus metrics visible. Alpha Vantage daily call gauge live. Flink checkpoint tracking active. All alert rules firing correctly in test.

Tasks:
- Deploy `kube-prometheus-stack` via Helm; Grafana at `invest.local/grafana`
- FastAPI `/metrics` via `prometheus-fastapi-instrumentator`
- All Agent 3 custom metrics from Section 4.8 wired
- Grafana dashboards: cluster resources, Agent 3 latency per stage, Alpha Vantage calls vs 25/day gauge, Redis feature store TTL hit rate, Kafka consumer lag, Flink job throughput + checkpoint intervals, conviction score distribution
- Alert rules: pod CrashLoopBackOff, PostgreSQL disk > 80%, Redis memory > 90%, Agent 3 latency > 10s, Kafka lag > 500, AV calls > 20, Flink job not running
- Operational runbook: restart stateful service, check Kafka lag, debug stale feature store, force re-analyze, recover Flink from checkpoint, rollback deployment

**Technologies:** Prometheus, Grafana, kube-prometheus-stack, Flink metrics

---

#### M12 — End-to-End Verification + Hardening (1 week)

**Deliverable:** Complete E2E pipeline verified on K3s with streaming active. Chaos tests pass. Rate limiting enforced. pg_cron running. **System is production-stable — exit ramp: project is complete and demo-ready at this milestone.**

Tasks:
- Full pipeline trace: Alpaca tick → Kafka → PyFlink → Redis (streaming) → Agent 3 → events:agent_output → FastAPI → Streamlit — every hop verified in Grafana
- Streaming vs batch accuracy on K3s: compare feat:{ticker}:technical values from Flink vs yfinance batch for 5 tickers over one trading day
- Chaos tests: kill Kafka pod (verify yfinance fallback); kill Flink TaskManager (verify checkpoint recovery); kill FastAPI pod (verify Traefik routes to survivor)
- Resource limit tuning based on actual `kubectl top pods` usage observed in M9–M11
- Rate limit hardening: Redis token bucket (INCR + EXPIRE) for Alpha Vantage; exponential backoff on all external HTTP; DLQ for failed agent runs
- pg_cron: weekly prune of agent_episodes > 180 days; verify via pg_cron log table

**Technologies:** chaos testing, Redis token bucket, pg_cron, resource tuning

---

### Phase 5 — Agents 1 + 4 (Weeks 17–23)

#### M13 — EDGAR Poller + Transcript Pipeline (1.5 weeks)

**Deliverable:** `events:filings` populating. New filing triggers Agent 1 within 60 seconds. EPS and guidance extracted correctly from 3 test transcripts. Running on K3s.

Tasks:
- Celery cron EDGAR poller (hourly): EDGAR full-text search API for new 10-Q, 10-K, 8-K; publishes to events:filings; respect 10 req/sec limit
- Agent 1 consumer group: fetch filing text via EDGAR HTTPS; resolve CIK via company search API
- Chunk via tiktoken (1,000 tokens, 100 overlap); preserve speaker + section metadata
- Embed via OpenAI text-embedding-3-small; store in pgvector transcript_chunks
- GPT-4o function calling: EPS actual vs estimate, revenue actual vs estimate, gross margin, guidance label, key forward statements with chunk references
- Accuracy verification on 3 known transcripts with manually checked values
- Deploy to K3s via deploy.sh (update Celery worker Deployment)

**Technologies:** SEC EDGAR, pgvector, OpenAI embeddings, tiktoken, GPT-4o function calling, K3s

---

#### M14 — Tone Scoring + Bull/Bear Memo (1.5 weeks)

**Deliverable:** Full Agent 1 on K3s. Tone drift across 4 quarters visible in Streamlit Agent 1 panel. Bull/bear memo with citations live at `invest.local`.

Tasks:
- GPT-4o tone scoring per section: tone_score float -1 to 1 per section; store in tone_scores table
- Tone drift: retrieve prior 4 quarters; compute cosine drift; flag sections with drift > 0.15
- Guidance delta: raise / maintain / lower vs prior quarter
- Bull/bear memo: LangChain chain with mandatory source citations; grounding enforced
- Write feat:{ticker}:earnings (90-day TTL): tone_score, guidance_delta, eps_surprise, revenue_surprise, tone_drift_flag, memo_summary
- Publish to events:agent_output; episode logged
- Populate Agent 1 panel in Streamlit: tone chart across 4 quarters, guidance delta badge, memo with expandable citations
- Deploy to K3s via deploy.sh

**Technologies:** GPT-4o, LangChain, pgvector, Pydantic v2, Streamlit, K3s

---

#### M15 — Filing Parse + Sentence Drift Detection (1 week)

**Deliverable:** New 10-K/10-Q triggers Agent 4 within 60 seconds. Changed sentences flagged with drift scores. filing_sections table populated. Zero new K3s services.

Tasks:
- Agent 4 consumer group on events:filings (same stream, separate consumer group — zero new infra)
- Fetch full filing HTML; parse via BeautifulSoup; extract sections by SEC item label
- Chunk + embed via OpenAI text-embedding-3-small; store in pgvector filing_sections
- Retrieve prior period sections from pgvector
- Per-sentence cosine distance via spaCy sentencizer; flag sentence pairs with drift > 0.15
- Deploy consumer to K3s Celery worker Deployment via deploy.sh

**Technologies:** SEC EDGAR, BeautifulSoup, pgvector, OpenAI embeddings, spaCy, K3s

---

#### M16 — Red Flag Detection + Dashboard (1 week)

**Deliverable:** Full Agent 4 on K3s. Red flag report generated for any ticker with recent 10-K. Per-sentence diff view live in Agent 4 dashboard panel at `invest.local`. Zero new K3s services.

Tasks:
- GPT-4o analysis of changed sentences only (drift > 0.15 — not the full filing): new risk / risk removed / language softened / accounting policy change / related-party disclosure
- Severity scoring: critical / elevated / informational
- Write red_flags table: filing_type, period, section, severity, description, source_sentence, prior_sentence, source_url
- Write feat:{ticker}:filings (90-day TTL): red_flag_count by severity, latest_filing_date, top_flag_summary
- Publish to events:agent_output; episode logged with changed sentence list in inputs_snapshot
- Populate Agent 4 panel in Streamlit: red flag count by severity badge, per-sentence diff view, filing date header
- Deploy to K3s via deploy.sh

**Technologies:** GPT-4o, pgvector, Pydantic v2, Streamlit, PostgreSQL, K3s

---

### Phase 6 — Synthesizer + Backtest (Weeks 24–28)

#### M17 — Conviction Synthesizer + Self-Calibration (2 weeks)

**Deliverable:** `POST /brief/AAPL` returns full 3-agent investment brief with Thompson-weighted conviction, conflict resolution, and sizing guidance. Prediction logged to conviction_history. Self-calibration page live at `invest.local`.

Tasks:
- Load all 3 agent signals from Redis feature store; PostgreSQL fallback for stale/missing
- Staleness check per agent with per-agent thresholds; stale_inputs to LLM
- Thompson sampling weights: Beta(1,1) initialization per agent per horizon in synth:accuracy:{horizon}; weight floor 5%
- Conflict detection across 3 agents (A3 vs A4, A1 vs A3)
- GPT-4o chain-of-thought: 3 summaries + weights + conflicts + stale flags → final brief
- Write conviction_history with all agent weights, score, horizon
- APScheduler outcome tracker: daily T+30d/60d/90d forward price fetch; update outcomes; update Beta distributions; enforce floor
- Full synthesizer panel in Streamlit: 3-agent signal grid, final conviction, Thompson weight bars, conflict resolution, sizing guidance
- Self-calibration accuracy page: per-agent prediction accuracy, weight evolution, Brier score, hit rate by horizon
- Deploy to K3s: synthesizer Deployment + APScheduler Deployment via deploy.sh

**Technologies:** LangGraph, Thompson sampling, GPT-4o, APScheduler, Redis, K3s

---

#### M18 — Backtesting Harness + Final Polish (1.5 weeks)

**Deliverable:** Backtest results page live showing 12-month hit rate, long/short spread, Brier calibration curve, and postmortem links. README published. Full system on K3s production server. Project complete and demo-ready.

Tasks:
- Historical replay script: iterate price_bars + fundamental_snapshots for last 12 months at monthly snapshots; run Agent 3 pipeline (regime → technical → fundamental → alpha → pre-scorer) at each snapshot; store in backtest_results
- Hit rate: % of high-conviction predictions (score > 65) with positive 30d forward return; broken down by dominant_driver and regime
- Long/short spread: top-quintile conviction vs bottom-quintile conviction mean return
- Brier score: calibration of conviction_score as direction probability
- Backtest page in Streamlit: hit rate by conviction bucket (bar chart), monthly P&L (line chart), calibration curve, worst-prediction postmortems linked to agent_episodes rows
- Limitation disclosures hardcoded: survivorship bias, look-ahead risk in fundamentals, no transaction costs, single-stock
- Final polish: README with system architecture diagram, setup instructions, backtest results summary; clear all TODOs; final deploy.sh run to production K3s
- Optional: K3s Flink Operator deployment for production Flink cluster management

**Technologies:** pandas, yfinance, scikit-learn (Brier), Streamlit, PostgreSQL, K3s

---

### Milestone Summary

| Phase | Milestones | Duration | Deliverable |
|---|---|---|---|
| 1 — Foundation | M1–M2 | 3 weeks | Infra running, orchestrator + API live |
| 2 — Agent 3 batch | M3–M6 | 6 weeks | Agent 3 v4 fully functional, dashboard local |
| 3 — Kafka + Flink | M7–M8 | 3 weeks | Real-time streaming path verified |
| 4 — K3s + observability | M9–M12 | 4 weeks | Full system deployed + monitored on K3s |
| 5 — Agents 1 + 4 | M13–M16 | 7 weeks | All 3 agents running on K3s production |
| 6 — Synthesizer + backtest | M17–M18 | 3.5 weeks | Full platform with backtest results |
| **Total** | **18 milestones** | **~28 weeks** | **Production-ready 3-agent investment platform** |

> **Exit ramp at M12 (~16 weeks):** Foundation + Agent 3 (batch + streaming) + K3s + Grafana is a complete, polished, production-grade portfolio project. The end-to-end pipeline runs: Alpaca tick → Kafka → Flink → Redis → Agent 3 → FastAPI → Streamlit → Grafana dashboards. Every milestone after M12 adds a new agent or capability to an already-running system — no milestone requires tearing anything down.

---

## 9. Environment Setup & API Costs

### Required API Keys

| Service | Key | Free Tier | Strategy |
|---|---|---|---|
| OpenAI | `OPENAI_API_KEY` | Pay per use | ~$15–30/month for trio system at moderate usage |
| Alpha Vantage | `ALPHAVANTAGE_API_KEY` | 25 req/day | Redis token bucket; yfinance fallback; stagger refreshes across day |
| SEC EDGAR | None | Unlimited (10 req/sec) | Always free; rate limit respected via httpx throttle |
| Alpaca | `ALPACA_API_KEY` | Free paper account | Free IEX WebSocket; upgrade to SIP for full market data |
| FRED (future Agent 5) | `FRED_API_KEY` | Free, 120 req/min | Deferred |

> **OpenAI cost estimate for the trio:** Agent 3 uses 1 LLM call per analysis run. Agent 1 uses 2 calls per earnings event (extraction + memo). Agent 4 uses 1 call per filing on changed sentences only. Synthesizer uses 1 call per brief. For a 10-ticker watchlist analyzed daily, estimated cost is $10–20/month including embeddings via text-embedding-3-small.

### Docker Compose Services

| Service | Image | Purpose |
|---|---|---|
| `postgres` | pgvector/pgvector:pg16 | Relational DB + vector search |
| `redis` | redis:7-alpine | Event bus + feature store + cache |
| `fastapi` | Custom Python 3.12 | REST API |
| `streamlit` | Custom Python 3.12 | Interactive dashboard |
| `celery-worker` | Custom Python 3.12 | OHLCV poller, EDGAR poller, Alpha Vantage poller |
| `celery-beat` | Custom Python 3.12 | Cron scheduler |
| `kafka` (Phase 3+) | confluentinc/cp-kafka | Real-time price pipeline message bus |
| `flink` (Phase 3+) | apache/flink:1.19-java11 + PyFlink | Regime + indicator computation from tick stream |

### Project Structure

```
investment_assistant/
├── agents/
│   ├── agent3/
│   │   ├── regime.py            # Layer A: regime features
│   │   ├── technical.py         # Layer B: T1/T2 indicators
│   │   ├── fundamental.py       # Layer C: four-bucket fundamentals
│   │   ├── alpha.py             # Layer D: relative strength + earnings + breakout
│   │   ├── scorer.py            # Deterministic pre-scorer
│   │   ├── llm.py               # Conflict resolution + thesis generation
│   │   └── schemas.py           # Agent3Output + sub-model Pydantic schemas
│   ├── agent1/
│   │   ├── poller.py            # EDGAR filing poller
│   │   ├── chunker.py           # tiktoken chunking + embedding
│   │   ├── extractor.py         # GPT-4o function calling extraction
│   │   ├── tone.py              # Tone scoring + drift detection
│   │   ├── memo.py              # Bull/bear memo generation
│   │   └── schemas.py
│   └── agent4/
│       ├── parser.py            # BeautifulSoup section extraction
│       ├── drift.py             # Per-sentence cosine drift detection
│       ├── classifier.py        # GPT-4o red flag classification
│       └── schemas.py
├── core/
│   ├── orchestrator.py          # LangGraph master orchestrator
│   ├── synthesizer.py           # Conviction synthesizer + Thompson sampling
│   ├── event_bus.py             # Redis Streams client
│   ├── feature_store.py         # Redis feature store client
│   └── episodic.py              # Episodic memory decorator
├── api/                         # FastAPI routes
├── dashboard/                   # Streamlit app + all panels
├── tasks/                       # Celery task definitions
├── db/                          # Alembic migrations
├── kafka_pipeline/
│   ├── producer.py              # Alpaca WebSocket → Kafka
│   ├── bridge.py                # Kafka → Redis Streams bridge
│   └── flink_job.py             # PyFlink DataStream job
├── backtest/                    # Historical replay + metrics
├── tests/                       # Pytest suite per agent + integration
├── k8s/                         # K8s manifests (Deployments, Services, Ingress, HPA)
├── docker-compose.yml
├── docker-compose.kafka.yml     # Kafka + Flink overlay
└── .env.example
```

---

## 10. K3s Production Deployment

### Server Requirements

| Component | Minimum | Notes |
|---|---|---|
| RAM | 8 GB (16 GB recommended) | K3s ~512 MB; PostgreSQL ~1 GB; Redis ~256 MB; Kafka ~1 GB; Flink ~1.5 GB; agents + API ~2 GB |
| Storage | 128 GB SSD | PostgreSQL + Kafka logs + agent3_feature_snapshots growth + container images |
| OS | Ubuntu 22.04 or 24.04 LTS | Headless, no GUI, SSH only |
| Network | Ethernet to home router | Static IP or DHCP reservation |
| Cost | $0 (spare laptop) | K3s free; electricity ~$5/month |

### K3s Service Map

| Service | Helm Chart | Replicas | Key Config |
|---|---|---|---|
| PostgreSQL + pgvector | bitnami/postgresql | 1 | PVC 40Gi, 1Gi RAM limit |
| Redis | bitnami/redis | 1 | PVC 10Gi, 512mb maxmemory, allkeys-lru |
| Kafka | bitnami/kafka | 1 | PVC 20Gi, KRaft mode |
| FastAPI | Custom | 2 | HPA 1–4 at 70% CPU, /health readiness |
| Streamlit | Custom | 1 | TCP readiness probe |
| Celery worker | Custom | 2 | HPA 1–4 at 70% CPU |
| Celery beat | Custom | 1 | Single replica only |
| PyFlink job | Custom | 1 | K8s Job; restart on failure |
| Prometheus + Grafana | kube-prometheus-stack | 1 | PVC 20Gi for Prometheus TSDB |

### Ingress Routing (Traefik)

| Path | Backend | Purpose |
|---|---|---|
| `invest.local/api` | FastAPI ClusterIP | REST API |
| `invest.local/dashboard` | Streamlit ClusterIP | Interactive dashboard |
| `invest.local/grafana` | Grafana ClusterIP | Observability dashboards |
| `invest.local/flink` | Flink JobManager ClusterIP | Flink job health + checkpoint status |

---

## 11. Version History

| Version | Date | Key Changes |
|---|---|---|
| v1.0 | 2025 | Initial 7-agent architecture: Celery, ChromaDB, Weaviate, static weights |
| v2.0 | March 2026 | Redis Streams event bus; pgvector; Redis feature store; Thompson sampling; episodic memory; optional Kafka/PyFlink |
| v3.0 | April 2026 | Agent rankings; 19-milestone plan; anchor agent; deployment-first discipline |
| v4.0 | April 2026 | Agent 3 redesigned to regime-aware four-layer architecture; deterministic pre-scorer; alpha context layer; agent3_feature_snapshots; bounded LLM role |
| v5.0 | April 2026 | Scope reduced to core trio (A3 + A1 + A4); Kafka + PyFlink included as Phase 3; K3s as Phase 4; backtesting harness as M18; 18-milestone 28-week plan; clear exit ramp at M12 |

### Deferred Agents (Future Additions)

| Agent | Signal | Why deferred | Estimated add-on |
|---|---|---|---|
| Agent 2 — News & Sentiment | Short-term narrative | NewsAPI 100/day free tier limits signal quality; NLP + NetworkX graph adds 3 weeks for a noisy signal | 3 weeks after M18 |
| Agent 6 — Insider Flow | Form 4 cluster buys | High-quality free signal; rapidfuzz entity resolution is interesting engineering; natural next addition | 2 weeks after M18 |
| Agent 7 — Estimate Revision | Analyst momentum | Bottlenecked by same AV 25/day limit as Agent 3 fundamentals — conflict unless API tier upgraded | 2 weeks after Agent 6 |
| Agent 5 — Portfolio Risk | Factor exposure | Only useful with real portfolio positions; FRED integration is straightforward | 2 weeks after positions exist |
