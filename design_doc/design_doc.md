# Ultimate Investment Assistant

**System Design Document | 7-Agent Architecture**

v4.0 — April 2026 | Agent 3 upgraded to regime-aware, feature-layered architecture

| **7** Specialist Agents | **12** Free Data Sources | **19** Milestones across 5 Phases |
|---|---|---|

---

## What's New in v4.0

- **Agent 3 fully redesigned**: replaced flat indicator + LLM architecture with a regime-aware, four-layer feature fusion engine
- **Regime layer added as Layer A**: every technical and momentum signal is now interpreted in context of trend regime and volatility regime before conflict resolution
- **Orthogonal signal layers**: flat indicator list replaced with four non-redundant layers — regime, technical, fundamental, alpha context
- **Deterministic pre-scorer**: horizon-weighted sub-scores computed before LLM call; LLM role bounded to conflict interpretation and thesis writing only
- **Fundamental depth expanded**: valuation-only ratios replaced with four buckets — valuation, growth, quality, and financial health
- **Alpha context layer added**: relative strength vs SPY, earnings reaction proxy, and volume-confirmed breakout signals
- **`agent3_feature_snapshots` table**: structured feature snapshot logged on every run, enabling ML model training without log reconstruction
- **Tiered indicator ranking**: T1/T2/T3 priority system replaces flat indicator hoarding
- **Stronger Pydantic schema**: sub-model hierarchy (`RegimeState`, `TechnicalScores`, `FundamentalScores`, `AlphaScores`) replaces flat output schema
- **Full observability spec**: Prometheus counters per provider and per feature group defined explicitly

---

## Key Upgrades from v2.0 → v3.0

- Event-driven architecture: Redis Streams replaces Celery for reactive agent triggering
- Redis feature store: sub-millisecond access to live signals across all agents
- pgvector replaces ChromaDB: consolidated storage, fewer moving parts
- Self-calibrating conviction synthesizer: learns from its own prediction accuracy
- Optional Kafka + PyFlink pipeline for real-time price streaming via Alpaca WebSocket
- Maintained free/cheap API constraint throughout

---

## 1. System Overview

The Ultimate Investment Assistant is a multi-agent system that combines 7 specialist research agents into a single decision-support platform. Each agent operates independently on a specific analytical domain, publishes its findings as events to a shared event bus (Redis Streams), writes structured outputs to a unified memory layer, and feeds a master conviction synthesizer that produces a unified investment brief per ticker.

The system is designed to run on a single machine with free-tier APIs for a solo developer, and to scale horizontally to a distributed architecture for production deployment. Version 4.0 replaces Agent 3's flat indicator engine with a regime-aware, layered feature fusion architecture that is stronger for real investing, cleaner for ML extension, and more defensible in interviews.

### Architecture Summary

| Layer | Component | Technology | Role |
|---|---|---|---|
| Orchestration | Master orchestrator | LangGraph + FastAPI | Routes queries, manages state, fan-out to agents |
| Event Bus | Agent communication | Redis Streams | Event-driven triggers, inter-agent messaging, replay |
| Intelligence | 7 specialist agents | LangChain + OpenAI | Domain-specific research and analysis |
| Memory | Shared memory layer | PostgreSQL + pgvector + Redis | Structured data, vector search, real-time cache |
| Feature Store | Live signal cache | Redis (Hashes + TTL) | Sub-ms access to latest agent outputs per ticker |
| Synthesis | Conviction synthesizer | LangGraph + Pydantic | Weighs signals, resolves conflicts, self-calibrates |
| Delivery | API + UI | FastAPI + Streamlit | REST endpoints and interactive dashboard |
| Streaming (optional) | Price pipeline | Kafka + PyFlink + Alpaca WebSocket | Real-time OHLCV ingestion; Flink computes windowed indicators and sinks to Redis |

### Core Design Principles

- **Event-driven agents** — agents react to upstream events via Redis Streams rather than polling on fixed schedules. When a new filing appears on EDGAR, it triggers the SEC agent, which triggers the synthesizer, creating a reactive chain.
- **Agent isolation** — each agent has its own data pipeline, prompt templates, output schema, and Redis Stream consumer group. Agents can be developed, tested, and deployed independently.
- **Shared memory** — all agent outputs are written to PostgreSQL (structured JSON + pgvector embeddings) with ticker + timestamp keys. Redis serves as a hot cache for the latest signal per ticker.
- **Async-first** — all agent calls are async; the orchestrator fans out in parallel using LangGraph. Redis Streams provide backpressure and retry semantics.
- **Grounded outputs** — every claim written to shared memory must have a source URL or filing ID attached. The synthesizer discards ungrounded claims.
- **Incremental build** — the system is designed to be built one agent at a time; each is useful standalone. The event bus and feature store are laid down in milestone 1.
- **Self-calibrating** — the conviction synthesizer tracks its prediction accuracy over 30/60/90-day horizons and adjusts agent weights using a Thompson sampling bandit algorithm.

---

## 2. Agent Rankings

Agents are ranked across usefulness, learning potential, and resume value to determine build order.

| Rank | Agent | Useful | Learning | Resume | Best For |
|---|---|---|---|---|---|
| 1 | **Technical + Fundamental Fusion** | ★★★★★ | ★★★★★ | ★★★★★ | Quant / ML / fintech roles |
| 2 | **Earnings Call Analyst** | ★★★★★ | ★★★★ | ★★★★★ | Applied AI / RAG roles |
| 3 | **SEC Filing Deep-Dive** | ★★★★ | ★★★★ | ★★★★ | Doc intelligence / legal AI |
| 4 | **News & Sentiment Engine** | ★★★★ | ★★★★ | ★★★ | NLP / graph ML roles |
| 5 | **Insider & Institutional Flow** | ★★★★ | ★★★ | ★★★ | Data engineering / finance |
| 6 | **Analyst Estimate Revision** | ★★★ | ★★★ | ★★★ | Quant research |
| 7 | **Portfolio Risk & Macro Monitor** | ★★★ | ★★★★ | ★★★ | Risk / portfolio management |

---

## 3. Event Bus & Feature Store Architecture

### Redis Streams as the Event Bus

Redis Streams replaces Celery as the inter-agent communication layer. Each agent publishes structured events to named streams and consumes from upstream streams using consumer groups. This provides event ordering, exactly-once delivery via consumer group acknowledgment, replay capability for debugging, and backpressure handling.

| Stream Name | Producer | Consumer(s) | Event Payload |
|---|---|---|---|
| `events:filings` | EDGAR poller (cron) | SEC Filing Agent, Earnings Agent | ticker, filing_type, filing_url, date |
| `events:news` | News poller (cron) | Sentiment Agent | ticker, headline, source, url, timestamp |
| `events:social` | Reddit/X poller (cron) | Sentiment Agent | ticker, platform, post_id, text, timestamp |
| `events:prices` | Price poller or Kafka bridge | Technical Agent | ticker, ohlcv, volume, timestamp |
| `events:estimates` | Estimate poller (cron) | Estimate Revision Agent | ticker, eps_mean, analyst_count, date |
| `events:agent_output` | All 7 agents | Conviction Synthesizer | ticker, agent_name, output_json, timestamp |
| `events:insider` | Form 4 poller (cron) | Insider Flow Agent | ticker, insider, tx_type, shares, price |
| `events:alerts` | Conviction Synthesizer | Dashboard / Notification | ticker, alert_type, severity, message |

> **Why Redis Streams instead of Kafka?** For a solo-developer system processing dozens of tickers on a polling schedule, Kafka's operational overhead is not justified. Redis Streams provides the core event bus semantics — ordered append-only logs, consumer groups, acknowledgment, and replay — with zero additional infrastructure since Redis is already in the stack. If the system grows to process thousands of tickers with sub-second latency requirements, Kafka becomes the right choice and the stream names map directly to Kafka topics.

### Redis Feature Store

Redis serves as the hot feature store for all agents. Every agent writes its latest output as a Redis hash with TTL-based expiry. Any agent or the synthesizer can retrieve the freshest signal for any ticker in under 1 millisecond.

| Key Pattern | Data Structure | TTL | Owner Agent | Purpose |
|---|---|---|---|---|
| `feat:{ticker}:technical` | Hash | 15 min | Technical Fusion | Trend, momentum, volume, risk sub-scores + regime |
| `feat:{ticker}:fundamental` | Hash | 24 hours | Technical Fusion | Valuation, growth, quality, health sub-scores |
| `feat:{ticker}:alpha` | Hash | 24 hours | Technical Fusion | Relative strength, earnings reaction, breakout scores |
| `feat:{ticker}:conviction` | Hash | 24 hours | Technical Fusion | Final conviction score, dominant driver, horizon |
| `feat:{ticker}:sentiment` | Hash | 1 hour | News Sentiment | Latest 24h/7d/30d sentiment scores |
| `feat:{ticker}:earnings` | Hash | 90 days | Earnings Analyst | Latest tone score, guidance delta, EPS |
| `feat:{ticker}:filings` | Hash | 90 days | SEC Deep-Dive | Red flag count, severity, latest filing date |
| `feat:{ticker}:insider` | Hash | 7 days | Insider Tracker | Cluster alert flag, accumulation score |
| `feat:{ticker}:estimates` | Hash | 24 hours | Estimate Tracker | Revision momentum, drift direction |
| `feat:{ticker}:risk` | Hash | 24 hours | Risk Monitor | Factor exposures, stress test P&L |
| `synth:accuracy:{horizon}` | Hash | None | Synthesizer | Prediction accuracy tracking for self-calibration |

---

## 4. Optional Kafka + Flink Real-Time Price Pipeline

For developers who want to learn streaming infrastructure or need sub-second technical indicator computation, an optional Kafka-backed price pipeline replaces the polling-based price data flow.

| Component | Technology | Role | Cost |
|---|---|---|---|
| Price Ingest | Alpaca WebSocket + Python asyncio | Subscribe to real-time trades for watchlist tickers | Free (Alpaca paper account) |
| Message Bus | Apache Kafka (single broker, KRaft mode, Docker) | Buffer and distribute price events; replay for debugging | Free (self-hosted) |
| Technical Computation | Apache Flink 1.19 (PyFlink DataStream API) | Compute rolling regime features and indicators using sliding windows with event-time watermarks; TA-Lib via PyFlink UDFs | Free (open source; ~200 lines PyFlink code) |
| Feature Sink | Redis (Hash + TTL) | Write computed features to feature store | Already in stack |
| Bridge to Redis Streams | Kafka consumer → Redis XADD | Forward price events to `events:prices` stream | ~30 lines of glue code |

> **Why PyFlink?** Alpaca's WebSocket generates genuine continuous tick data. PyFlink lets you write the job in Python and reuse TA-Lib indicator code as UDFs. You get event-time semantics for late-arriving ticks, watermarks, sliding window assigners at 1m/5m/15m granularities, RocksDB state backend for fault tolerance, and exactly-once checkpointing. In streaming mode, Agent 3 reads precomputed short-horizon features from the Redis feature store instead of recomputing from scratch.

This pipeline is entirely optional. Without it, Agent 3 polls yfinance on a schedule and computes all features in batch. The Kafka pipeline adds real-time capability and teaches streaming concepts, but the system is fully functional without it.

---

## 5. Agent Design Specifications

---

### Agent 1: Earnings Call Analyst

**Purpose:** Convert unstructured earnings call transcripts into structured analytical signals with temporal awareness across quarters. Ingests quarterly transcripts and SEC filings, extracts structured financial metrics and forward guidance, detects management tone shifts across quarters, and generates bull/bear investment memos.

**Event Integration:**
- Consumes: `events:filings` (filtered to 10-Q, 10-K, 8-K with earnings content)
- Produces: `events:agent_output` with `agent_name=earnings`
- Feature Store: writes to `feat:{ticker}:earnings` with 90-day TTL
- Vector Store: embeds transcript chunks in pgvector with quarter + speaker metadata

**Pipeline Steps:**
1. Triggered by `events:filings` stream when a new earnings-related filing is detected
2. Fetch transcript from SEC EDGAR via ticker + quarter lookup
3. Chunk transcript into 1,000-token segments with 100-token overlap
4. Embed chunks and store in pgvector with quarter + speaker metadata
5. Extract key metrics (EPS, revenue, gross margin, guidance) using Pydantic function calling
6. Score management tone per section using a prompted sentiment classifier
7. Compare tone scores against previous 4 quarters stored in PostgreSQL
8. Detect guidance delta: raise / maintain / lower vs. prior quarter
9. Generate bull/bear memo via LangChain chain with source citations
10. Write structured output to PostgreSQL; update Redis feature store; publish to `events:agent_output`

| Component | Technology | Notes |
|---|---|---|
| Orchestration | LangGraph 0.2.x | State machine, retry logic, parallel steps |
| LLM calls | OpenAI GPT-4o | Extraction (function calling), tone scoring, memo generation |
| Vector store | pgvector (PostgreSQL extension) | Transcript chunk storage and retrieval |
| Structured output | Pydantic v2 | Schema validation for all LLM outputs |
| HTTP client | httpx 0.27.x | Async SEC EDGAR + API calls |
| Data processing | Pandas 2.x | Metric time series, Q-o-Q delta computation |
| Event bus | Redis Streams | Consume filings events, publish agent output events |

> **Hardest engineering problem:** Tone shift detection across quarters requires holding 4 quarters of prior tone vectors in context simultaneously. Naively re-embedding each quarter independently loses the comparative signal. Solution: store per-section tone scores as float arrays in PostgreSQL and compute cosine drift at inference time, passing the delta as structured context to the LLM rather than raw text.

---

### Agent 2: News & Sentiment Engine

**Purpose:** Transform the noisy, high-volume news stream into structured per-ticker sentiment signals with trend awareness. Aggregates financial news from multiple sources, scores sentiment per ticker using a calibrated LLM classifier, detects narrative shifts, and flags coordinated posting behavior patterns.

**Event Integration:**
- Consumes: `events:news`, `events:social` (populated by lightweight cron pollers)
- Produces: `events:agent_output` with `agent_name=sentiment`; `events:alerts` for narrative shift alerts
- Feature Store: writes to `feat:{ticker}:sentiment` with 1-hour TTL

**Pipeline Steps:**
1. Triggered by `events:news` and `events:social` streams as new articles/posts arrive
2. Deduplicate articles by URL hash; filter to ticker-relevant content using keyword + embedding match in pgvector
3. Score each article/post: sentiment (-1 to 1), relevance (0 to 1), source credibility weight
4. Aggregate scores into rolling 24h / 7d / 30d sentiment index per ticker
5. Detect narrative shift: compare current 24h narrative embedding vs. 7d baseline in pgvector
6. Flag coordinated behavior: cluster post timing and vocabulary patterns using NetworkX
7. Generate plain-language summary of dominant narratives per ticker
8. Update Redis feature store; publish to `events:agent_output`; emit `events:alerts` for shift detections

| Component | Technology | Notes |
|---|---|---|
| News polling | NewsAPI Python client | Financial news aggregation (100 req/day free) |
| Reddit | PRAW 7.x | r/wallstreetbets and r/investing subreddits |
| Graph analysis | NetworkX 3.x | Coordinated behavior detection (Louvain communities) |
| Caching + events | Redis Streams + Hashes | Event consumption, feature store writes, alert Pub/Sub |
| NLP | spaCy 3.x | Entity extraction for ticker normalization |
| Vector store | pgvector | Narrative baseline embeddings |

> **Hardest engineering problem:** Coordinated inauthentic behavior detection cannot rely on LLM prompting alone — the signal is in the posting pattern graph, not the text. Solution: build a bipartite graph in NetworkX (users as nodes, posts as edges) and compute Louvain community detection. Clusters posting about the same ticker within a 2-hour window with vocabulary similarity >0.85 are flagged.

---

### Agent 3: Technical + Fundamental Fusion *(Anchor Agent — v4 Architecture)*

**Purpose:** Agent 3 is the system's primary per-ticker decision engine. Its job is to combine price/volume behavior, market regime, valuation, growth, business quality, balance-sheet health, relative strength, and earnings-related proxy signals into a single structured output: conviction score, dominant driver, recommended time horizon, bull thesis, bear thesis, and explainable feature breakdown.

The architecture centers on reasoning in orthogonal layers, not a flat list of indicators. Each layer answers a different question. The LLM only interprets what the data already knows — it does not construct features.

#### 3.1 Design Philosophy

Agent 3 reasons in four layers before reaching the LLM:

- **Layer A — Regime:** What kind of market and stock environment are we in? This layer gates everything else. The same RSI=72 is a momentum continuation signal inside a bull regime above the 200 EMA; it is an exhaustion warning in a bear regime below it.
- **Layer B — Technical state:** Is price behavior constructive or deteriorating? Minimal orthogonal set — trend, momentum, volume, structure. No redundant oscillators.
- **Layer C — Fundamental state:** Is the business cheap, growing, high-quality, and financially sound? Four buckets: valuation, growth, quality, financial health.
- **Layer D — Alpha context:** Is the stock outperforming its peers and the market? How has the market historically priced this stock's earnings? These capture institutional behavior signals directly.
- **Layer E — Synthesis (LLM):** Given the user's horizon, which layer dominates? The LLM writes the thesis; the data pipeline writes the math.

#### 3.2 Data Sources

| Need | Source | Free Tier |
|---|---|---|
| Historical OHLCV | yfinance | Free library / unofficial Yahoo wrapper |
| Real-time stream | Alpaca IEX WebSocket | Free live IEX stream on free plan |
| Fundamentals (primary) | Alpha Vantage | Free tier: 25 requests/day standard |
| Fundamentals (fallback) | yfinance | Common ratios and financial stat fields |
| SPY reference data | yfinance | Free; fetched alongside watchlist tickers |
| Earnings/filing timestamps | SEC EDGAR | Free; respect 10 req/sec limit |

**Practical API strategy:** For MVP — yfinance for OHLCV and SPY relative strength, Alpha Vantage for fundamentals (cached aggressively given 25/day limit), SEC EDGAR for lightweight event enrichment. Add Alpaca WebSocket only when reaching the streaming milestone.

#### 3.3 Feature Architecture

**Layer A — Regime Features**

These decide how to interpret everything in Layers B–D.

Stock trend regime:
- Price vs 200-day MA (above = bullish, below = bearish)
- 50-day MA vs 200-day MA (golden cross / death cross state)
- 50-day MA slope (positive = accelerating, negative = decelerating)
- 200-day MA slope (long-term trend direction)

Stock volatility regime:
- ATR / price (normalized volatility)
- 20-day realized volatility
- 60-day realized volatility
- Volatility ratio: short-vol / long-vol (expanding or contracting)

Market regime (SPY reference):
- SPY price vs SPY 200-day MA
- SPY 50/200 cross state
- VIX level proxy (via FRED or Agent 5 feed when available)

Output fields:
- `trend_regime`: bull / bear / sideways
- `vol_regime`: low / normal / high
- `regime_confidence`: 0–1

**Layer B — Technical Features (Minimal Orthogonal Set)**

Trend features:
- Price vs 20/50/200 MA
- MA slopes (20, 50, 200)
- Distance from 50-day and 200-day MA (%)
- 52-week high/low proximity
- 20-day breakout / breakdown level

Momentum features:
- RSI(14)
- MACD histogram
- 1-month rate of change
- 3-month rate of change

Volume features:
- On-Balance Volume (OBV)
- Volume / 20-day average volume (relative volume)
- Up-day volume concentration
- Down-day volume concentration

Risk / structure features:
- ATR (absolute and normalized)
- Daily range expansion / contraction
- Realized volatility percentile
- Gap frequency around event windows

**Indicator priority tiers:**

| Tier | Indicators | Build priority |
|---|---|---|
| T1 — Must have | Price vs 200 EMA, 50/200 regime, 50-day slope, RSI, MACD histogram, OBV, ATR, relative volume | Build first |
| T2 — High value | Rate of change (1m, 3m), MA slopes, breakout distance, realized vol percentile | Build second |
| T3 — Useful but secondary | Bollinger Bands, gap statistics, candlestick labels | Build last or omit |

> Note: Stochastic is dropped. RSI and MACD histogram already capture momentum. Adding Stochastic is redundant and increases LLM context noise.

**Layer C — Fundamental Features (Four Buckets)**

Valuation:
- P/E (trailing)
- Forward P/E if available
- EV/EBITDA
- Price / Sales
- Price / Free Cash Flow (FCF yield)

Growth:
- Revenue growth YoY
- Revenue growth QoQ
- EPS growth YoY
- EPS growth QoQ

Quality:
- Gross margin
- Operating margin
- Return on Equity (ROE)
- Return on Invested Capital (ROIC) if available
- Margin stability (standard deviation over 4 quarters)

Financial health:
- Debt / equity
- Net debt / EBITDA if available
- Current ratio
- Interest coverage proxy
- Cash balance trend

**Sector-relative normalization:** Every raw fundamental is converted to raw value, sector-relative percentile rank (0–100), and directional interpretation. Low P/E is only bullish if growth and margins are not collapsing. High P/E may be acceptable if revenue growth and ROIC are elite. The LLM prompt makes this explicit.

**Layer D — Alpha Context Features**

Relative strength vs SPY:
- 1-month return minus SPY 1-month return
- 3-month return minus SPY 3-month return
- 6-month return minus SPY 6-month return

Earnings reaction proxy (stored in PostgreSQL from historical price data):
- Last earnings gap % (open vs prior close on earnings day)
- 5-day post-earnings drift
- Average of last 4 earnings reactions
- Earnings consistency score (variance of reactions)

Volume-confirmed breakout / breakdown:
- Breakout above prior range with volume > 1.5x 20-day average
- Breakdown below prior range with elevated volume
- Failed breakout score

#### 3.4 Event Integration

**Consumes:**
- `events:prices` — produced by yfinance price poller (batch) or Alpaca → Kafka → Redis bridge (streaming)

**Produces:**
- `events:agent_output` with `agent_name=technical_fundamental`

**Writes to Redis feature store:**

| Key | TTL | Fields |
|---|---|---|
| `feat:{ticker}:technical` | 15 min | trend_score, momentum_score, volume_score, risk_score, regime_label, regime_confidence, relative_strength_1m/3m/6m |
| `feat:{ticker}:fundamental` | 24 hours | valuation_score, growth_score, quality_score, financial_health_score, sector_relative_summary |
| `feat:{ticker}:alpha` | 24 hours | earnings_reaction_score, breakout_confirmation_score, relative_strength_score |
| `feat:{ticker}:conviction` | 24 hours | conviction_score, dominant_driver, recommended_horizon, confidence, bull_summary, bear_summary |

#### 3.5 Pipeline Design

**Batch mode (default):**

1. Receive ticker trigger from `events:prices` or scheduler
2. Fetch latest OHLCV window from PostgreSQL or yfinance; fetch SPY data for regime and relative strength
3. Compute Layer A — regime features (trend regime, vol regime, market regime)
4. Compute Layer B — technical features (T1 first, T2 if time permits)
5. Fetch Layer C — fundamentals from Alpha Vantage (cached); fallback to yfinance
6. Normalize fundamentals against sector medians from PostgreSQL reference table
7. Compute Layer D — alpha context (relative strength, earnings reaction proxy, breakout confirmation)
8. Convert raw features into sub-scores: regime_score, trend_score, momentum_score, volume_score, valuation_score, growth_score, quality_score, financial_health_score, alpha_score
9. Apply deterministic pre-scorer with horizon-adjusted weights (see Section 3.6)
10. Detect conflicts across layers (e.g., strong trend but collapsing growth, cheap valuation but deteriorating margins)
11. Send structured score bundle + conflicts to GPT-4o for conflict resolution and thesis generation
12. Validate output against Pydantic schema
13. Write results to PostgreSQL (`agent_outputs`, `agent3_feature_snapshots`, `agent_episodes`); update Redis feature store; publish to `events:agent_output`

**Streaming mode (optional Kafka + PyFlink path):**

When Kafka pipeline is active, PyFlink computes short-horizon technical features and regime state in real-time using sliding windows (1m/5m/15m) and writes directly to the Redis feature store. Agent 3 in streaming mode reads precomputed features from Redis instead of recomputing, then merges with slower-moving fundamentals and alpha context before scoring.

#### 3.6 Deterministic Pre-Scorer

A horizon-weighted sub-score is computed before any LLM call. This makes the conviction score auditable, debuggable, and horizon-adjustable without changing the prompt.

**Base weights:**

| Layer | Weight |
|---|---|
| Regime | 15% |
| Technical (trend + momentum + volume) | 30% |
| Fundamentals (valuation + growth + quality + health) | 35% |
| Alpha context | 20% |

**Horizon adjustment:**

| Horizon | Regime | Technical | Fundamentals | Alpha |
|---|---|---|---|---|
| Short (days–weeks) | 20% | 45% | 15% | 20% |
| Medium (weeks–months) | 15% | 30% | 35% | 20% |
| Long (months–years) | 10% | 15% | 60% | 15% |

**Conflict detection rules:**

- Strong trend (technical score > 70) but collapsing growth (growth score < 30) → flag
- Cheap valuation (valuation score > 75) but deteriorating margins (quality score < 25) → flag
- Strong earnings reaction history (alpha score > 70) but weak balance sheet (financial health score < 30) → flag
- RSI overbought (>70) inside strong bull regime → note as momentum continuation, not reversal risk
- RSI overbought (>70) inside bear regime → flag as exhaustion warning

#### 3.7 LLM Role (Bounded and Explicit)

The LLM receives structured sub-scores and conflict list. It does not construct features. It only:
- Interprets conflicts between layers
- Determines which layer dominates given the stated horizon
- Writes bull thesis and bear thesis with specific sub-score citations
- Flags stale or missing data inputs explicitly

**Prompt contract — input:**

```
ticker: {ticker}
user_horizon: {short|medium|long}
regime: {trend_regime, vol_regime, regime_confidence}
pre_score: {weighted sub-scores by layer}
technical_summary: {top signals per bucket}
fundamental_summary: {top signals per bucket}
alpha_summary: {relative strength, earnings reaction, breakout}
conflicts: [{signal_a, signal_b, time_horizon_a, time_horizon_b}]
stale_inputs: [{source, age}]
```

**Prompt contract — required outputs:**

```
conviction_score: 0–100
confidence: 0–1
dominant_driver: trend | valuation | growth | quality | earnings | mixed
recommended_horizon: short | medium | long
bull_thesis: string with sub-score citations
bear_thesis: string with sub-score citations
key_conflicts_resolved: [string]
stale_inputs_flagged: [string]
```

**Prompt rules:**
- Prioritize regime before momentum labels
- Do not average contradictory signals blindly
- Treat short-horizon technical deterioration as timing risk, not full thesis invalidation
- Explicitly mention stale data if any source age exceeds freshness threshold

#### 3.8 Pydantic Output Schema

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
    regime: RegimeState
    technical: TechnicalScores
    fundamental: FundamentalScores
    alpha: AlphaScores
    pre_score: float                           # deterministic score before LLM
    conviction_score: float                    # LLM-adjusted final score
    confidence: float
    dominant_driver: str
    recommended_horizon: Literal["short", "medium", "long"]
    bull_thesis: str
    bear_thesis: str
    conflicts_resolved: list[str]
    stale_inputs: list[str]
    source_map: dict[str, str]
```

#### 3.9 PostgreSQL Tables (Agent 3 Specific)

| Table | Key Columns | Purpose |
|---|---|---|
| `price_bars` | ticker, date, open, high, low, close, volume | Raw OHLCV; source for all technical computation |
| `fundamental_snapshots` | ticker, date, source, field, value | Raw fundamental values before normalization |
| `sector_reference_metrics` | sector, field, median, percentile_25, percentile_75, date | Sector median reference for normalization |
| `agent3_feature_snapshots` | id, ticker, as_of, regime_json, technical_json, fundamental_json, alpha_json, score_json, data_freshness_json | Structured feature snapshot per run; enables ML training later without log reconstruction |
| `earnings_reactions` | ticker, earnings_date, gap_pct, drift_5d | Historical earnings gap and post-earnings drift for alpha context layer |
| `agent_outputs` | id, ticker, agent_name, output_json, created_at | Final Agent3Output per run |
| `agent_episodes` | episode_id, agent_name, ticker, inputs_snapshot, reasoning_chain, tools_called, output_snapshot, data_staleness, duration_ms, created_at | Episodic memory: full decision audit trail |

> **Why `agent3_feature_snapshots` matters:** Every run leaves behind a structured record of all features at decision time alongside the conviction score. Six months of runs produce a labeled dataset: `{features} → conviction_score → actual_30d_return`. That is the training data for a learned scoring model, obtained for free by logging correctly from day one.

#### 3.10 Freshness Policy

| Feature group | Refresh frequency |
|---|---|
| Intraday technical (streaming mode) | 1–15 minutes |
| Regime state | 15 minutes |
| Relative strength vs SPY | Hourly or daily |
| Fundamentals | Daily (cached aggressively; Alpha Vantage 25/day limit) |
| Sector medians | Daily or weekly |
| Earnings reaction proxy | After each earnings event + daily check |

#### 3.11 Error Handling and Fallbacks

| Failure | Response |
|---|---|
| Alpha Vantage rate-limited | Use cached fundamentals from PostgreSQL; fallback to yfinance fields; mark freshness warning in output |
| Alpaca stream unavailable | Fall back to yfinance poller; widen latency expectations; preserve same feature schema |
| Technical window too short | Produce partial technical output; apply confidence penalty; no hard failure |
| Sector medians missing | Use market-wide percentile fallback; mark normalization degraded in `stale_inputs` |
| SPY data unavailable | Skip relative strength; set `relative_strength_*` to null; mark in stale_inputs |

#### 3.12 Observability

Prometheus metrics to expose:

```
agent3_runs_total
agent3_failures_total{reason}
agent3_latency_seconds{stage}          # per pipeline stage
agent3_stale_inputs_total{source}
agent3_feature_missing_total{layer}
agent3_provider_calls_total{provider}
agent3_pre_score_histogram
agent3_conviction_drift_vs_prior_day   # score change day-over-day per ticker
```

Grafana dashboard additions:
- Per-ticker regime state timeline
- Feature completeness rate per layer
- Pre-score vs final conviction score divergence (measures LLM adjustment magnitude)
- Provider call rate vs free-tier limit (Alpha Vantage 25/day visual indicator)

#### 3.13 Milestone Plan (Agent 3 Only)

| Milestone | Deliverable |
|---|---|
| M3.1 | Raw OHLCV ingestion and storage; yfinance poller → `events:prices` → PostgreSQL |
| M3.2 | Layer A: regime features (trend regime, vol regime, market regime via SPY) |
| M3.3 | Layer B: T1 technical features (price vs MAs, RSI, MACD, OBV, ATR, relative volume) |
| M3.4 | Layer C: fundamental fetch + cache + four-bucket normalization |
| M3.5 | Layer D: relative strength vs SPY + earnings reaction proxy + breakout confirmation |
| M3.6 | Deterministic pre-scorer with horizon-adjusted weights |
| M3.7 | LLM conflict-resolution layer + Pydantic schema validation |
| M3.8 | Redis feature store writes (`feat:{ticker}:technical/fundamental/alpha/conviction`) + FastAPI endpoint |
| M3.9 | Optional: Alpaca WebSocket → Kafka → PyFlink real-time path |

> **Hardest engineering problem:** Signal conflict resolution across four orthogonal layers. Simply averaging a high trend score and a low growth score produces a meaningless middle number. The solution is the deterministic pre-scorer: it computes a horizon-weighted combined score that encodes the user's stated time preference before the LLM sees any data. The LLM then only needs to explain *why* the dominant layer should prevail — not *which* layer should prevail. This keeps the model's role bounded and the output auditable.

| Component | Technology | Notes |
|---|---|---|
| Orchestration | LangGraph 0.2.x | State machine, retry logic, parallel pipeline steps |
| LLM call | OpenAI GPT-4o | Conflict resolution + thesis generation only (1 call) |
| Technical computation | TA-Lib 0.4.x | T1/T2 indicators; C-backed performance |
| Stream processing | PyFlink (optional, with Kafka) | Real-time windowed regime + indicator computation |
| Fundamental data | Alpha Vantage (primary) + yfinance (fallback) | 4-bucket fundamentals; aggressive caching |
| Structured output | Pydantic v2 | Sub-model hierarchy with full type validation |
| Feature store | Redis Hashes | 4 keys per ticker; TTL-managed freshness |
| Episodic memory | Python decorator (~50 lines) | Snapshots inputs, captures chain-of-thought, logs to `agent_episodes` |

---

### Agent 4: SEC Filing Deep-Dive

**Purpose:** Perform forensic-level document analysis on SEC filings to surface what management buries in footnotes. Parses 10-K, 10-Q, 8-K, and DEF 14A proxy filings from SEC EDGAR, extracts risk factor language, footnote disclosures, accounting policy changes, and related-party transactions.

**Event Integration:**
- Consumes: `events:filings` — reuses stream from Agent 1 EDGAR poller; no new poller needed
- Produces: `events:agent_output` with `agent_name=sec_filings`
- Feature Store: writes to `feat:{ticker}:filings` with 90-day TTL
- Vector Store: embeds filing sections in pgvector with filing date and section metadata for YoY comparison

**Pipeline Steps:**
1. Triggered by `events:filings` stream when a new filing URL is detected
2. Resolve CIK from ticker using SEC EDGAR company search API
3. Fetch and download full text of target filing via EDGAR HTTPS
4. Parse sections using Unstructured.io for clean text extraction
5. Chunk document by SEC section (Item 1A Risk Factors, Item 7 MD&A, Notes to Financial Statements)
6. Embed all chunks and store in pgvector with filing date and section metadata
7. Retrieve prior period chunks for same sections; compute language drift using embedding cosine distance
8. Prompt LLM to identify: new risks added, risks removed, softened language, accounting policy changes
9. Score each finding by severity: critical / elevated / informational
10. Write red flag report to PostgreSQL; update Redis feature store; publish to `events:agent_output`

> **Hardest engineering problem:** A footnote that reads identically to last year is not anomalous; one where a single clause was softened from "will result in" to "may result in" is highly significant. Solution: store prior year footnote embeddings in pgvector and compute per-sentence drift. Sentences with drift >0.15 cosine distance are flagged as changed. The LLM then analyzes only the changed sentences in context, dramatically reducing noise.

---

### Agent 5: Portfolio Risk & Macro Monitor

**Purpose:** Quantify how much of your portfolio's P&L is driven by macro factors you may not have intended to take on. Monitors exposure to interest rates, USD index, oil, VIX, and credit spreads. Runs factor decomposition, executes stress tests, and generates daily risk briefings.

**Event Integration:**
- Consumes: `events:prices` (for position mark-to-market), scheduled daily via APScheduler
- Produces: `events:agent_output` with `agent_name=risk`; `events:alerts` for regime shift warnings
- Feature Store: writes to `feat:{ticker}:risk` with 24-hour TTL

**Pipeline Steps:**
1. Triggered daily post-market close (4:30 PM ET) via APScheduler, or on-demand
2. Load portfolio positions from PostgreSQL; fetch current and historical prices via yfinance
3. Fetch macro factor time series from FRED API: DGS10, DXY, DCOILWTICO, VIXCLS, IG OAS spread
4. Run OLS factor regression for each position over rolling 252-day window
5. Aggregate portfolio-level factor exposures as weighted sum of position betas
6. Compute stress test P&L for historical scenarios (2008 GFC, 2020 COVID, 2022 rate shock)
7. Detect correlation regime shifts: compare 30-day correlation matrix vs. 1-year baseline
8. Generate daily risk briefing with LLM; constrain to only narrate factors where |beta| > 0.3 and p-value < 0.05
9. Update Redis feature store; publish to `events:agent_output`; emit `events:alerts` if regime shift detected

> **Hardest engineering problem:** Factor decomposition produces the math correctly but the LLM-generated rationale often reverses causality. Solution: pass the regression coefficients and confidence intervals as structured JSON and constrain the prompt to only describe statistically significant relationships. The LLM is instructed to flag insignificant factors explicitly rather than narrating them.

---

### Agent 6: Insider & Institutional Flow Tracker

**Purpose:** Surface the ownership activity of insiders and large institutions before it becomes obvious in price action. Monitors SEC Form 4 and 13F filings daily, detects unusual insider buying clusters, smart money accumulation patterns, and changes in short interest.

**Event Integration:**
- Consumes: `events:insider` (populated by Form 4 RSS poller)
- Produces: `events:agent_output` with `agent_name=insider`; `events:alerts` for cluster buy signals
- Feature Store: writes to `feat:{ticker}:insider` with 7-day TTL

**Pipeline Steps:**
1. Triggered by `events:insider` stream as new Form 4 filings are detected
2. Parse Form 4 XML: extract filer, relationship, transaction type, shares, price, date
3. Resolve related insiders using entity resolution: rapidfuzz name matching + shared addresses (0.85 threshold)
4. Build insider transaction graph in PostgreSQL; detect cluster buys within 10 trading days
5. Fetch 13F quarterly holdings and compute Q-o-Q position changes per institution
6. Score institutional accumulation: new position, add >20%, or position >5% of float
7. Fetch FINRA short interest data biweekly; compute short interest ratio change
8. Generate alerts and write to PostgreSQL; update Redis feature store; publish to `events:agent_output`

> **Hardest engineering problem:** Entity resolution — two purchases may be from "John Smith" and "J. Smith Jr." — the same person filing under different names. Solution: build a name similarity graph using rapidfuzz with a 0.85 threshold, cross-referenced against shared mailing addresses in Form 4 XML. Confirmed matches are merged into canonical insider nodes before clustering runs.

---

### Agent 7: Analyst Estimate Revision Tracker

**Purpose:** Estimate revisions are one of the most reliable leading indicators of stock price momentum. This agent tracks Wall Street EPS and revenue estimate revisions daily, detects revision momentum, identifies outlier estimates, and flags tickers with unusual consensus drift.

**Event Integration:**
- Consumes: `events:estimates` (populated by daily Alpha Vantage poller)
- Produces: `events:agent_output` with `agent_name=estimates`; `events:alerts` for drift alerts
- Feature Store: writes to `feat:{ticker}:estimates` with 24-hour TTL

**Pipeline Steps:**
1. Triggered by `events:estimates` stream as new estimate data is polled
2. Store estimates time series in PostgreSQL: analyst count, mean EPS estimate, std dev, date
3. Compute 30-day revision momentum: `(current mean - 30d ago mean) / |30d ago mean|`
4. Compute estimate dispersion: standard deviation across analysts as % of mean
5. Flag outlier estimates: any single estimate >2 standard deviations from consensus
6. Detect consensus drift: 3+ consecutive daily revisions all in same direction
7. Score outlier predictiveness using trained logistic regression model
8. Update Redis feature store; publish to `events:agent_output`; emit `events:alerts` for drift signals

> **Hardest engineering problem:** Predicting which outlier estimates are predictive of future consensus movement requires a time-series model. Solution: store 90 days of estimate distributions in PostgreSQL. Train a logistic regression on historical data — features = outlier direction + dispersion delta, label = "consensus moved toward outlier within 30 days."

---

## 6. Shared Memory Layer

The shared memory layer is consolidated to two stores: PostgreSQL with pgvector and Redis. This eliminates ChromaDB and Weaviate as separate dependencies while maintaining all functionality.

| Store | Technology | What Lives Here | Access Pattern |
|---|---|---|---|
| Relational + Vector DB | PostgreSQL 16 + pgvector | Agent outputs (structured JSON), portfolio holdings, time series (tone scores, estimate history, factor betas), scenario reference data, Agent 3 feature snapshots, vector embeddings (transcript chunks, filing sections, narrative baselines) | Read/write by all agents; primary source of truth; semantic similarity search via pgvector |
| Cache + Event Bus + Feature Store | Redis 7 | Real-time feature store (latest signal per ticker), event streams (inter-agent communication), alert queue, dedup state, rate limit counters, synthesizer accuracy tracking | Sub-ms reads for feature retrieval; stream consumption with consumer groups; pub/sub for real-time alerts |

> **Why pgvector replaces ChromaDB:** pgvector runs as a PostgreSQL extension inside the database you already have. Semantic search queries become standard SQL: `SELECT * FROM transcript_chunks ORDER BY embedding <=> query_vector LIMIT 10`. For a system with fewer than 1M vectors, pgvector performance is equivalent to ChromaDB with zero additional infrastructure.

### PostgreSQL Schema (Core Tables)

| Table | Key Columns | Purpose |
|---|---|---|
| `agent_outputs` | id, ticker, agent_name, output_json, created_at | All agent outputs as structured JSON |
| `agent3_feature_snapshots` | id, ticker, as_of, regime_json, technical_json, fundamental_json, alpha_json, score_json, data_freshness_json | Agent 3 structured feature history; enables ML training |
| `price_bars` | ticker, date, ohlcv, volume | Raw OHLCV for technical computation |
| `fundamental_snapshots` | ticker, date, source, field, value | Raw fundamentals before normalization |
| `sector_reference_metrics` | sector, field, median, percentile_25, percentile_75, date | Sector normalization reference |
| `earnings_reactions` | ticker, earnings_date, gap_pct, drift_5d | Historical earnings gaps for alpha context |
| `transcript_chunks` | id, ticker, quarter, speaker, chunk_text, embedding vector(1536) | Earnings transcript embeddings (pgvector) |
| `filing_sections` | id, ticker, filing_type, period, section, chunk_text, embedding vector(1536) | SEC filing section embeddings (pgvector) |
| `narrative_baselines` | id, ticker, window, narrative_text, embedding vector(1536) | News narrative baseline embeddings |
| `tone_scores` | id, ticker, quarter, section, score, created_at | Per-section tone scores across quarters |
| `estimate_history` | id, ticker, date, eps_mean, eps_std, analyst_count | Daily estimate snapshots for momentum |
| `factor_betas` | id, portfolio_id, ticker, factor, beta, p_value, window_days, date | Factor regression results |
| `insider_transactions` | id, ticker, insider_canonical, role, tx_type, shares, price, date | Resolved insider transactions |
| `red_flags` | id, ticker, filing_type, period, section, severity, description, source_url | SEC filing red flags |
| `portfolio_positions` | id, portfolio_id, ticker, weight, cost_basis, updated_at | User portfolio holdings |
| `conviction_history` | id, ticker, score, agent_weights_json, created_at, outcome_30d, outcome_60d | Synthesizer predictions + tracked outcomes for self-calibration |
| `agent_episodes` | episode_id UUID, agent_name, ticker, inputs_snapshot JSONB, reasoning_chain JSONB, tools_called JSONB, output_snapshot JSONB, data_staleness JSONB, duration_ms, created_at | Episodic memory: full decision audit trail per agent run |

---

## 7. Self-Calibrating Conviction Synthesizer

The conviction synthesizer is the master agent that consumes outputs from all 7 specialists and produces the final investment brief. It is upgraded with a self-calibrating feedback loop that tracks prediction accuracy and adjusts agent weights dynamically using Thompson sampling.

### Synthesis Algorithm

1. **Load signals:** Retrieve latest agent output for target ticker from Redis feature store (fast path) with PostgreSQL fallback for stale or missing data
2. **Check freshness:** Flag any agent output older than configured staleness threshold (default: 1h for sentiment, 24h for estimates, 90d for filings)
3. **Normalize:** Scale all scores to 0–100 with directional sign (bearish = low, bullish = high)
4. **Apply dynamic weights:** Use Thompson sampling bandit weights. Each agent has a Beta(alpha, beta) distribution updated by prediction outcomes.
5. **Detect conflicts:** Any two agents with scores >40 points apart are logged as conflicts
6. **LLM resolution:** Pass conflict list + all agent summaries to GPT-4o with chain-of-thought prompt
7. **Compute final score:** Weighted average after LLM-adjusted conflict resolution
8. **Generate brief:** Bull thesis, bear thesis, key risks, suggested position sizing guidance, confidence interval
9. **Record prediction:** Write to `conviction_history` with timestamp; scheduler checks outcomes at 30/60/90 days and updates bandit weights

### Self-Calibration Feedback Loop

| Component | Implementation | Frequency |
|---|---|---|
| Prediction logging | Every conviction score written to `conviction_history` with ticker, score, weights, timestamp | Per synthesis run |
| Outcome tracking | APScheduler job fetches price at T+30d, T+60d, T+90d; computes actual return; writes to outcome columns | Daily |
| Weight update | Thompson sampling: correct predictions increment Beta(alpha); incorrect increment Beta(beta) | After each outcome observation |
| Weight floor | No agent weight drops below 5% to prevent catastrophic forgetting | Enforced at synthesis time |
| Accuracy dashboard | Streamlit page showing per-agent accuracy, weight evolution, and synthesizer Brier score | Real-time in dashboard |

> **Why Thompson sampling instead of static weights?** Static weights are a guess that never improves. Thompson sampling is a Bayesian bandit algorithm: each agent's weight is drawn from a Beta distribution that gets sharper as more outcomes are observed. Agents that predict well get higher weights naturally; agents that predict poorly get lower weights. The algorithm maintains exploration — even a temporarily underperforming agent gets occasional higher weight to test if conditions have changed. Implementation: two floats (alpha, beta) per agent stored in Redis hash `synth:accuracy:{horizon}`.

---

## 8. Episodic Memory & Decision Audit

Every agent decision is logged with its full reasoning chain — what inputs it saw, what tools it called, what it concluded and why. Without it, the self-calibrating synthesizer knows a prediction was wrong but cannot diagnose why. Episodic memory closes this diagnostic gap.

### What Gets Logged

| Field | Content | Example |
|---|---|---|
| `episode_id` | UUID primary key | a1b2c3d4-... |
| `agent_name` | Which agent produced this episode | "technical_fundamental", "synthesizer" |
| `ticker` | Target instrument | "AAPL" |
| `inputs_snapshot` | JSON snapshot of all inputs at decision time | `{"regime": "bull", "rsi": 68, "growth_score": 74, "relative_strength_1m": 0.04}` |
| `reasoning_chain` | Ordered reasoning steps | `["Bull regime confirmed (price 14% above 200 EMA)", "Growth score 74 > sector median", "Conflict: RSI 72 overbought vs strong regime → momentum continuation"]` |
| `tools_called` | External APIs and LLM calls with latencies | `[{"tool": "yfinance", "latency_ms": 320}, {"tool": "gpt-4o", "latency_ms": 1140}]` |
| `output_snapshot` | Full structured output | `{"conviction_score": 76, "dominant_driver": "growth", "horizon": "medium", ...}` |
| `data_staleness` | Age of each input at decision time | `{"fundamentals": "6h", "regime": "8min", "alpha": "2h"}` |
| `created_at` | Timestamp of the episode | 2026-04-04T09:31:00Z |

### Implementation

Episodic memory is implemented as a Python decorator applied to each agent's main run function. The decorator automatically snapshots the Redis feature store values the agent reads, captures the LLM chain-of-thought via LangChain callbacks, records tool call latencies, and writes the complete episode to PostgreSQL on completion. Adding episodic memory to an agent is a one-line change — roughly 50 lines of decorator code total.

**Retention policy:** Episodes are retained for 180 days by default. A pg_cron job runs weekly to prune episodes older than the retention window. Synthesizer episodes are retained for 1 year.

> **v4.0 Stretch Goal — Long-Term Agent Memory:** A future iteration could add long-term memory where agents retrieve past episodes via pgvector semantic search at the start of each run to inform current decisions. This is captured as a design direction for v5.0 rather than a v4.0 deliverable, to avoid scope creep.

---

## 9. Project Milestones

The system is built incrementally across 5 phases. The discipline in v4.0: **deploy first, expand second.** A fully monitored, production-grade single-agent system (Agent 3 + Kafka + PyFlink + K3s + Grafana) is established before any additional agents are added.

**Total estimated duration:** ~42 weeks part-time (~15 hours/week)

---

### Phase 1 — Foundation (Weeks 1–3)

#### M1 — Project Scaffold + Infrastructure (2 weeks)

**Deliverable:** `docker compose up` brings up all services. Redis Streams roundtrip test passes. pgvector extension active. Episodic decorator logs a dummy episode.

Tasks:
- Docker Compose: PostgreSQL + pgvector, Redis 7, FastAPI skeleton, Streamlit skeleton
- Run Alembic migrations — create all tables including `agent3_feature_snapshots` and `earnings_reactions`
- Redis Streams event bus client library: producer + consumer group wrapper with ack/retry
- Redis feature store client: read/write helpers with TTL per-key-pattern
- Episodic memory decorator (~50 lines) — attach to every agent run function
- `.env.example`, secrets management, logging setup, Pytest scaffolding

**Technologies:** PostgreSQL 16 + pgvector, Redis 7, FastAPI, Alembic, Pydantic v2, Docker Compose

---

#### M2 — Orchestrator + Watchlist API (1 week)

**Deliverable:** `POST /analyze/AAPL` triggers orchestrator and returns an empty signal bundle. Staleness check logs correctly.

Tasks:
- LangGraph master orchestrator: routes ticker queries, fans out to agents, collects results
- FastAPI routes: `GET /health`, `POST /analyze/{ticker}`, `GET /signals/{ticker}`, `POST /watchlist`
- Watchlist stored in PostgreSQL; orchestrator iterates watchlist on-demand or on schedule
- Staleness checker: reads feature store TTLs, flags agents whose last output is stale

**Technologies:** LangGraph 0.2.x, FastAPI, httpx

---

### Phase 2 — Anchor Agent: Technical + Fundamental Fusion v4 (Weeks 4–12)

#### M3 — OHLCV Ingest + Regime Layer (M3.1 + M3.2) (1.5 weeks)

**Deliverable:** OHLCV stored in PostgreSQL, `events:prices` stream populating. Regime labels computed for all watchlist tickers. `feat:{ticker}:technical.regime_label` populated in Redis.

Tasks:
- Celery cron poller: fetches OHLCV from yfinance + SPY for all watchlist tickers every 15 min
- Publishes to `events:prices` stream; stores raw bars in `price_bars` PostgreSQL table
- Layer A: compute trend regime (price vs 200 MA, 50/200 cross, MA slopes), vol regime (ATR/price, realized vol ratios), market regime (SPY reference)
- Output `trend_regime`, `vol_regime`, `market_regime`, `regime_confidence` fields
- Write regime state to `feat:{ticker}:technical` Redis hash

**Technologies:** yfinance 0.2.x, Celery, Redis Streams, pandas, TA-Lib

---

#### M4 — Technical Features T1 + T2 (M3.3) (1 week)

**Deliverable:** Full T1 + T2 technical feature set computed per price event. `feat:{ticker}:technical` updated with all sub-scores. Indicator classifications correct vs. manual spot-check.

Tasks:
- Layer B T1: price vs 20/50/200 MA, MA slopes, RSI, MACD histogram, OBV, ATR, relative volume
- Layer B T2: 1m/3m rate of change, breakout distance, realized vol percentile
- Classify each feature: bullish / bearish / neutral with strength (0–1)
- Compute `trend_score`, `momentum_score`, `volume_score`, `risk_score` sub-scores
- Unit tests: RSI overbought flag at >70 correct; regime-adjusted interpretation logged

**Technologies:** TA-Lib 0.4.x, pandas, Redis Streams

---

#### M5 — Fundamental Data + Four-Bucket Normalization (M3.4) (1.5 weeks)

**Deliverable:** All four fundamental buckets computed daily. `feat:{ticker}:fundamental` populated. Sector-relative percentile ranks sensible vs. manual benchmark.

Tasks:
- Alpha Vantage poller (Celery cron, daily): fetch valuation, growth, quality, and health fields
- yfinance fallback for fields Alpha Vantage misses or rate-limits
- Build `sector_reference_metrics` table in PostgreSQL — seed with sector medians
- Normalize each metric: raw value + sector-relative percentile rank (0–100)
- Compute `valuation_score`, `growth_score`, `quality_score`, `financial_health_score` sub-scores
- Store raw values in `fundamental_snapshots` table; write normalized scores to Redis

**Technologies:** Alpha Vantage, yfinance, pandas, Pydantic v2

---

#### M6 — Alpha Context Layer (M3.5) (1 week)

**Deliverable:** Relative strength vs SPY, earnings reaction proxy, and breakout confirmation computed. `feat:{ticker}:alpha` populated in Redis.

Tasks:
- Compute 1m/3m/6m returns vs SPY 1m/3m/6m returns (relative strength)
- Populate `earnings_reactions` table: backfill last 4 earnings gaps and 5-day post-earnings drift from historical OHLCV
- Daily check: detect new earnings events and update `earnings_reactions`
- Compute earnings reaction score (mean + consistency), breakout confirmation score (volume-weighted)
- Write `feat:{ticker}:alpha` Redis hash

**Technologies:** yfinance, pandas, PostgreSQL

---

#### M7 — Deterministic Pre-Scorer + LLM Conflict Resolution (M3.6 + M3.7) (1.5 weeks)

**Deliverable:** `POST /analyze/AAPL` returns full conviction score with deterministic pre-score, LLM thesis, and validated Pydantic output. Episode logged to `agent_episodes`. Conflict pairs visible in `reasoning_chain`.

Tasks:
- Implement horizon-adjusted deterministic pre-scorer (regime 15%, technical 30%, fundamental 35%, alpha 20%; horizon-shifted weights)
- Implement conflict detection rules across all four layers
- LangChain chain: pass structured sub-scores + conflicts to GPT-4o with bounded prompt contract
- Validate output against `Agent3Output` Pydantic schema
- Write `agent3_feature_snapshots` row on every run
- Episodic memory decorator: captures `inputs_snapshot`, `reasoning_chain`, `tools_called`

**Technologies:** LangChain, OpenAI GPT-4o, Pydantic v2, LangGraph

---

#### M8 — Alpaca WebSocket → Kafka Ingest (1 week)

**Deliverable:** Real-time trades flowing into Kafka. `redis-cli XLEN events:prices` grows in real-time during market hours. Fallback to yfinance verified by stopping Kafka.

Tasks:
- Add `docker-compose.kafka.yml` overlay: single Kafka broker (KRaft mode, no ZooKeeper)
- Python asyncio producer: subscribes to Alpaca free-tier WebSocket for watchlist tickers
- Publishes raw trade events to Kafka topic `prices.raw` with ticker as partition key
- Kafka consumer bridge: reads `prices.raw` → publishes to Redis `events:prices` stream
- Graceful fallback: yfinance poller from M3 keeps `events:prices` alive when Kafka is down

**Technologies:** Apache Kafka (KRaft), Alpaca WebSocket, asyncio, confluent-kafka-python

---

#### M9 — PyFlink Real-Time Feature Computation (2 weeks)

**Deliverable:** `feat:{ticker}:technical` updates in real-time during market hours including regime state. RSI and regime values match yfinance batch within 0.5 pts. Checkpoint recovery verified.

Tasks:
- Add Flink session cluster to Docker Compose: one JobManager + one TaskManager
- PyFlink DataStream job: consumes `prices.raw` Kafka topic with event-time watermarks
- Sliding window assigners: 1m, 5m, 15m granularities for OHLCV aggregation
- PyFlink UDFs: TA-Lib T1 indicators + regime feature computation per window
- Flink sink: writes regime state and technical features to `feat:{ticker}:technical` Redis hash
- RocksDB state backend + exactly-once checkpointing every 30s
- Agent 3 updated: reads from Redis feature store instead of recomputing when Kafka pipeline is active

**Technologies:** Apache Flink 1.19, PyFlink, TA-Lib UDFs, RocksDB, event-time watermarks

---

### Phase 3 — End-to-End Deployment + Monitoring (Weeks 13–19)

#### M10 — Streamlit Dashboard (Single Agent) (1 week)

**Deliverable:** Full working UI for Agent 3. Can search any ticker, see layered conviction breakdown, drill into episodes, inspect regime state.

Tasks:
- Per-ticker signal page: conviction score, regime badge, layer sub-score grid (technical / fundamental / alpha), dominant driver, horizon
- Bull/bear thesis display with sub-score citations from Agent3Output
- Episode explorer: select any run, inspect `reasoning_chain`, `inputs_snapshot`, `data_staleness`
- Watchlist management: add/remove tickers, trigger on-demand analysis
- Real-time feature store freshness indicators per layer (green/yellow/red per TTL remaining)
- Pre-score vs final conviction divergence display (shows LLM adjustment magnitude)

**Technologies:** Streamlit, FastAPI, Redis

---

#### M11 — K3s Server Setup + Stateful Services (1 week)

**Deliverable:** All stateful services running on K3s. Data survives pod restarts. `kubectl get pods` shows all Running.

Tasks:
- Ubuntu 24.04 headless on spare laptop; SSH key auth; static IP or DHCP reservation
- K3s install: `curl -sfL https://get.k3s.io | sh` — single command; kubectl from dev machine
- Deploy PostgreSQL + pgvector via Helm (bitnami/postgresql) with PVC — run Alembic migrations
- Deploy Redis via Helm (bitnami/redis) with persistence + maxmemory policy
- Deploy Kafka via Helm (bitnami/kafka) with PVC for log segments
- Liveness probes: `pg_isready`, `redis-cli ping`, `kafka-broker-api-versions`
- Data persistence test: delete each pod, verify data survives PVC re-attach

**Server requirements:** 8 GB RAM (16 GB recommended), 128 GB SSD, Ubuntu 22.04 or 24.04 LTS, Ethernet

**Technologies:** K3s, Helm 3, PersistentVolumeClaim, bitnami charts

---

#### M12 — App Deployments + Ingress + Rolling Updates (1 week)

**Deliverable:** Dashboard loads at `invest.local` from any LAN device. Zero-downtime deploy verified. Rollback with `kubectl rollout undo` works.

Tasks:
- Multi-stage Dockerfiles: FastAPI, Streamlit, Celery worker/beat, PyFlink job
- Local registry on K3s node; Makefile: `make build && make push`
- K8s Deployments: FastAPI (2 replicas), Streamlit (1), Celery worker (2), Celery beat (1), PyFlink job
- ConfigMaps for polling intervals, staleness thresholds, horizon weights; Secrets for API keys
- Traefik Ingress: `invest.local/api` → FastAPI, `invest.local/dashboard` → Streamlit
- RollingUpdate strategy + HPA for Celery workers (1–4 replicas at 70% CPU)
- `deploy.sh`: build → push → apply → rollout status in one command

**Technologies:** K3s Traefik, HPA, RollingUpdate, Helm

---

#### M13 — Prometheus + Grafana Monitoring (1 week)

**Deliverable:** Full observability on single-agent system. End-to-end pipeline verified: Alpaca tick → Kafka → Flink → Redis → Agent 3 → FastAPI → Streamlit.

Tasks:
- Deploy `kube-prometheus-stack` via Helm; Grafana ingress at `invest.local/grafana`
- FastAPI: add `/metrics` endpoint (`prometheus-fastapi-instrumentator`)
- Agent 3 custom metrics: all `agent3_*` Prometheus counters from Section 3.12
- Grafana dashboards: pod health, agent processing latency, API request rate + errors, Redis feature store hit rate per key, Kafka consumer lag, Alpha Vantage call rate vs 25/day limit
- Alerts: pod crash loop, PostgreSQL disk >80%, Redis memory >90%, agent latency >5s, Kafka lag >1000, Alpha Vantage calls approaching daily limit
- Flink dashboard exposed via NodePort: verify checkpoint state and job throughput
- Operational runbook: how to restart stateful services, check consumer lag, debug stale feature store

**Technologies:** Prometheus, Grafana, kube-prometheus-stack, Flink dashboard

---

### Phase 4 — Additional Agents (Weeks 20–35)

#### M14 — Earnings Call Analyst — Agent 1 (3 weeks)

**Deliverable:** New filing triggers agent within seconds. Tone drift delta visible in episode `reasoning_chain`. Bull/bear memo appears in dashboard.

Tasks:
- EDGAR poller (Celery cron): polls for new 10-Q/10-K/8-K filings, publishes to `events:filings`
- Agent consumes `events:filings`, fetches transcript, chunks into 1000-token segments (100-token overlap)
- Embed chunks → store in pgvector `transcript_chunks` table with quarter + speaker metadata
- GPT-4o function calling: extract EPS, revenue, gross margin, guidance with Pydantic schema
- Tone scoring per section; cosine drift vs. prior 4 quarters stored in `tone_scores` table
- Bull/bear memo generation with source citations; `feat:{ticker}:earnings` with 90-day TTL

**Technologies:** SEC EDGAR, pgvector, GPT-4o function calling, LangGraph

---

#### M15 — SEC Filing Deep-Dive — Agent 4 (3 weeks)

**Deliverable:** Red flag report generated for any ticker with recent 10-K. Softened-language detections visible per sentence in dashboard. Reuses EDGAR poller from M14 — no new infrastructure.

Tasks:
- Reuses `events:filings` stream from M14 — no new poller needed
- Unstructured.io: parse 10-K/10-Q sections (Item 1A, Item 7, Notes to Financial Statements)
- Embed sections → pgvector `filing_sections` table with period + section metadata
- Per-sentence cosine drift vs. prior year embeddings: flag sentences with drift >0.15
- LLM analysis of changed sentences only: new risks, softened language, accounting changes
- Red flag severity scoring (critical/elevated/informational); `feat:{ticker}:filings` with 90-day TTL

**Technologies:** Unstructured.io, pgvector, SEC EDGAR, per-sentence embedding drift

---

#### M16 — News & Sentiment Engine — Agent 2 (3 weeks)

**Deliverable:** Sentiment scores updating hourly. Coordinated behavior clusters visible in dashboard. Narrative shift alerts fire within minutes of a major news event.

Tasks:
- NewsAPI + PRAW pollers → `events:news` and `events:social` streams
- Dedup by URL hash; entity extraction with spaCy for ticker normalization
- Sentiment scoring: -1 to 1 per article; rolling 24h/7d/30d index per ticker
- Narrative shift: compare 24h embedding vs. 7d baseline in pgvector
- Coordinated behavior: bipartite user-post graph in NetworkX, Louvain community detection (vocab sim >0.85 in 2h window)
- Emit `events:alerts` for narrative shift; `feat:{ticker}:sentiment` with 1h TTL

**Technologies:** NewsAPI, PRAW, spaCy, NetworkX, pgvector

---

#### M17 — Insider Tracker + Estimate Revision — Agents 6 & 7 (3 weeks)

**Deliverable:** Cluster insider buys visible in dashboard within hours of Form 4 filing. Estimate drift alerts fire on 3+ consecutive same-direction revisions.

Tasks:
- **Insider:** Form 4 RSS poller → `events:insider`; parse XML (filer, shares, price, role)
- **Insider:** Entity resolution via rapidfuzz (0.85 threshold) + shared address cross-ref
- **Insider:** Cluster buy detection within 10 trading days; 13F Q-o-Q changes; FINRA short interest
- **Estimates:** Alpha Vantage daily poller → `events:estimates`; store time series in `estimate_history`
- **Estimates:** 30-day revision momentum; outlier detection at >2 std devs; logistic regression for outlier predictiveness
- `feat:{ticker}:insider` (7-day TTL) + `feat:{ticker}:estimates` (24h TTL)

**Technologies:** SEC EDGAR (Form 4), rapidfuzz, Alpha Vantage, scikit-learn

---

#### M18 — Portfolio Risk & Macro Monitor — Agent 5 (2 weeks)

**Deliverable:** Daily risk briefing generated post-market. Portfolio factor exposures visible in dashboard. Regime shift alerts tested against 2022 rate shock historical data.

Tasks:
- FRED API poller (daily): DGS10, DXY, DCOILWTICO, VIXCLS, IG OAS credit spread
- OLS factor regression per position over rolling 252-day window; portfolio-level factor exposure
- Stress tests: 2008 GFC, 2020 COVID, 2022 rate shock scenario P&L
- Correlation regime shift: 30-day vs. 1-year correlation matrix comparison
- Daily risk briefing via LLM; only narrate factors where |beta| > 0.3 and p-value < 0.05
- APScheduler 4:30 PM ET trigger; `feat:{ticker}:risk` (24h TTL); `events:alerts` on regime shift

**Technologies:** FRED API, statsmodels OLS, APScheduler, pandas

---

### Phase 5 — Conviction Synthesizer + Full System (Weeks 36–42)

#### M19 — Self-Calibrating Conviction Synthesizer (2 weeks)

**Deliverable:** Full 7-agent investment brief generated per ticker. Prediction logged. Weight evolution visible in Grafana over time.

Tasks:
- Load all 7 agent signals from Redis feature store (PostgreSQL fallback for stale data)
- Thompson sampling weights: Beta(alpha, beta) per agent stored in `synth:accuracy:{horizon}`
- Conflict detection (any two agents >40 pts apart) → GPT-4o chain-of-thought resolution
- Final conviction score: weighted avg post-conflict-resolution; full investment brief with sizing guidance
- Write to `conviction_history` with `agent_weights_json`; APScheduler checks T+30/60/90d outcomes
- Outcome tracking updates Beta distributions; weight floor 5% per agent (no catastrophic forgetting)

**Technologies:** LangGraph, Thompson sampling, GPT-4o, APScheduler

---

#### M20 — Full Dashboard + Production Hardening (2 weeks)

**Deliverable:** Full system running on K3s. All 7 agents feeding synthesizer. Self-calibration loop active. Grafana shows all agent health. System is portfolio-ready.

Tasks:
- Full Streamlit dashboard: per-ticker brief with Agent 3 layer breakdown, all-agent signal grid, alert feed, portfolio overview
- Self-calibration page: per-agent accuracy, weight evolution chart, synthesizer Brier score
- Episode explorer: any conviction → drill into each agent's reasoning_chain + input staleness + Agent 3 pre-score vs final divergence
- Rate limit management for all APIs; exponential backoff + dead letter queue to Redis
- pg_cron job: prune `agent_episodes` older than 180 days (synthesizer episodes: 1 year); prune `agent3_feature_snapshots` older than 1 year (keep for ML)
- Final Grafana dashboards updated for all 7 agents + Agent 3 layer metrics; operational runbook finalized

**Technologies:** Streamlit, pg_cron, Prometheus, Grafana

---

### Milestone Summary

| Phase | Milestones | Duration | Deliverable |
|---|---|---|---|
| 1 — Foundation | M1–M2 | 3 weeks | Infra running, orchestrator + API live |
| 2 — Anchor Agent + Streaming | M3–M9 | 9 weeks | Agent 3 v4 + Kafka + PyFlink E2E on Docker |
| 3 — Deploy + Monitor | M10–M13 | 4 weeks | Agent 3 fully deployed + monitored on K3s |
| 4 — Additional Agents | M14–M18 | 14 weeks | All 7 agents running locally + deployed |
| 5 — Synthesis + Full System | M19–M20 | 4 weeks | Full platform with self-calibrating synthesizer |
| **Total** | **20 milestones** | **~42 weeks** | **Production-ready 7-agent investment platform** |

> **Building M1–M13 alone (foundation + full Agent 3 v4 + Kafka/Flink + K3s deployment + Grafana) produces a genuinely impressive, fully deployed portfolio project in approximately 16 weeks.** The regime-aware architecture, four-layer feature pipeline, deterministic pre-scorer, and `agent3_feature_snapshots` ML seed table are all in place. Every subsequent agent slots into already-working infrastructure.

---

## 10. Environment Setup & API Costs

All components run via Docker Compose locally. The only paid dependency is the OpenAI API key. All data APIs have usable free tiers for development and personal use.

### Required API Keys

| Service | Key Required | Free Tier | Cost at Scale |
|---|---|---|---|
| OpenAI | `OPENAI_API_KEY` | None (pay per use) | ~$20–50/month for active use |
| Alpha Vantage | `ALPHAVANTAGE_API_KEY` | 25 req/day (standard) | $50/month for 75 req/min |
| NewsAPI | `NEWSAPI_KEY` | 100 req/day, 1 month history | $449/month for production |
| FRED API | `FRED_API_KEY` | Free, 120 req/min | Always free |
| Reddit (PRAW) | `REDDIT_CLIENT_ID` + `SECRET` | Free OAuth | Always free |
| SEC EDGAR | None required | Unlimited (10 req/sec limit) | Always free |
| Alpaca (optional) | `ALPACA_API_KEY` | Free paper trading account | Free for IEX market data WebSocket |

> **Alpha Vantage 25 req/day strategy for Agent 3:** With 4 fundamental buckets across potentially 20 watchlist tickers, 25 requests/day gets tight. Mitigate by: caching all fundamentals in `fundamental_snapshots` table and only re-fetching when TTL expires (daily), prioritizing T1 fundamental fields (P/E, revenue growth, gross margin) over T3 fields, and using yfinance as a fallback for fields Alpha Vantage misses or rate-limits. Fundamental snapshots should be refreshed one ticker at a time across the day, not all at once.

### Docker Compose Services

| Service | Image | Purpose | Ports |
|---|---|---|---|
| `postgres` | pgvector/pgvector:pg16 | Relational DB + vector search | 5432 |
| `redis` | redis:7-alpine | Event bus (Streams) + feature store + cache | 6379 |
| `fastapi` | Custom (Python 3.12) | REST API server | 8000 |
| `streamlit` | Custom (Python 3.12) | Interactive dashboard | 8501 |
| `celery-worker` | Custom (Python 3.12) | Cron pollers (EDGAR, NewsAPI, Reddit, Alpha Vantage, FRED, yfinance) | N/A |
| `celery-beat` | Custom (Python 3.12) | Cron scheduler for pollers | N/A |
| `kafka` (optional) | confluentinc/cp-kafka | Message bus for real-time price pipeline | 9092 |
| `flink` (optional) | apache/flink:1.19-java11 + PyFlink | Flink session cluster for real-time regime + technical feature computation | N/A |

### Project Structure

```
investment_assistant/
├── agents/
│   ├── agent3/                  # Technical + Fundamental Fusion (v4)
│   │   ├── regime.py            # Layer A: regime features
│   │   ├── technical.py         # Layer B: T1/T2 indicators
│   │   ├── fundamental.py       # Layer C: four-bucket fundamentals
│   │   ├── alpha.py             # Layer D: relative strength + earnings + breakout
│   │   ├── scorer.py            # Deterministic pre-scorer
│   │   ├── llm.py               # Conflict resolution + thesis generation
│   │   └── schemas.py           # Agent3Output + sub-model Pydantic schemas
│   ├── agent1/                  # Earnings call analyst
│   ├── agent2/                  # News + sentiment
│   ├── agent4/                  # SEC filing deep-dive
│   ├── agent5/                  # Portfolio risk + macro
│   ├── agent6/                  # Insider + institutional flow
│   └── agent7/                  # Estimate revisions
├── core/                        # Orchestrator, synthesizer, event_bus client, feature_store client
├── schemas/                     # Shared Pydantic output models
├── streams/                     # Redis Streams producer/consumer wrappers
├── api/                         # FastAPI routes
├── dashboard/                   # Streamlit app
├── tasks/                       # Celery task definitions (cron pollers)
├── db/                          # PostgreSQL + pgvector migrations (Alembic)
├── kafka_pipeline/              # Optional: Alpaca WebSocket → Kafka → PyFlink → Redis
├── tests/                       # Pytest test suite per agent
├── docker-compose.yml
├── docker-compose.kafka.yml     # Optional overlay for Kafka pipeline
└── .env.example
```

---

## 11. Kubernetes Deployment on Dedicated Server

Once the system is working on Docker Compose, the final production milestone deploys it to a dedicated server running K3s — a lightweight, production-grade Kubernetes distribution.

### Why K3s Instead of Full K8s

K3s packages the entire control plane into a single ~70MB binary, uses SQLite instead of etcd by default, and runs comfortably on a laptop with 4–8 GB RAM. It is not a toy — Rancher/SUSE maintains it for production edge deployments. The kubectl commands, manifest syntax, Helm charts, and API are 100% standard Kubernetes.

### Server Requirements

| Component | Minimum | Notes |
|---|---|---|
| RAM | 8 GB (16 GB recommended) | K3s ~512 MB; PostgreSQL ~1 GB; Redis ~256 MB; Kafka ~1 GB; Flink ~1.5 GB; agents + API ~2 GB |
| Storage | 128 GB SSD minimum | PostgreSQL data + Kafka logs + `agent3_feature_snapshots` growth + container images |
| OS | Ubuntu 22.04 or 24.04 LTS | Fresh install recommended; disable GUI desktop to free ~500 MB RAM |
| Network | Ethernet to home router | Static IP or DHCP reservation; Ethernet preferred over WiFi |
| Cost | $0 (spare laptop) | K3s is free; electricity ~$5/month |

### K3s Deployment Milestones

| Milestone | Deliverable | Duration |
|---|---|---|
| K1: Server Setup | K3s cluster running, kubectl access from dev machine over LAN | Days 1–2 |
| K2: Container Images | All custom images built, tagged, accessible from K3s cluster | Days 3–4 |
| K3: Stateful Services | PostgreSQL, Redis, Kafka running with persistent storage; data survives pod restarts | Days 5–8 |
| K4: App Deployments | Full application running on K8s; all Agent 3 layers processing | Days 9–12 |
| K5: Networking + Ingress | Dashboard and API accessible from LAN via `invest.local` | Days 13–14 |
| K6: Rolling Updates | Zero-downtime deploys working; HPA configured; one-command deploy script | Days 15–17 |
| K7: Monitoring | Prometheus + Grafana stack running; all Agent 3 custom metrics wired; alerts configured | Days 18–21 |

> **What not to do:** Don't spend weeks on CI/CD pipelines, TLS certificate management, multi-node clustering, or security hardening beyond basic Secrets. Get the system running on K3s, write clean manifests, document it, and move on. The learning value is in writing manifests, debugging remote pod failures, configuring persistent storage, and building monitoring dashboards.

---

## 12. Version History

| Version | Date | Key Changes |
|---|---|---|
| v1.0 | 2025 | Initial architecture: Celery, ChromaDB, Weaviate, static conviction weights |
| v2.0 | March 2026 | Redis Streams event bus; pgvector consolidation; Redis feature store; Thompson sampling; episodic memory; optional Kafka/PyFlink |
| v3.0 | April 2026 | Agent ranking and build order; 19-milestone plan; anchor agent (Agent 3) with Kafka + Flink pipeline; deployment-first discipline |
| v4.0 | April 2026 | Agent 3 fully redesigned: regime-aware four-layer architecture, deterministic pre-scorer, alpha context layer, expanded fundamental buckets, bounded LLM role, `agent3_feature_snapshots` ML seed table, tiered indicator ranking, full observability spec |

### v3.0 → v4.0 Agent 3 Changes

| Component | v3.0 | v4.0 | Rationale |
|---|---|---|---|
| Signal architecture | Flat list of TA-Lib indicators | Four orthogonal layers (regime, technical, fundamental, alpha) | Eliminates redundancy; each layer answers a different question |
| Regime awareness | None — RSI=72 always means overbought | Layer A gates all downstream signals | Same RSI=72 means different things in bull vs. bear regime |
| LLM role | Receives raw indicators; does feature interpretation + conflict resolution + synthesis | Receives sub-scores + conflicts only; writes thesis not math | Bounded, auditable, cheaper, more consistent |
| Fundamental depth | Valuation ratios only (P/E, EV/EBITDA, P/FCF, PEG, D/E) | Four buckets: valuation, growth, quality, financial health | Cheap-but-collapsing vs. expensive-but-elite distinction possible |
| Alpha context | None | Relative strength vs SPY, earnings reaction proxy, breakout confirmation | Captures institutional behavior signals directly |
| Scoring | Fully LLM-generated conviction | Deterministic pre-score + LLM adjustment | Auditable, debuggable, horizon-adjustable without prompt changes |
| Feature snapshots | Not stored | `agent3_feature_snapshots` table on every run | ML training data accumulates automatically from day one |
| Redis keys | 2 (technical + fundamental) | 4 (technical + fundamental + alpha + conviction) | Finer-grained TTL management; cleaner cache reads by downstream agents |
| Pydantic schema | Flat `TechnicalFundamentalOutput` | Sub-model hierarchy: `RegimeState`, `TechnicalScores`, `FundamentalScores`, `AlphaScores`, `Agent3Output` | Better validation, clearer dashboard rendering, easier ML feature extraction |
| Observability | No agent-specific metrics | 7 custom Prometheus counters with per-provider and per-layer labels | Full visibility into pipeline health, provider call rates, and feature completeness |
| Indicator set | RSI, MACD, Bollinger, OBV, ATR, Stochastic | T1: RSI, MACD histogram, OBV, ATR, price vs MAs, relative volume; T2: rate of change, MA slopes, breakout distance | Drops Stochastic (redundant with RSI/MACD); promotes trend context above oscillators |
| Build milestones | 1 milestone (M4) | 9 sub-milestones (M3.1–M3.9) | Finer granularity; each sub-milestone is independently testable |
