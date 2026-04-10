"""Initial schema — all 12 M1 tables

Revision ID: 0001
Revises:
Create Date: 2026-04-05
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    op.execute(
        """
        CREATE TABLE agent_outputs (
            id          SERIAL PRIMARY KEY,
            ticker      VARCHAR(16) NOT NULL,
            agent_name  VARCHAR(64) NOT NULL,
            output_json JSONB       NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE agent_episodes (
            episode_id       UUID        PRIMARY KEY,
            agent_name       VARCHAR(64) NOT NULL,
            ticker           VARCHAR(16) NOT NULL,
            inputs_snapshot  JSONB       NOT NULL DEFAULT '{}',
            reasoning_chain  JSONB       NOT NULL DEFAULT '[]',
            tools_called     JSONB       NOT NULL DEFAULT '[]',
            output_snapshot  JSONB       NOT NULL DEFAULT '{}',
            data_staleness   JSONB       NOT NULL DEFAULT '{}',
            duration_ms      INTEGER,
            created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE conviction_history (
            id                 SERIAL PRIMARY KEY,
            ticker             VARCHAR(16)  NOT NULL,
            score              NUMERIC(6,4) NOT NULL,
            agent_weights_json JSONB        NOT NULL DEFAULT '{}',
            horizon            INTEGER      NOT NULL,
            outcome_30d        NUMERIC(8,4),
            outcome_60d        NUMERIC(8,4),
            outcome_90d        NUMERIC(8,4),
            created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE agent3_feature_snapshots (
            id                 SERIAL PRIMARY KEY,
            ticker             VARCHAR(16) NOT NULL,
            as_of              DATE        NOT NULL,
            regime_json        JSONB       NOT NULL DEFAULT '{}',
            technical_json     JSONB       NOT NULL DEFAULT '{}',
            fundamental_json   JSONB       NOT NULL DEFAULT '{}',
            alpha_json         JSONB       NOT NULL DEFAULT '{}',
            score_json         JSONB       NOT NULL DEFAULT '{}',
            data_freshness_json JSONB      NOT NULL DEFAULT '{}',
            data_source        VARCHAR(32)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE price_bars (
            ticker  VARCHAR(16)  NOT NULL,
            date    DATE         NOT NULL,
            open    NUMERIC(12,4),
            high    NUMERIC(12,4),
            low     NUMERIC(12,4),
            close   NUMERIC(12,4),
            volume  BIGINT,
            PRIMARY KEY (ticker, date)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE fundamental_snapshots (
            ticker  VARCHAR(16)  NOT NULL,
            date    DATE         NOT NULL,
            source  VARCHAR(32)  NOT NULL,
            field   VARCHAR(64)  NOT NULL,
            value   NUMERIC(18,6),
            PRIMARY KEY (ticker, date, source, field)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE sector_reference_metrics (
            sector  VARCHAR(64)  NOT NULL,
            field   VARCHAR(64)  NOT NULL,
            date    DATE         NOT NULL,
            median  NUMERIC(18,6),
            p25     NUMERIC(18,6),
            p75     NUMERIC(18,6),
            PRIMARY KEY (sector, field, date)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE earnings_reactions (
            ticker        VARCHAR(16)  NOT NULL,
            earnings_date DATE         NOT NULL,
            gap_pct       NUMERIC(8,4),
            drift_5d      NUMERIC(8,4),
            PRIMARY KEY (ticker, earnings_date)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE transcript_chunks (
            id          SERIAL PRIMARY KEY,
            ticker      VARCHAR(16)   NOT NULL,
            quarter     VARCHAR(8)    NOT NULL,
            speaker     VARCHAR(128),
            section     VARCHAR(64),
            chunk_text  TEXT          NOT NULL,
            embedding   vector(1536),
            filing_date DATE
        )
        """
    )

    op.execute(
        """
        CREATE TABLE filing_sections (
            id          SERIAL PRIMARY KEY,
            ticker      VARCHAR(16)   NOT NULL,
            filing_type VARCHAR(16)   NOT NULL,
            period      VARCHAR(16)   NOT NULL,
            section     VARCHAR(64),
            chunk_text  TEXT          NOT NULL,
            embedding   vector(1536),
            filing_date DATE
        )
        """
    )

    op.execute(
        """
        CREATE TABLE red_flags (
            id               SERIAL PRIMARY KEY,
            ticker           VARCHAR(16)  NOT NULL,
            filing_type      VARCHAR(16)  NOT NULL,
            period           VARCHAR(16)  NOT NULL,
            section          VARCHAR(64),
            severity         VARCHAR(16)  NOT NULL,
            description      TEXT,
            source_sentence  TEXT,
            prior_sentence   TEXT,
            source_url       TEXT
        )
        """
    )

    op.execute(
        """
        CREATE TABLE backtest_results (
            id                  SERIAL PRIMARY KEY,
            ticker              VARCHAR(16)  NOT NULL,
            as_of               DATE         NOT NULL,
            conviction_score    NUMERIC(6,4),
            dominant_driver     VARCHAR(64),
            regime              VARCHAR(32),
            forward_return_30d  NUMERIC(8,4),
            forward_return_90d  NUMERIC(8,4)
        )
        """
    )


def downgrade() -> None:
    for table in [
        "backtest_results",
        "red_flags",
        "filing_sections",
        "transcript_chunks",
        "earnings_reactions",
        "sector_reference_metrics",
        "fundamental_snapshots",
        "price_bars",
        "agent3_feature_snapshots",
        "conviction_history",
        "agent_episodes",
        "agent_outputs",
    ]:
        op.execute(f"DROP TABLE IF EXISTS {table}")
    op.execute("DROP EXTENSION IF EXISTS vector")
