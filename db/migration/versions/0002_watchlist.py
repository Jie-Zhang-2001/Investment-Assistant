"""Add watchlist table

Revision ID: 0002
Revises: 0001
Create Date: 2026-04-11
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE watchlist (
            id        SERIAL PRIMARY KEY,
            ticker    VARCHAR(16) NOT NULL UNIQUE,
            added_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS watchlist")
