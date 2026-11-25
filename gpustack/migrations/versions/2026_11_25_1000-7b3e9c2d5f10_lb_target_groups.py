"""Persist LB target group membership.

``model_route_targets.groups`` — the names of the route-level LB groups a
target belongs to (JSON array of strings; NULL and [] both mean "in no
group"). The group definitions themselves ride ``ModelRoute.meta["lb"]``
and need no column. Same storage shape as ``fallback_status_codes``.

This standalone revision ships after v2.3.1. Later release bundles must
retain this revision and its parent to support upgrades from databases
that applied it.

Revision ID: 7b3e9c2d5f10
Revises: f8c4a291bd65
Create Date: 2026-11-25 10:00:00.000000
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from gpustack.migrations.utils import column_exists, table_exists

revision: str = '7b3e9c2d5f10'
down_revision: Union[str, None] = 'f8c4a291bd65'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    if table_exists('model_route_targets') and not column_exists(
        'model_route_targets', 'groups'
    ):
        op.add_column(
            'model_route_targets',
            sa.Column('groups', sa.JSON(), nullable=True),
        )


def downgrade() -> None:
    if table_exists('model_route_targets') and column_exists(
        'model_route_targets', 'groups'
    ):
        op.drop_column('model_route_targets', 'groups')
