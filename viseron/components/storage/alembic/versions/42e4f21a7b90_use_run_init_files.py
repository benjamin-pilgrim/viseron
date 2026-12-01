"""Use each recorder run's immutable init instead of per-segment init hashes."""

import hashlib
from pathlib import Path
import re

from alembic import op
import sqlalchemy as sa

revision = "42e4f21a7b90"
down_revision = "0d7a91c6e482"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require converted media before discarding historical init associations."""
    connection = op.get_bind()
    groups = connection.execute(
        sa.text(
            "SELECT DISTINCT l.directory, f.hls_init_hash FROM files f "
            "JOIN file_locations l ON l.file_id=f.id "
            "WHERE f.category='recorder' AND f.subcategory='segments' "
            "AND l.state='available' AND f.hls_init_hash IS NOT NULL"
        )
    )
    for directory, init_hash in groups:
        if not re.fullmatch(r"\d{8}T\d{6}\.\d{6}Z-[0-9a-f]{12}", Path(directory).name):
            raise RuntimeError(
                "Convert historical init associations into recorder runs"
            )
        try:
            data = (Path(directory) / "init.mp4").read_bytes()
        except OSError as error:
            raise RuntimeError(
                f"Run init must be accessible before upgrading: {directory}"
            ) from error
        if hashlib.sha256(data).hexdigest() != init_hash:
            raise RuntimeError(
                f"Convert mixed or mismatched historical init associations: {directory}"
            )
    op.drop_column("files", "hls_init_hash")


def downgrade() -> None:
    """Restore the old schema; recovering old associations requires a DB backup."""
    op.add_column("files", sa.Column("hls_init_hash", sa.String(), nullable=True))
