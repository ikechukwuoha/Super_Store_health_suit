"""Add the small, backward-compatible store scope column to older Hub DBs."""
from sqlalchemy import inspect, text


async def migrate_offline_schema(engine):
    async with engine.begin() as connection:
        exists = await connection.run_sync(lambda conn: inspect(conn).has_table("local_replication_state"))
        if not exists:
            from app.models.edge import LocalReplicationState
            await connection.run_sync(lambda conn: LocalReplicationState.__table__.create(conn))
            return
        columns = await connection.run_sync(lambda conn: {item["name"] for item in inspect(conn).get_columns("local_replication_state")})
        if "assigned_branch_ids" not in columns:
            await connection.execute(text("ALTER TABLE local_replication_state ADD COLUMN assigned_branch_ids JSON NOT NULL DEFAULT '[]'"))
