from __future__ import annotations

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

SessionFactory = async_sessionmaker[AsyncSession]


def create_db_engine_and_session_factory(dsn: str) -> tuple[AsyncEngine, SessionFactory]:
    engine = create_async_engine(dsn, pool_pre_ping=True)
    session_factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    return engine, session_factory
