"""Database engine + session factory.

`DATABASE_URL` (env) selects the backend. Standalone ClosingThreads runs
Postgres:
    postgresql+psycopg2://ct:ct@db:5432/ct      # compose default

When unset, falls back to a local SQLite file so the listener can be run
without Docker for a quick smoke test.
"""
import os

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

DATABASE_URL = os.environ.get("DATABASE_URL")

if not DATABASE_URL:
    db_path = os.environ.get("DB_PATH", "./email-listener.db")
    DATABASE_URL = f"sqlite:///{db_path}"

connect_args: dict = {}
engine_kwargs: dict = {}
if DATABASE_URL.startswith("sqlite"):
    connect_args["check_same_thread"] = False
else:
    engine_kwargs["pool_size"] = int(os.environ.get("DATABASE_POOL_SIZE", "10"))
    engine_kwargs["max_overflow"] = int(os.environ.get("DATABASE_MAX_OVERFLOW", "20"))

engine = create_engine(
    DATABASE_URL,
    echo=False,
    future=True,
    pool_pre_ping=True,
    connect_args=connect_args,
    **engine_kwargs,
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
    future=True,
)


class Base(DeclarativeBase):
    pass


def init_db() -> None:
    """Create all tables if they don't exist. Safe to call on every boot."""
    from . import models  # noqa: F401 — register mappers before create_all

    Base.metadata.create_all(engine)
