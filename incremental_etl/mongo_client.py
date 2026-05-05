"""Motor client factory for the incremental ETL pipeline.

Creates configured ``AsyncIOMotorClient`` instances with optimised pool
settings and wire compression.  Raises ``ValueError`` on a bad URI.
"""

from __future__ import annotations

from typing import Any, Dict

from motor.motor_asyncio import AsyncIOMotorClient

from incremental_etl.config import DEST_POOL_CONFIG, SOURCE_POOL_CONFIG


def create_dest_client(uri: str) -> AsyncIOMotorClient:
    """Create a destination Motor client with high pool limits."""
    if not uri or not isinstance(uri, str):
        raise ValueError(f"Invalid destination URI: {uri!r}")
    return AsyncIOMotorClient(uri, **DEST_POOL_CONFIG)


def create_source_client(uri: str) -> AsyncIOMotorClient:
    """Create a source Motor client with moderate pool limits."""
    if not uri or not isinstance(uri, str):
        raise ValueError(f"Invalid source URI: {uri!r}")
    return AsyncIOMotorClient(uri, **SOURCE_POOL_CONFIG)
