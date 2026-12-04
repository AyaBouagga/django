"""Settings from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    topic: str
    lakehouse_path: str
    pii_salt: str | None

    def table(self, layer: str, name: str) -> str:
        """Path of a Delta table, e.g. table("silver", "events")."""
        return f"{self.lakehouse_path}/{layer}/{name}"

    def checkpoint(self, name: str) -> str:
        """Path of a streaming checkpoint: where Spark records what it has already processed."""
        return f"{self.lakehouse_path}/_checkpoints/{name}"


def get_settings() -> Settings:
    return Settings(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.environ.get("KAFKA_TOPIC", "bookstore.events"),
        lakehouse_path=os.environ.get("LAKEHOUSE_PATH", "data/lakehouse"),
        pii_salt=os.environ.get("PII_SALT"),
    )


def require_salt(settings: Settings) -> str:
    """The salt is a secret: there is deliberately no default value."""
    if not settings.pii_salt or settings.pii_salt.startswith("change-me"):
        raise RuntimeError("Set PII_SALT in .env to a long random value (openssl rand -hex 32)")
    return settings.pii_salt
