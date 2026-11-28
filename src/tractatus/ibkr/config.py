"""IBKR connection configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class IbkrConfig:
    """Connection settings for TWS / IB Gateway."""

    host: str
    port: int
    client_id: int
    provider: str

    @classmethod
    def load(cls) -> IbkrConfig:
        host = os.environ.get("IBKR_HOST", "127.0.0.1")
        port = int(os.environ.get("IBKR_PORT", "4002"))
        client_id = int(os.environ.get("IBKR_CLIENT_ID", "1"))
        provider = os.environ.get(
            "IBKR_PROVIDER", "ibkr-paper" if port == 4002 else "ibkr"
        )
        return cls(host=host, port=port, client_id=client_id, provider=provider)
