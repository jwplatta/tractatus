"""Async context manager for ib_async connections."""

from __future__ import annotations

import asyncio
import logging
from types import TracebackType

from ib_async import IB

from tractatus.ibkr.config import IbkrConfig

logger = logging.getLogger("tractatus.ibkr")


class IbkrConnection:
    """Connect to TWS/Gateway with retry."""

    def __init__(self, config: IbkrConfig) -> None:
        self._config = config
        self._ib = IB()

    @property
    def ib(self) -> IB:
        return self._ib

    async def __aenter__(self) -> IbkrConnection:
        delays = [2, 4, 8]
        last_err: Exception | None = None
        for attempt, delay in enumerate(delays, 1):
            try:
                await self._ib.connectAsync(
                    self._config.host,
                    self._config.port,
                    clientId=self._config.client_id,
                    timeout=15,
                )
                logger.info(
                    "Connected to IBKR at %s:%s (client %s)",
                    self._config.host,
                    self._config.port,
                    self._config.client_id,
                )
                return self
            except (ConnectionRefusedError, OSError, asyncio.TimeoutError) as exc:
                last_err = exc
                logger.warning("Connection attempt %d failed: %s", attempt, exc)
                if attempt < len(delays):
                    await asyncio.sleep(delay)
        raise ConnectionError(
            f"Failed to connect to IBKR at {self._config.host}:{self._config.port} "
            f"after {len(delays)} attempts"
        ) from last_err

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._ib.disconnect()
        logger.info("Disconnected from IBKR")
