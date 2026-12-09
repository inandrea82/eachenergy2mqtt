import asyncio
import logging
import time

from dataclasses import asdict
from datetime import datetime, timezone

log = logging.getLogger("poller")


class NativePoller:

    def __init__(
        self,
        client,
        interval=5.0,
        summary_interval=60.0,
    ):

        if min(interval, summary_interval) <= 0:
            raise ValueError("Invalid polling interval")

        self.client = client
        self.interval = interval
        self.summary_interval = summary_interval

        self.last_value = None
        self.last_success = None
        self.last_success_monotonic = None

        self.cycles = 0
        self.successful_cycles = 0
        self.failed_cycles = 0
        self.consecutive_failures = 0

    @property
    def data_age(self):

        if self.last_success_monotonic is None:
            return None

        return (
            time.monotonic()
            - self.last_success_monotonic
        )

    async def poll_once(self):

        self.cycles += 1
        started = time.monotonic()

        groups = await self.client.read_eco()

        if groups is None:

            self.failed_cycles += 1
            self.consecutive_failures += 1

            log.warning(
                "POLL FAILED consecutive=%s age=%s",
                self.consecutive_failures,
                self.data_age,
            )

            return False

        self.last_value = groups

        self.last_success = datetime.now(timezone.utc)

        self.last_success_monotonic = time.monotonic()

        self.successful_cycles += 1
        self.consecutive_failures = 0

        log.info(
            "POLL ECO SUCCESS groups=%s latency=%.3fs",
            len(groups),
            time.monotonic() - started,
        )

        return True

    def summary(self):

        return {
            "cycles": self.cycles,
            "successful_cycles": self.successful_cycles,
            "failed_cycles": self.failed_cycles,
            "consecutive_failures": self.consecutive_failures,
            "connected": self.client.connected,
            "data_age": self.data_age,
            "last_success": (
                self.last_success.isoformat()
                if self.last_success is not None
                else None
            ),
            "client": asdict(self.client.stats),
        }

    async def run(self):

        log.info(
            "NATIVE POLLER START interval=%.1fs",
            self.interval,
        )

        last_summary = time.monotonic()

        try:
            while True:

                started = time.monotonic()

                await self.poll_once()

                now = time.monotonic()

                if now - last_summary >= self.summary_interval:

                    log.info(
                        "NATIVE POLL SUMMARY %s",
                        self.summary(),
                    )

                    last_summary = now

                elapsed = time.monotonic() - started

                await asyncio.sleep(
                    max(0, self.interval - elapsed)
                )

        finally:

            await self.client.close()

            log.info(
                "NATIVE POLLER STOP %s",
                self.summary(),
            )
