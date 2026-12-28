"""Per-device worker and top-level service orchestration."""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Any

from .adapters import create_adapter
from .adapters.base import Adapter
from .config import AppConfig
from .mqtt import MqttBridge

log = logging.getLogger("wifi2mqtt")


class DeviceRunner:
    """Connect/poll/command loop for one device, serialized in one task."""

    def __init__(
        self, cfg: dict[str, Any], adapter: Adapter, bridge: Any, logger: logging.Logger
    ) -> None:
        self.cfg = cfg
        self.id = str(cfg["id"])
        self.adapter = adapter
        self.bridge = bridge
        self.log = logger
        self.poll_interval_s = float(cfg.get("poll_interval_s", 5))
        self.timeout_s = float(cfg.get("timeout_s", 10))
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=64)

    def submit(self, values: dict[str, Any]) -> None:
        try:
            self.queue.put_nowait(values)
        except asyncio.QueueFull:
            self.log.warning("command queue full; dropping %s", list(values))

    async def _with_timeout(self, coro: Any, what: str) -> Any:
        try:
            return await asyncio.wait_for(coro, timeout=self.timeout_s)
        except asyncio.TimeoutError as exc:
            raise TimeoutError(f"{what} timed out after {self.timeout_s}s") from exc

    async def run(self) -> None:
        connected = False
        backoff = 1.0
        online_sent = False
        try:
            while True:
                if not connected:
                    try:
                        await self._with_timeout(self.adapter.connect(), "connect")
                        info = self.adapter.announce()
                        self.bridge.announce(self.id, info)
                        state = await self._with_timeout(self.adapter.read(), "read")
                        connected = True
                        backoff = 1.0
                        self.bridge.state(self.id, state)
                        self.bridge.online(self.id, True)
                        online_sent = True
                        self.log.info("connected (%d channels)", len(state))
                        next_poll = asyncio.get_running_loop().time() + self.poll_interval_s
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if not online_sent:
                            self.bridge.online(self.id, False)
                        online_sent = False
                        self.log.warning("connect failed: %s; retry in %.0fs", exc, backoff)
                        await self.adapter.close()
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2, 30.0)
                        continue

                now = asyncio.get_running_loop().time()
                timeout = max(0.0, next_poll - now)
                command: dict[str, Any] | None = None
                try:
                    command = await asyncio.wait_for(self.queue.get(), timeout=timeout)
                except asyncio.TimeoutError:
                    pass

                poll_now = command is not None
                if command is not None:
                    try:
                        await self._with_timeout(self.adapter.write(command), "write")
                        self.log.info("command applied: %s", list(command))
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self.log.warning("command failed: %s", exc)

                if poll_now or asyncio.get_running_loop().time() >= next_poll:
                    try:
                        state = await self._with_timeout(self.adapter.read(), "read")
                        self.bridge.state(self.id, state)
                        if not online_sent:
                            self.bridge.online(self.id, True)
                            online_sent = True
                        next_poll = (
                            asyncio.get_running_loop().time() + self.poll_interval_s
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self.log.warning("read failed: %s; reconnecting", exc)
                        connected = False
                        self.bridge.online(self.id, False)
                        online_sent = False
                        await self.adapter.close()
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2, 30.0)
        except asyncio.CancelledError:
            if online_sent:
                self.bridge.online(self.id, False)
            raise
        finally:
            try:
                await self.adapter.close()
            except Exception:
                pass


class Wifi2Mqtt:
    """Owns MQTT bridge and all per-device worker tasks."""

    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.loop: asyncio.AbstractEventLoop | None = None
        self.bridge: MqttBridge | None = None
        self.runners: dict[str, DeviceRunner] = {}
        self.tasks: list[asyncio.Task[None]] = []

    def handle_command(self, device_id: str, values: dict[str, Any]) -> None:
        runner = self.runners.get(device_id)
        if runner is None:
            log.warning("command for unknown device %s", device_id)
            return
        runner.submit(values)

    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.bridge = MqttBridge(
            self.cfg.mqtt, self.loop, self.handle_command
        )
        await self.bridge.start()
        for dev_cfg in self.cfg.devices:
            dev_id = str(dev_cfg["id"])
            try:
                adapter = create_adapter(dev_cfg)
            except Exception as exc:
                log.error("device %s: %s", dev_id, exc)
                continue
            logger = logging.getLogger(f"wifi2mqtt.{dev_id}")
            runner = DeviceRunner(dev_cfg, adapter, self.bridge, logger)
            self.runners[dev_id] = runner
            self.tasks.append(asyncio.create_task(runner.run(), name=f"dev-{dev_id}"))

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        if self.bridge is not None:
            for dev_id in self.runners:
                self.bridge.online(dev_id, False)
            await self.bridge.stop()

    async def run(self) -> None:
        await self.start()
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:  # pragma: no cover - non-POSIX
                pass
        await stop_event.wait()
        log.info("shutting down")
        await self.stop()
