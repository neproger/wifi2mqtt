"""Per-device worker and top-level service orchestration."""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Any

from . import __version__
from .adapters import create_adapter
from .adapters.base import Adapter
from .config import AppConfig, ConfigError, parse_config, save_config
from .mqtt import BRIDGE_ID, BRIDGE_TOPIC, MqttBridge
from .scan import scan_network

log = logging.getLogger("wifi2mqtt")

# HAE presence TTL is often 15–60 s; refresh the bridge state well inside it.
BRIDGE_HEARTBEAT_S = 10.0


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
    """Owns MQTT bridge, Wi-Fi coordinator device and dynamic device workers."""

    def __init__(self, cfg: AppConfig, config_path: str | None = None) -> None:
        self.cfg = cfg
        self.config_path = config_path
        self.loop: asyncio.AbstractEventLoop | None = None
        self.bridge: Any = None
        self.runners: dict[str, DeviceRunner] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self._bridge_tasks: set[asyncio.Task[None]] = set()
        self._heartbeat_task: asyncio.Task[None] | None = None

    def _bridge_announce(self) -> dict[str, Any]:
        return {
            "name": "Wi-Fi мост",
            "kind": "coordinator",
            "vendor": "HAE",
            "model": f"wifi2mqtt {__version__}",
            "description": "Локальный мост Wi-Fi устройств (wifi2mqtt)",
            "channels": [],
            "meta": {"bridge": "wifi2mqtt", "version": __version__},
        }

    def _publish_bridge_state(self) -> None:
        if self.bridge is None:
            return
        self.bridge.state(
            BRIDGE_ID,
            {
                "bridge_type": "wifi2mqtt",
                "version": __version__,
                "devices": len(self.cfg.devices),
            },
        )

    def _spawn_device(
        self, dev_cfg: dict[str, Any], adapter: Adapter | None = None
    ) -> None:
        dev_id = str(dev_cfg["id"])
        if adapter is None:
            adapter = create_adapter(dev_cfg)
        logger = logging.getLogger(f"wifi2mqtt.{dev_id}")
        runner = DeviceRunner(dev_cfg, adapter, self.bridge, logger)
        self.runners[dev_id] = runner
        self.tasks[dev_id] = asyncio.create_task(
            runner.run(), name=f"dev-{dev_id}"
        )

    async def _cancel_device(self, dev_id: str) -> None:
        self.runners.pop(dev_id, None)
        task = self.tasks.pop(dev_id, None)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def handle_command(self, device_id: str, values: dict[str, Any]) -> None:
        runner = self.runners.get(device_id)
        if runner is None:
            log.warning("command for unknown device %s", device_id)
            return
        runner.submit(values)

    def handle_bridge_request(self, action: str, payload: dict[str, Any]) -> None:
        task = asyncio.create_task(self._handle_bridge_request(action, payload))
        self._bridge_tasks.add(task)
        task.add_done_callback(self._bridge_tasks.discard)

    def _bridge_response(
        self, action: str, request_id: Any, data: dict[str, Any]
    ) -> None:
        if self.bridge is None:
            return
        body = dict(data)
        if request_id is not None:
            body["id"] = request_id
        self.bridge.publish_raw(f"{BRIDGE_TOPIC}/bridge/response/{action}", body)

    async def _handle_bridge_request(
        self, action: str, payload: dict[str, Any]
    ) -> None:
        request_id = payload.get("id")
        try:
            if action == "scan":
                timeout = float(payload.get("timeout") or 3)
                devices = await scan_network(timeout)
                self._bridge_response(
                    action, request_id, {"status": "ok", "devices": devices}
                )
            elif action == "add":
                device = payload.get("device")
                if not isinstance(device, dict):
                    raise ConfigError("device must be an object")
                dev_id = await self._add_device(device)
                self._bridge_response(
                    action, request_id, {"status": "ok", "device_id": dev_id}
                )
            elif action == "remove":
                device_id = payload.get("device_id")
                if not isinstance(device_id, str) or not device_id:
                    raise ConfigError("device_id is required")
                removed = await self._remove_device(device_id)
                self._bridge_response(
                    action,
                    request_id,
                    {"status": "ok", "device_id": device_id, "removed": removed},
                )
            elif action == "rename":
                device_id = payload.get("device_id")
                name = payload.get("name")
                if not isinstance(device_id, str) or not device_id:
                    raise ConfigError("device_id is required")
                if not isinstance(name, str) or not (1 <= len(name.strip()) <= 64):
                    raise ConfigError("name must be 1..64 characters")
                await self._rename_device(device_id, name.strip())
                self._bridge_response(
                    action, request_id, {"status": "ok", "device_id": device_id}
                )
            else:
                raise ConfigError(f"unknown bridge action '{action}'")
        except Exception as exc:
            log.warning("bridge request %s failed: %s", action, exc)
            self._bridge_response(
                action, request_id, {"status": "error", "error": str(exc)}
            )

    async def _add_device(self, device: dict[str, Any]) -> str:
        parsed = parse_config({"devices": [device]})
        dev_cfg = parsed.devices[0]
        dev_id = str(dev_cfg["id"])
        if dev_id == BRIDGE_ID:
            raise ConfigError(f"id '{BRIDGE_ID}' is reserved for the bridge")
        adapter = create_adapter(dev_cfg)
        new_devices = [
            d for d in self.cfg.devices if str(d.get("id")) != dev_id
        ] + [dev_cfg]
        old_devices = self.cfg.devices
        self.cfg.devices = new_devices
        try:
            if self.config_path:
                save_config(self.config_path, self.cfg)
        except Exception:
            self.cfg.devices = old_devices
            raise
        if dev_id in self.tasks:
            await self._cancel_device(dev_id)
        self._spawn_device(dev_cfg, adapter)
        self._publish_bridge_state()
        log.info("device %s added", dev_id)
        return dev_id

    async def _rename_device(self, device_id: str, name: str) -> None:
        if device_id == BRIDGE_ID:
            raise ConfigError(f"id '{BRIDGE_ID}' is reserved for the bridge")
        dev_cfg = next(
            (d for d in self.cfg.devices if str(d.get("id")) == device_id), None
        )
        if dev_cfg is None:
            raise ConfigError(f"device '{device_id}' not found")
        old_name = dev_cfg.get("name")
        dev_cfg["name"] = name
        try:
            if self.config_path:
                save_config(self.config_path, self.cfg)
        except Exception:
            dev_cfg["name"] = old_name
            raise
        log.info("device %s renamed to %s", device_id, name)

    async def _remove_device(self, device_id: str) -> bool:
        if device_id == BRIDGE_ID:
            raise ConfigError(f"id '{BRIDGE_ID}' is reserved for the bridge")
        existed = any(str(d.get("id")) == device_id for d in self.cfg.devices)
        new_devices = [
            d for d in self.cfg.devices if str(d.get("id")) != device_id
        ]
        old_devices = self.cfg.devices
        self.cfg.devices = new_devices
        try:
            if self.config_path:
                save_config(self.config_path, self.cfg)
        except Exception:
            self.cfg.devices = old_devices
            raise
        await self._cancel_device(device_id)
        if self.bridge is not None:
            self.bridge.clear_device(device_id)
        self._publish_bridge_state()
        if existed:
            log.info("device %s removed", device_id)
        return existed

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(BRIDGE_HEARTBEAT_S)
            if self.bridge is not None:
                self._publish_bridge_state()
                self.bridge.online(BRIDGE_ID, True)

    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.bridge = MqttBridge(
            self.cfg.mqtt,
            self.loop,
            self.handle_command,
            self.handle_bridge_request,
        )
        await self.bridge.start()
        self.bridge.announce(BRIDGE_ID, self._bridge_announce())
        self._publish_bridge_state()
        self.bridge.online(BRIDGE_ID, True)
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(), name="wifi2mqtt-heartbeat"
        )
        for dev_cfg in self.cfg.devices:
            dev_id = str(dev_cfg["id"])
            try:
                self._spawn_device(dev_cfg)
            except Exception as exc:
                log.error("device %s: %s", dev_id, exc)

    async def stop(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            await asyncio.gather(self._heartbeat_task, return_exceptions=True)
            self._heartbeat_task = None
        for task in list(self._bridge_tasks):
            task.cancel()
        if self._bridge_tasks:
            await asyncio.gather(*self._bridge_tasks, return_exceptions=True)
        self._bridge_tasks.clear()
        for dev_id in list(self.tasks):
            if self.bridge is not None:
                self.bridge.online(dev_id, False)
            await self._cancel_device(dev_id)
        if self.bridge is not None:
            self.bridge.online(BRIDGE_ID, False)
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
