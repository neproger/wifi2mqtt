"""Broadlink adapter on top of python-broadlink (async API)."""

from __future__ import annotations

import base64
import binascii
import time
from typing import Any

from .base import Adapter, AdapterError, announce_info, channel, clean_number


def _decode_code(raw: Any) -> bytes:
    text = str(raw).strip()
    if text.startswith("b64:"):
        text = text[4:]
        try:
            return base64.b64decode(text)
        except (binascii.Error, ValueError) as exc:
            raise AdapterError("invalid base64 Broadlink code") from exc
    if text.startswith("hex:"):
        try:
            return bytes.fromhex(text[4:])
        except ValueError as exc:
            raise AdapterError("invalid hex Broadlink code") from exc
    compact = text.replace(" ", "").replace("-", "")
    try:
        if compact and len(compact) % 2 == 0:
            return bytes.fromhex(compact)
    except ValueError:
        pass
    try:
        return base64.b64decode(text)
    except (binascii.Error, ValueError) as exc:
        raise AdapterError("invalid Broadlink code (use hex: or b64:)") from exc


class BroadlinkAdapter(Adapter):
    name = "broadlink"

    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(cfg)
        self._dev: Any = None
        self._channels: list[dict[str, Any]] = []
        self._kind = "switch"
        self._mode = "switch"
        self._commands: dict[str, bytes] = {}
        self._multi_switch = False
        self._readable = True
        self._last_ping = 0.0
        self._heartbeat_s = float(cfg.get("heartbeat_s", 120))

    async def connect(self) -> None:
        try:
            import broadlink
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterError("python-broadlink is not installed") from exc

        host = str(self.cfg["host"])
        port = int(self.cfg.get("port", 80))
        try:
            dev = await broadlink.hello(host, port=port, timeout=self.timeout_s)
            try:
                await dev.auth()
            except Exception:
                # Some firmwares are already authenticated after discovery.
                pass
        except Exception as exc:
            raise AdapterError(f"broadlink connect failed: {exc}") from exc
        self._dev = dev
        self._kind = "switch" if hasattr(dev, "set_power") or hasattr(dev, "send_data") else "sensor"

        if hasattr(dev, "send_data"):
            self._mode = "remote"
            self._kind = "remote"
            commands = self.cfg.get("commands")
            if not isinstance(commands, dict) or not commands:
                await self.close()
                raise AdapterError("broadlink remote requires a 'commands' mapping")
            self._commands = {}
            self._channels = []
            for name, code in commands.items():
                self._commands[str(name)] = _decode_code(code)
                self._channels.append(channel(str(name), "w", "b", str(name)))
            return

        self._mode = "switch"
        self._kind = "switch"
        # MP1 exposes four independent sockets via check_power() dict.
        self._multi_switch = hasattr(dev, "set_power_mask") or (
            "mp1" in type(dev).__name__.lower()
        )
        self._channels = []
        if self._multi_switch:
            for sid in range(1, 5):
                self._channels.append(channel(f"s{sid}", "rw", "b", f"Розетка {sid}"))
            return

        self._readable = hasattr(dev, "check_power") or hasattr(dev, "get_state")
        self._channels.append(
            channel("state", "rw" if self._readable else "w", "b", "Питание")
        )
        sensors = await self._read_sensors()
        if "current" in sensors:
            self._channels.append(channel("current", "r", "i", "Ток, А"))
        if "voltage" in sensors:
            self._channels.append(channel("voltage", "r", "i", "Напряжение, В"))
        if "power" in sensors:
            self._channels.append(channel("power", "r", "i", "Мощность, Вт"))
        if "energy" in sensors:
            self._channels.append(channel("energy", "r", "i", "Энергия, кВт·ч"))

    async def _read_sensors(self) -> dict[str, Any]:
        dev = self._dev
        getter = getattr(dev, "get_state", None)
        if getter is None:
            return {}
        try:
            data = await getter()
        except Exception:
            return {}
        if not isinstance(data, dict):
            return {}
        mapping = {
            "current": ("current", 1),
            "volt": ("voltage", 1),
            "voltage": ("voltage", 1),
            "power": ("power", 1),
            "totalconsum": ("energy", 1),
            "energy": ("energy", 1),
        }
        out: dict[str, Any] = {}
        for key, (name, scale) in mapping.items():
            if key in data:
                num = clean_number(data[key])
                if num is not None:
                    out[name] = num * scale
        return out

    def announce(self) -> dict[str, Any]:
        model = self.cfg.get("model") or ""
        try:
            model = model or str(getattr(self._dev, "model", "") or type(self._dev).__name__)
        except Exception:
            pass
        return announce_info(
            self.cfg,
            kind=self._kind,
            channels=self._channels,
            vendor=str(self.cfg.get("vendor") or "Broadlink"),
            model=model,
        )

    async def _maybe_ping(self) -> None:
        if not self._heartbeat_s:
            return
        now = time.monotonic()
        if now - self._last_ping < self._heartbeat_s:
            return
        ping = getattr(self._dev, "ping", None)
        if ping is None:
            return
        try:
            await ping()
        except Exception:
            pass
        self._last_ping = now

    async def read(self) -> dict[str, Any]:
        dev = self._dev
        try:
            await self._maybe_ping()
            if self._mode == "remote":
                return {}
            if self._multi_switch:
                data = await dev.check_power()
                if not isinstance(data, dict):
                    raise AdapterError(f"unexpected Broadlink power response: {data!r}")
                return {f"s{i}": bool(data.get(f"s{i}", False)) for i in range(1, 5)}
            if not self._readable:
                return {}
            state = {"state": await self._read_switch()}
            state.update(await self._read_sensors())
            return state
        except AdapterError:
            raise
        except Exception as exc:
            raise AdapterError(f"broadlink read failed: {exc}") from exc

    async def _read_switch(self) -> bool:
        dev = self._dev
        check = getattr(dev, "check_power", None)
        if check is not None:
            return bool(await check())
        get_state = getattr(dev, "get_state", None)
        if get_state is not None:
            data = await get_state()
            if isinstance(data, dict):
                if "pwr" in data:
                    return bool(data["pwr"])
                if "power" in data:
                    value = data["power"]
                    return value is True or value in (1, "on", "ON")
        raise AdapterError("Broadlink device has no readable power state")

    async def write(self, values: dict[str, Any]) -> None:
        dev = self._dev
        if self._mode == "remote":
            for name, value in values.items():
                data = self._commands.get(name)
                if data is None:
                    raise AdapterError(f"unknown command '{name}'")
                if not bool(value):
                    continue
                try:
                    await dev.send_data(data)
                except Exception as exc:
                    raise AdapterError(f"send '{name}' failed: {exc}") from exc
            return

        for name, value in values.items():
            on = bool(value)
            try:
                if self._multi_switch and name.startswith("s") and name[1:].isdigit():
                    await dev.set_power(int(name[1:]), on)
                elif name == "state":
                    await dev.set_power(on)
                else:
                    raise AdapterError(f"unknown or read-only channel '{name}'")
            except AdapterError:
                raise
            except Exception as exc:
                raise AdapterError(f"set {name} failed: {exc}") from exc

    async def close(self) -> None:
        dev = self._dev
        self._dev = None
        if dev is not None:
            close = getattr(dev, "aclose", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    pass
