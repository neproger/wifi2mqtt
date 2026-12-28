"""Tuya Wi-Fi local adapter on top of tinytuya."""

from __future__ import annotations

import asyncio
from typing import Any

from .base import Adapter, AdapterError, announce_info, channel, clean_number


def _truthy(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() not in ("", "0", "false", "off", "no", "none")
    return bool(value)


class TuyaAdapter(Adapter):
    name = "tuya"

    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(cfg)
        self._dev: Any = None
        self._channels: list[dict[str, Any]] = []
        self._specs: dict[str, dict[str, Any]] = {}

    async def connect(self) -> None:
        try:
            import tinytuya
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterError("tinytuya is not installed") from exc

        raw_channels = self.cfg.get("channels")
        if not isinstance(raw_channels, dict) or not raw_channels:
            raise AdapterError("tuya adapter requires a non-empty 'channels' mapping")
        specs: dict[str, dict[str, Any]] = {}
        channels: list[dict[str, Any]] = []
        for name, spec in raw_channels.items():
            if not isinstance(spec, dict) or "dp" not in spec:
                raise AdapterError(f"tuya channel '{name}' needs a 'dp' field")
            direction = str(spec.get("dir") or "r")
            if direction not in ("r", "w", "rw"):
                raise AdapterError(f"tuya channel '{name}': bad dir '{direction}'")
            ctype = str(spec.get("type") or "b")
            if ctype not in ("b", "i"):
                raise AdapterError(f"tuya channel '{name}': bad type '{ctype}'")
            scale = float(spec.get("scale", 1))
            if scale == 0:
                raise AdapterError(f"tuya channel '{name}': scale must be non-zero")
            specs[name] = {
                "dp": str(spec["dp"]),
                "dir": direction,
                "type": ctype,
                "scale": scale,
                "invert": bool(spec.get("invert", False)),
            }
            channels.append(
                channel(name, direction, ctype, str(spec.get("label") or name))
            )
        self._specs = specs
        self._channels = channels

        local_key = self.cfg.get("local_key")
        dev_id = self.cfg.get("dev_id")
        if not local_key or not dev_id:
            raise AdapterError("tuya adapter requires 'dev_id' and 'local_key'")
        version = float(self.cfg.get("version", 3.3))
        kwargs: dict[str, Any] = {
            "dev_id": str(dev_id),
            "address": str(self.cfg["host"]),
            "local_key": str(local_key),
            "version": version,
            "connection_timeout": self.timeout_s,
        }
        if self.cfg.get("port"):
            kwargs["port"] = int(self.cfg["port"])
        self._dev = await asyncio.to_thread(tinytuya.Device, **kwargs)

    def announce(self) -> dict[str, Any]:
        return announce_info(
            self.cfg,
            kind=str(self.cfg.get("kind") or "switch"),
            channels=self._channels,
            vendor=str(self.cfg.get("vendor") or "Tuya"),
            model=str(self.cfg.get("model") or ""),
        )

    def _decode(self, name: str, raw: Any) -> Any:
        spec = self._specs[name]
        if spec["type"] == "b":
            value = _truthy(raw)
            return (not value) if spec["invert"] else value
        try:
            num = float(raw) * spec["scale"]
        except (TypeError, ValueError) as exc:
            raise AdapterError(f"tuya DP {spec['dp']} is not numeric: {raw!r}") from exc
        if spec["invert"]:
            num = -num
        return clean_number(num)

    def _encode(self, name: str, value: Any) -> Any:
        spec = self._specs[name]
        if spec["type"] == "b":
            flag = _truthy(value)
            return (not flag) if spec["invert"] else flag
        try:
            num = float(value)
        except (TypeError, ValueError) as exc:
            raise AdapterError(f"channel '{name}' expects a number") from exc
        if spec["invert"]:
            num = -num
        return int(round(num / spec["scale"]))

    async def read(self) -> dict[str, Any]:
        try:
            payload = await asyncio.to_thread(self._dev.status)
        except Exception as exc:
            raise AdapterError(f"tuya status failed: {exc}") from exc
        if not isinstance(payload, dict):
            raise AdapterError(f"unexpected tuya status: {payload!r}")
        if payload.get("Err") or payload.get("Error"):
            raise AdapterError(
                f"tuya status error: {payload.get('Err') or payload.get('Error')}"
            )
        if "dps" in payload and isinstance(payload["dps"], dict):
            dps = payload["dps"]
        else:
            dps = payload
        state: dict[str, Any] = {}
        for name, spec in self._specs.items():
            if spec["dir"] == "w":
                continue
            if spec["dp"] not in dps:
                continue
            value = self._decode(name, dps[spec["dp"]])
            if value is not None:
                state[name] = value
        return state

    async def write(self, values: dict[str, Any]) -> None:
        for name, value in values.items():
            spec = self._specs.get(name)
            if spec is None:
                raise AdapterError(f"unknown channel '{name}'")
            if spec["dir"] == "r":
                raise AdapterError(f"channel '{name}' is read-only")
            encoded = self._encode(name, value)
            try:
                result = await asyncio.to_thread(self._dev.set_value, spec["dp"], encoded)
            except Exception as exc:
                raise AdapterError(f"tuya set {name} failed: {exc}") from exc
            if isinstance(result, dict) and (
                result.get("Err") or result.get("Error")
            ):
                raise AdapterError(
                    f"tuya set {name} failed: {result.get('Err') or result.get('Error')}"
                )

    async def close(self) -> None:
        dev = self._dev
        self._dev = None
        if dev is not None:
            close = getattr(dev, "close", None)
            if close is not None:
                try:
                    await asyncio.to_thread(close)
                except Exception:
                    pass
