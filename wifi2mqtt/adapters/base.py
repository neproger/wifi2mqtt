"""Common adapter interface and small helpers."""

from __future__ import annotations

from typing import Any


class AdapterError(RuntimeError):
    """Device/adapter-level error (connection, protocol, invalid response)."""


def channel(name: str, direction: str, kind: str, label: str) -> dict[str, Any]:
    return {"name": name, "dir": direction, "type": kind, "label": label}


def announce_info(
    cfg: dict[str, Any],
    *,
    kind: str,
    channels: list[dict[str, Any]],
    vendor: str = "",
    model: str = "",
    description: str = "",
    raw: bool = False,
) -> dict[str, Any]:
    meta = {"bridge": "wifi2mqtt"}
    if isinstance(cfg.get("meta"), dict):
        meta.update(cfg["meta"])
    return {
        "name": str(cfg.get("name") or cfg["id"]),
        "kind": str(cfg.get("kind") or kind),
        "vendor": str(cfg.get("vendor") or vendor),
        "model": str(cfg.get("model") or model),
        "description": str(cfg.get("description") or description),
        "channels": channels,
        "raw": raw,
        "meta": meta,
    }


def clean_number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        rounded = round(value, 3)
        return int(rounded) if rounded.is_integer() else rounded
    return value


class Adapter:
    """One device worker's protocol adapter.

    The runner serializes calls per device: connect -> announce -> read,
    then write/read on poll or command. Implementations must not block the
    event loop (use asyncio.to_thread for sync libraries).
    """

    name = "base"

    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.device_id = cfg["id"]
        self.poll_interval_s = float(cfg.get("poll_interval_s", 5))
        self.timeout_s = float(cfg.get("timeout_s", 10))

    async def connect(self) -> None:
        raise NotImplementedError

    def announce(self) -> dict[str, Any]:
        raise NotImplementedError

    async def read(self) -> dict[str, Any]:
        raise NotImplementedError

    async def write(self, values: dict[str, Any]) -> None:
        raise NotImplementedError

    async def close(self) -> None:
        return None
