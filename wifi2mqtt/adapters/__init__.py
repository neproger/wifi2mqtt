"""Protocol adapter registry."""

from __future__ import annotations

from typing import Any

from .base import Adapter, AdapterError, announce_info, channel
from .broadlink import BroadlinkAdapter
from .kasa import KasaAdapter
from .miio import MiioAdapter
from .tuya import TuyaAdapter

ADAPTERS: dict[str, type[Adapter]] = {
    "kasa": KasaAdapter,
    "miio": MiioAdapter,
    "broadlink": BroadlinkAdapter,
    "tuya": TuyaAdapter,
}


def create_adapter(cfg: dict[str, Any]) -> Adapter:
    name = str(cfg.get("adapter") or "")
    cls = ADAPTERS.get(name)
    if cls is None:
        known = ", ".join(sorted(ADAPTERS))
        raise AdapterError(f"unknown adapter '{name}' (known: {known})")
    return cls(cfg)


__all__ = [
    "ADAPTERS",
    "Adapter",
    "AdapterError",
    "announce_info",
    "channel",
    "create_adapter",
]
