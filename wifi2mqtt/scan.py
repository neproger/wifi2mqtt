"""LAN discovery for supported Wi-Fi protocols."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

log = logging.getLogger("wifi2mqtt.scan")


async def _scan_kasa(timeout: float) -> list[dict[str, Any]]:
    try:
        import kasa
    except ImportError:
        return []
    discovery_timeout = max(1, min(10, int(round(timeout))))
    found = await kasa.Discover.discover(discovery_timeout=discovery_timeout)
    out: list[dict[str, Any]] = []
    items = found.items() if isinstance(found, dict) else enumerate(found)
    for key, dev in items:
        host = getattr(dev, "host", None) or str(key)
        alias = ""
        model = ""
        try:
            alias = str(getattr(dev, "alias", "") or "")
        except Exception:
            pass
        try:
            model = str(getattr(dev, "model", "") or type(dev).__name__)
        except Exception:
            pass
        out.append(
            {
                "adapter": "kasa",
                "host": str(host),
                "name": alias or str(host),
                "vendor": "TP-Link",
                "model": model,
                "needs": [],
            }
        )
    return out


async def _scan_broadlink(timeout: float) -> list[dict[str, Any]]:
    try:
        import broadlink
    except ImportError:
        return []
    devices = await broadlink.discover(timeout=timeout)
    out: list[dict[str, Any]] = []
    for dev in devices:
        host = getattr(dev, "host", None)
        if isinstance(host, (tuple, list)):
            host = host[0] if host else ""
        if not host:
            continue
        model = str(getattr(dev, "model", "") or type(dev).__name__)
        name = str(getattr(dev, "name", "") or model)
        out.append(
            {
                "adapter": "broadlink",
                "host": str(host),
                "name": name,
                "vendor": "Broadlink",
                "model": model,
                "kind": "remote" if hasattr(dev, "send_data") else "switch",
                "needs": [],
            }
        )
    return out


async def _scan_tuya(timeout: float) -> list[dict[str, Any]]:
    try:
        import tinytuya
    except ImportError:
        return []
    maxretry = max(1, min(5, int(round(timeout / 1.5)) or 1))
    found = await asyncio.to_thread(
        tinytuya.deviceScan,
        verbose=False,
        maxretry=maxretry,
        color=False,
        poll=False,
        forcescan=False,
    )
    out: list[dict[str, Any]] = []
    if not isinstance(found, dict):
        return out
    for key, entry in found.items():
        if not isinstance(entry, dict):
            continue
        host = str(entry.get("ip") or key)
        if not host or host.startswith("{"):
            continue
        dev_id = str(entry.get("gwId") or entry.get("id") or key)
        out.append(
            {
                "adapter": "tuya",
                "host": host,
                "name": str(entry.get("name") or dev_id),
                "vendor": "Tuya",
                "model": str(entry.get("productKey") or ""),
                "dev_id": dev_id,
                "protocol_version": entry.get("version"),
                "needs": ["local_key"],
            }
        )
    return out


async def scan_network(timeout: float = 3.0) -> list[dict[str, Any]]:
    """Run all adapter scanners in parallel and merge unique candidates."""
    timeout = max(1.0, min(10.0, timeout))
    scanners = (
        ("kasa", _scan_kasa),
        ("broadlink", _scan_broadlink),
        ("tuya", _scan_tuya),
    )
    tasks = [
        asyncio.wait_for(fn(timeout), timeout=timeout + 3.0) for _name, fn in scanners
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    devices: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for (name, _fn), result in zip(scanners, results):
        if isinstance(result, Exception):
            log.debug("scan %s failed: %s", name, result)
            continue
        for item in result:
            key = (str(item.get("adapter", "")), str(item.get("host", "")))
            if key in seen:
                continue
            seen.add(key)
            devices.append(item)
    return devices
