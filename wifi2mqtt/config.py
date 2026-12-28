"""YAML config loading and validation."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import os
import re
from typing import Any

import yaml

_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


class ConfigError(ValueError):
    """Invalid wifi2mqtt configuration."""


@dataclass
class MqttConfig:
    host: str = "127.0.0.1"
    port: int = 1883
    base_topic: str = "hae/devices"
    client_id: str = "wifi2mqtt"
    username: str | None = None
    password: str | None = None
    keepalive: int = 30


@dataclass
class AppConfig:
    mqtt: MqttConfig = field(default_factory=MqttConfig)
    devices: list[dict[str, Any]] = field(default_factory=list)
    log_level: str = "INFO"


def _as_dict(value: Any, name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a mapping")
    return value


def parse_config(raw: Any) -> AppConfig:
    if not isinstance(raw, dict):
        raise ConfigError("top level must be a mapping")

    mqtt_raw = _as_dict(raw.get("mqtt"), "mqtt")
    mqtt = MqttConfig(
        host=str(mqtt_raw.get("host", "127.0.0.1")),
        port=int(mqtt_raw.get("port", 1883)),
        base_topic=str(mqtt_raw.get("base_topic", "hae/devices")).rstrip("/"),
        client_id=str(mqtt_raw.get("client_id", "wifi2mqtt")),
        username=mqtt_raw.get("username"),
        password=mqtt_raw.get("password"),
        keepalive=int(mqtt_raw.get("keepalive", 30)),
    )
    if not (1 <= mqtt.port <= 65535):
        raise ConfigError("mqtt.port must be 1..65535")
    if not mqtt.base_topic:
        raise ConfigError("mqtt.base_topic must not be empty")

    devices_raw = raw.get("devices") or []
    if not isinstance(devices_raw, list):
        raise ConfigError("devices must be a list")

    devices: list[dict[str, Any]] = []
    seen: set[str] = set()
    for idx, item in enumerate(devices_raw):
        dev = _as_dict(item, f"devices[{idx}]")
        dev = dict(dev)
        dev_id = dev.get("id")
        if not isinstance(dev_id, str) or not _ID_RE.match(dev_id):
            raise ConfigError(
                f"devices[{idx}].id must match {_ID_RE.pattern} (got {dev_id!r})"
            )
        if dev_id.startswith("esp32-"):
            raise ConfigError(
                f"devices[{idx}].id '{dev_id}' uses reserved esp32-* namespace"
            )
        if dev_id in seen:
            raise ConfigError(f"duplicate device id '{dev_id}'")
        seen.add(dev_id)

        adapter = dev.get("adapter")
        if not isinstance(adapter, str) or not adapter:
            raise ConfigError(f"devices[{idx}].adapter is required")
        if not isinstance(dev.get("host"), str) or not dev["host"].strip():
            raise ConfigError(f"devices[{idx}].host is required")
        poll = dev.get("poll_interval_s", 5)
        if isinstance(poll, bool) or not isinstance(poll, (int, float)) or poll < 0.2:
            raise ConfigError(f"devices[{idx}].poll_interval_s must be >= 0.2")
        timeout = dev.get("timeout_s", 10)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ConfigError(f"devices[{idx}].timeout_s must be > 0")
        dev.setdefault("poll_interval_s", float(poll))
        dev.setdefault("timeout_s", float(timeout))
        dev.setdefault("name", dev_id)
        devices.append(dev)

    log_level = str(raw.get("log_level", "INFO")).upper()
    return AppConfig(mqtt=mqtt, devices=devices, log_level=log_level)


def load_config(path: str) -> AppConfig:
    with open(path, "r", encoding="utf-8") as fh:
        try:
            raw = yaml.safe_load(fh)
        except yaml.YAMLError as exc:
            raise ConfigError(f"invalid YAML: {exc}") from exc
    return parse_config(raw)


def save_config(path: str, cfg: AppConfig) -> None:
    """Persist config atomically with owner-only permissions (secrets inside)."""
    data = {
        "log_level": cfg.log_level,
        "mqtt": asdict(cfg.mqtt),
        "devices": cfg.devices,
    }
    tmp = f"{path}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            yaml.safe_dump(data, fh, sort_keys=False, allow_unicode=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    finally:
        try:
            if os.path.exists(tmp):
                os.unlink(tmp)
        except OSError:
            pass
