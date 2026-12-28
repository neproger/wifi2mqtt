"""MQTT side of the bridge: HAE announce/state/set/online contract."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Callable

import paho.mqtt.client as mqtt

from .config import MqttConfig

log = logging.getLogger("wifi2mqtt.mqtt")

BRIDGE_ID = "wifi2mqtt"
BRIDGE_TOPIC = "wifi2mqtt"


def build_announce(
    device_id: str, base_topic: str, info: dict[str, Any]
) -> dict[str, Any]:
    """Build the retained HAE announce payload for an MQTT device."""
    base = f"{base_topic}/{device_id}"
    payload = {
        "source": "mqtt",
        "name": info.get("name") or device_id,
        "kind": info.get("kind") or "mqtt",
        "vendor": info.get("vendor", ""),
        "model": info.get("model", ""),
        "description": info.get("description", ""),
        "channels": info.get("channels") or [],
        "state_topic": f"{base}/state",
        "set_topic": f"{base}/set",
        "availability_topic": f"{base}/online",
        "raw": bool(info.get("raw", False)),
    }
    # Adapter-specific extra fields are passed through (forward compatible).
    for key in ("exposes", "meta"):
        if info.get(key):
            payload[key] = info[key]
    return payload


class MqttBridge:
    """Paho client that publishes retained announces/state and accepts set calls."""

    def __init__(
        self,
        cfg: MqttConfig,
        loop: asyncio.AbstractEventLoop,
        on_command: Callable[[str, dict[str, Any]], None],
        on_bridge_request: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.cfg = cfg
        self.loop = loop
        self.on_command = on_command
        self.on_bridge_request = on_bridge_request
        self._connected = False
        self._announces: dict[str, dict[str, Any]] = {}
        self._states: dict[str, dict[str, Any]] = {}
        self._online: dict[str, bool] = {}
        self._cleared: set[str] = set()
        self._client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=cfg.client_id,
            clean_session=True,
        )
        if cfg.username:
            self._client.username_pw_set(cfg.username, cfg.password or "")
        self._client.reconnect_delay_set(min_delay=1, max_delay=30)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

    @property
    def connected(self) -> bool:
        return self._connected

    async def start(self) -> None:
        self._client.connect_async(self.cfg.host, self.cfg.port, self.cfg.keepalive)
        self._client.loop_start()

    async def stop(self) -> None:
        self._client.disconnect()
        self._client.loop_stop()

    def _publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        if not self._connected:
            return
        try:
            self._client.publish(topic, payload, qos=1, retain=retain)
        except Exception as exc:  # pragma: no cover - paho/runtime failure
            log.warning("publish %s failed: %s", topic, exc)

    def announce(self, device_id: str, info: dict[str, Any]) -> None:
        self._cleared.discard(device_id)
        payload = build_announce(device_id, self.cfg.base_topic, info)
        self._announces[device_id] = payload
        self._publish(
            f"{self.cfg.base_topic}/{device_id}/announce",
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            retain=True,
        )

    def publish_raw(self, topic: str, payload: dict[str, Any]) -> None:
        self._publish(
            topic,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        )

    def clear_device(self, device_id: str) -> None:
        """Delete retained announce/state/online after a device is removed."""
        self._announces.pop(device_id, None)
        self._states.pop(device_id, None)
        self._online.pop(device_id, None)
        self._cleared.add(device_id)
        base = f"{self.cfg.base_topic}/{device_id}"
        for suffix in ("announce", "state", "online"):
            self._publish(f"{base}/{suffix}", "", retain=True)

    def state(self, device_id: str, values: dict[str, Any]) -> None:
        self._cleared.discard(device_id)
        self._states[device_id] = values
        self._publish(
            f"{self.cfg.base_topic}/{device_id}/state",
            json.dumps(values, ensure_ascii=False, separators=(",", ":")),
            retain=True,
        )

    def online(self, device_id: str, online: bool) -> None:
        self._cleared.discard(device_id)
        if self._online.get(device_id) == online and self._connected:
            return
        self._online[device_id] = online
        self._publish(
            f"{self.cfg.base_topic}/{device_id}/online",
            "online" if online else "offline",
            retain=True,
        )

    def _publish_cached(self) -> None:
        for dev_id in self._cleared:
            base = f"{self.cfg.base_topic}/{dev_id}"
            for suffix in ("announce", "state", "online"):
                self._publish(f"{base}/{suffix}", "", retain=True)
        for dev_id, payload in self._announces.items():
            self._publish(
                f"{self.cfg.base_topic}/{dev_id}/announce",
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                retain=True,
            )
        for dev_id, values in self._states.items():
            self._publish(
                f"{self.cfg.base_topic}/{dev_id}/state",
                json.dumps(values, ensure_ascii=False, separators=(",", ":")),
                retain=True,
            )
        for dev_id, online in self._online.items():
            self._publish(
                f"{self.cfg.base_topic}/{dev_id}/online",
                "online" if online else "offline",
                retain=True,
            )

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if getattr(reason_code, "is_failure", False):
            log.error("MQTT connect failed: %s", reason_code)
            return
        self._connected = True
        log.info("MQTT connected to %s:%s", self.cfg.host, self.cfg.port)
        client.subscribe(f"{self.cfg.base_topic}/+/set", qos=1)
        client.subscribe(f"{BRIDGE_TOPIC}/bridge/request/+", qos=1)
        self._publish_cached()

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties) -> None:
        self._connected = False
        if getattr(reason_code, "value", 0) != 0:
            log.warning("MQTT disconnected: %s", reason_code)

    def _on_message(self, client, userdata, msg) -> None:
        req_prefix = f"{BRIDGE_TOPIC}/bridge/request/"
        if msg.topic.startswith(req_prefix):
            action = msg.topic[len(req_prefix) :]
            if not action or "/" in action or self.on_bridge_request is None:
                return
            payload = self._decode_payload(msg.topic, msg.payload)
            if payload is None:
                return
            self.loop.call_soon_threadsafe(self.on_bridge_request, action, payload)
            return

        prefix = f"{self.cfg.base_topic}/"
        suffix = "/set"
        if not (msg.topic.startswith(prefix) and msg.topic.endswith(suffix)):
            return
        device_id = msg.topic[len(prefix) : -len(suffix)]
        if not device_id or "/" in device_id:
            return
        payload = self._decode_payload(msg.topic, msg.payload)
        if payload is None or not payload:
            if payload == {}:
                log.warning("ignored empty set payload on %s", msg.topic)
            return
        self.loop.call_soon_threadsafe(self.on_command, device_id, payload)

    @staticmethod
    def _decode_payload(topic: str, raw_bytes: bytes) -> dict[str, Any] | None:
        raw = raw_bytes.decode("utf-8", errors="replace").strip()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            log.warning("bad JSON payload on %s: %r", topic, raw[:120])
            return None
        if not isinstance(payload, dict):
            log.warning("ignored non-object payload on %s", topic)
            return None
        return payload
