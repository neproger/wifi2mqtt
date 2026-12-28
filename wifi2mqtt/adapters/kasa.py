"""TP-Link Kasa / Tapo adapter on top of python-kasa."""

from __future__ import annotations

from typing import Any

from .base import Adapter, AdapterError, announce_info, channel, clean_number


def _type_name(feature: Any) -> str:
    ftype = getattr(feature, "type", None)
    return str(getattr(ftype, "name", ftype))


def _feature_id(feature: Any) -> str:
    return str(getattr(feature, "id", "") or "")


class KasaAdapter(Adapter):
    name = "kasa"

    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(cfg)
        self._dev: Any = None
        self._features: dict[str, Any] = {}
        self._channels: list[dict[str, Any]] = []
        self._kind = "switch"

    async def connect(self) -> None:
        try:
            import kasa
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterError("python-kasa is not installed") from exc

        host = str(self.cfg["host"])
        timeout = self.timeout_s
        username = self.cfg.get("username") or ""
        password = self.cfg.get("password") or ""
        kwargs: dict[str, Any] = {}
        if username or password:
            try:
                from kasa import Credentials, DeviceConfig
            except ImportError as exc:
                raise AdapterError("python-kasa DeviceConfig missing") from exc
            dcfg_kwargs: dict[str, Any] = {
                "host": host,
                "timeout": timeout,
                "credentials": Credentials(str(username), str(password)),
            }
            if self.cfg.get("port"):
                dcfg_kwargs["port_override"] = int(self.cfg["port"])
            kwargs["config"] = DeviceConfig(**dcfg_kwargs)
        else:
            kwargs["host"] = host
            if self.cfg.get("port"):
                dcfg_kwargs = {"host": host, "timeout": timeout, "port_override": int(self.cfg["port"])}
                kwargs = {"config": kasa.DeviceConfig(**dcfg_kwargs)}

        self._dev = await kasa.Device.connect(**kwargs)
        await self._dev.update()
        self._build_features()

    def _feature_items(self) -> list[Any]:
        features = self._dev.features
        if isinstance(features, dict):
            return list(features.values())
        if isinstance(features, (list, tuple)):
            return list(features)
        return []

    def _build_features(self) -> None:
        self._features = {}
        channels: list[dict[str, Any]] = []
        has_light = False
        has_switch = False
        for feature in self._feature_items():
            fid = _feature_id(feature)
            if not fid:
                continue
            ftype = _type_name(feature)
            if ftype == "Action":
                continue
            if ftype == "Switch":
                direction, ctype = "rw", "b"
                has_switch = True
            elif ftype == "BinarySensor":
                direction, ctype = "r", "b"
            elif ftype == "Number":
                direction, ctype = "rw", "i"
            elif ftype == "Sensor":
                value = self._safe_value(feature)
                if not isinstance(value, (int, float)) or isinstance(value, bool):
                    continue
                direction, ctype = "r", "i"
            else:
                # Choice/Unknown values are strings; HAE channels are bool/int.
                continue

            if fid in self._features:
                continue
            self._features[fid] = (feature, direction, ctype)
            label = str(getattr(feature, "name", "") or fid)
            try:
                unit = getattr(feature, "unit", None)
            except Exception:
                unit = None
            if unit:
                label = f"{label}, {unit}"
            if fid in ("brightness", "color_temp") or "light" in fid.lower():
                has_light = True
            channels.append(channel(fid, direction, ctype, label))

        if has_light:
            self._kind = "light"
        elif has_switch:
            self._kind = "switch"
        else:
            self._kind = "sensor"
        self._channels = channels

    def _safe_value(self, feature: Any) -> Any:
        try:
            return feature.value
        except Exception:
            return None

    def announce(self) -> dict[str, Any]:
        alias = ""
        model = ""
        try:
            alias = str(getattr(self._dev, "alias", "") or "")
            model = str(getattr(self._dev, "model", "") or "")
        except Exception:
            pass
        info = announce_info(
            self.cfg,
            kind=self._kind,
            channels=self._channels,
            vendor=str(self.cfg.get("vendor") or "TP-Link"),
            model=str(self.cfg.get("model") or model),
        )
        if "name" not in self.cfg and alias:
            info["name"] = alias
        return info

    async def read(self) -> dict[str, Any]:
        await self._dev.update()
        return self._collect_state()

    def _collect_state(self) -> dict[str, Any]:
        state: dict[str, Any] = {}
        for fid, (feature, _direction, ctype) in self._features.items():
            value = self._safe_value(feature)
            if ctype == "b":
                if value is None:
                    continue
                state[fid] = bool(value)
            else:
                num = clean_number(value)
                if num is not None:
                    state[fid] = num
        return state

    async def write(self, values: dict[str, Any]) -> None:
        for key, raw in values.items():
            entry = self._features.get(key)
            if entry is None:
                raise AdapterError(f"unknown channel '{key}'")
            feature, direction, ctype = entry
            if direction == "r":
                raise AdapterError(f"channel '{key}' is read-only")
            if ctype == "b":
                value: Any = bool(raw)
            else:
                try:
                    num = float(raw)
                except (TypeError, ValueError) as exc:
                    raise AdapterError(f"channel '{key}' expects a number") from exc
                value = int(num) if num.is_integer() else num
            try:
                await feature.set_value(value)
            except Exception as exc:
                raise AdapterError(f"set {key} failed: {exc}") from exc

    async def close(self) -> None:
        if self._dev is not None:
            try:
                await self._dev.disconnect()
            except Exception:
                pass
            self._dev = None
