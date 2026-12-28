"""Xiaomi miIO adapter on top of python-miio high-level device classes."""

from __future__ import annotations

import asyncio
from typing import Any

from .base import Adapter, AdapterError, announce_info, channel, clean_number


def _make_channel(name: str, direction: str, ctype: str, label: str) -> dict[str, Any]:
    return channel(name, direction, ctype, label)


class MiioAdapter(Adapter):
    name = "miio"

    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(cfg)
        self._dev: Any = None
        self._driver = str(cfg.get("driver") or "plug")
        self._channels: list[dict[str, Any]] = []
        self._kind = "switch"

    def _create_device(self) -> Any:
        import miio

        host = str(self.cfg["host"])
        token = self.cfg.get("token")
        if not token:
            raise AdapterError("miio token is required")
        driver = self._driver
        if driver == "plug":
            cls = miio.ChuangmiPlug
        elif driver == "powerstrip":
            cls = miio.PowerStrip
        elif driver == "yeelight":
            from miio.integrations.light.yeelight import Yeelight

            cls = Yeelight
        elif driver in ("philips", "philips_bulb"):
            from miio.integrations.light.philips import PhilipsBulb

            cls = PhilipsBulb
        elif driver in ("philips_white", "philips_white_bulb"):
            from miio.integrations.light.philips import PhilipsWhiteBulb

            cls = PhilipsWhiteBulb
        else:
            raise AdapterError(f"unknown miio driver '{driver}'")
        kwargs = {"ip": host, "token": str(token)}
        if driver in ("plug", "powerstrip"):
            kwargs["timeout"] = self.timeout_s
        try:
            return cls(**kwargs)
        except TypeError:
            kwargs.pop("timeout", None)
            return cls(**kwargs)

    async def _call(self, func: Any, *args: Any) -> Any:
        return await asyncio.to_thread(func, *args)

    async def connect(self) -> None:
        try:
            import miio  # noqa: F401
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterError("python-miio is not installed") from exc
        self._dev = await self._call(self._create_device)
        try:
            status = await self._call(self._dev.status)
        except Exception as exc:
            raise AdapterError(f"miio status failed: {exc}") from exc
        self._build_channels(status)

    def _build_channels(self, status: Any) -> None:
        driver = self._driver
        channels: list[dict[str, Any]] = []

        def has_attr(name: str) -> bool:
            try:
                return getattr(status, name) is not None
            except Exception:
                return False

        if driver in ("plug", "powerstrip"):
            self._kind = "switch"
            channels.append(_make_channel("state", "rw", "b", "Питание"))
            if driver == "plug":
                if has_attr("usb_power"):
                    channels.append(_make_channel("usb", "rw", "b", "USB"))
                if has_attr("load_power"):
                    channels.append(_make_channel("load_power", "r", "i", "Мощность, Вт"))
                if has_attr("temperature"):
                    channels.append(_make_channel("temperature", "r", "i", "Температура, °C"))
                if has_attr("led"):
                    channels.append(_make_channel("led", "rw", "b", "Индикатор"))
            else:
                for name, label in (
                    ("load_power", "Мощность, Вт"),
                    ("voltage", "Напряжение, В"),
                    ("current", "Ток, А"),
                    ("power_factor", "Коэффициент мощности"),
                    ("temperature", "Температура, °C"),
                    ("power_price", "Цена кВт·ч"),
                ):
                    if has_attr(name):
                        channels.append(_make_channel(name, "r", "i", label))
                if has_attr("led"):
                    channels.append(_make_channel("led", "rw", "b", "Индикатор"))
            self._channels = channels
            return

        self._kind = "light"
        channels.append(_make_channel("state", "rw", "b", "Включено"))
        if hasattr(status, "brightness"):
            channels.append(_make_channel("brightness", "rw", "i", "Яркость"))
        if driver in ("philips", "philips_bulb"):
            if hasattr(status, "color_temperature"):
                channels.append(_make_channel("color_temp", "rw", "i", "Цветовая температура"))
        elif driver not in ("philips_white", "philips_white_bulb") and hasattr(status, "color_temp"):
            channels.append(_make_channel("color_temp", "rw", "i", "Цветовая температура"))
        self._channels = channels

    def announce(self) -> dict[str, Any]:
        vendor = "Xiaomi"
        model = self.cfg.get("model") or ""
        try:
            model = model or str(getattr(self._dev, "model", "") or "")
        except Exception:
            pass
        if self._driver == "yeelight":
            vendor = "Yeelight"
        elif self._driver.startswith("philips"):
            vendor = "Philips"
        elif self._driver == "plug":
            vendor = "Chuangmi"
        return announce_info(
            self.cfg,
            kind=self._kind,
            channels=self._channels,
            vendor=vendor,
            model=model,
        )

    async def read(self) -> dict[str, Any]:
        try:
            status = await self._call(self._dev.status)
        except Exception as exc:
            raise AdapterError(f"miio status failed: {exc}") from exc
        state: dict[str, Any] = {}
        for ch in self._channels:
            name = ch["name"]
            if name == "state":
                value = getattr(status, "is_on", None)
                if value is None:
                    value = getattr(status, "power", None)
                if value is not None:
                    state[name] = bool(value)
            elif name == "usb":
                value = getattr(status, "usb_power", None)
                if value is not None:
                    state[name] = bool(value)
            elif name == "led":
                value = getattr(status, "led", None)
                if value is not None:
                    state[name] = bool(value)
            elif name == "color_temp":
                value = getattr(status, "color_temp", None)
                if value is None:
                    value = getattr(status, "color_temperature", None)
                num = clean_number(value)
                if num is not None:
                    state[name] = num
            else:
                value = getattr(status, name, None)
                num = clean_number(value)
                if num is not None:
                    state[name] = num
        return state

    async def write(self, values: dict[str, Any]) -> None:
        known = {c["name"]: c for c in self._channels}
        for key, raw in values.items():
            ch = known.get(key)
            if ch is None:
                raise AdapterError(f"unknown channel '{key}'")
            if ch["dir"] == "r":
                raise AdapterError(f"channel '{key}' is read-only")
            try:
                await self._apply(key, raw)
            except Exception as exc:
                raise AdapterError(f"set {key} failed: {exc}") from exc

    async def _apply(self, key: str, raw: Any) -> None:
        dev = self._dev
        if key == "state":
            await self._call(dev.on if bool(raw) else dev.off)
        elif key == "usb":
            await self._call(dev.usb_on if bool(raw) else dev.usb_off)
        elif key == "led":
            setter = getattr(dev, "set_led", None) or getattr(dev, "set_wifi_led", None)
            if setter is None:
                raise AdapterError("LED control is not supported")
            await self._call(setter, bool(raw))
        elif key == "brightness":
            await self._call(dev.set_brightness, int(raw))
        elif key == "color_temp":
            setter = getattr(dev, "set_color_temp", None) or getattr(
                dev, "set_color_temperature", None
            )
            if setter is None:
                raise AdapterError("color temperature is not supported")
            await self._call(setter, int(raw))
        else:
            raise AdapterError(f"channel '{key}' is read-only")

    async def close(self) -> None:
        self._dev = None
