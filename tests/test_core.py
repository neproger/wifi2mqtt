from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import types
import unittest
from typing import Any
from unittest.mock import patch

from wifi2mqtt.adapters.base import Adapter, AdapterError, announce_info
from wifi2mqtt.adapters.broadlink import BroadlinkAdapter, _decode_code
from wifi2mqtt.adapters.kasa import KasaAdapter
from wifi2mqtt.adapters.miio import MiioAdapter
from wifi2mqtt.adapters.tuya import TuyaAdapter
from wifi2mqtt.config import ConfigError, load_config, parse_config, save_config
from wifi2mqtt.mqtt import BRIDGE_ID, build_announce
from wifi2mqtt.service import DeviceRunner, Wifi2Mqtt


class FakeBridge:
    def __init__(self) -> None:
        self.announces: dict[str, Any] = {}
        self.states: dict[str, Any] = {}
        self.online_state: dict[str, bool] = {}
        self.online_history: list[bool] = []
        self.state_event = asyncio.Event()

    def announce(self, device_id: str, info: dict[str, Any]) -> None:
        self.announces[device_id] = info

    def state(self, device_id: str, values: dict[str, Any]) -> None:
        self.states[device_id] = values
        self.state_event.set()

    def online(self, device_id: str, online: bool) -> None:
        self.online_state[device_id] = online
        self.online_history.append(online)


class FakeAdapter(Adapter):
    name = "fake"

    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(cfg)
        self.connected = False
        self.closed = False
        self.value = True
        self.writes: list[dict[str, Any]] = []

    async def connect(self) -> None:
        self.connected = True

    def announce(self) -> dict[str, Any]:
        return announce_info(
            self.cfg,
            kind="switch",
            channels=[{"name": "state", "dir": "rw", "type": "b", "label": "Power"}],
        )

    async def read(self) -> dict[str, Any]:
        return {"state": self.value}

    async def write(self, values: dict[str, Any]) -> None:
        self.writes.append(values)
        if "state" in values:
            self.value = bool(values["state"])

    async def close(self) -> None:
        self.closed = True


class ConfigTests(unittest.TestCase):
    def test_valid_config_defaults(self) -> None:
        cfg = parse_config(
            {
                "mqtt": {"base_topic": "hae/devices/"},
                "devices": [{"id": "kasa-1", "adapter": "kasa", "host": "10.0.0.2"}],
            }
        )
        self.assertEqual(cfg.mqtt.base_topic, "hae/devices")
        dev = cfg.devices[0]
        self.assertEqual(dev["name"], "kasa-1")
        self.assertEqual(dev["poll_interval_s"], 5.0)
        self.assertEqual(dev["timeout_s"], 10.0)

    def test_rejects_bad_device_ids_and_duplicates(self) -> None:
        with self.assertRaises(ConfigError):
            parse_config({"devices": [{"id": "esp32-abcd", "adapter": "kasa", "host": "x"}]})
        with self.assertRaises(ConfigError):
            parse_config({"devices": [{"id": "bad/id", "adapter": "kasa", "host": "x"}]})
        with self.assertRaises(ConfigError):
            parse_config(
                {
                    "devices": [
                        {"id": "a", "adapter": "kasa", "host": "x"},
                        {"id": "a", "adapter": "kasa", "host": "y"},
                    ]
                }
            )

    def test_requires_adapter_host_and_sane_intervals(self) -> None:
        for dev in (
            {"id": "a", "host": "x"},
            {"id": "a", "adapter": "kasa"},
            {"id": "a", "adapter": "kasa", "host": "x", "poll_interval_s": 0},
            {"id": "a", "adapter": "kasa", "host": "x", "timeout_s": -1},
        ):
            with self.assertRaises(ConfigError):
                parse_config({"devices": [dev]})


class AnnounceTests(unittest.TestCase):
    def test_announce_contract(self) -> None:
        payload = build_announce(
            "kasa-1",
            "hae/devices",
            {
                "name": "Relay",
                "kind": "switch",
                "channels": [{"name": "state", "dir": "rw", "type": "b"}],
                "meta": {"bridge": "wifi2mqtt"},
            },
        )
        self.assertEqual(payload["source"], "mqtt")
        self.assertEqual(payload["state_topic"], "hae/devices/kasa-1/state")
        self.assertEqual(payload["set_topic"], "hae/devices/kasa-1/set")
        self.assertEqual(payload["availability_topic"], "hae/devices/kasa-1/online")
        self.assertEqual(payload["meta"], {"bridge": "wifi2mqtt"})
        self.assertFalse(payload["raw"])

    def test_save_config_roundtrip_owner_only(self) -> None:
        cfg = parse_config(
            {
                "mqtt": {"host": "127.0.0.1", "base_topic": "hae/devices"},
                "devices": [
                    {
                        "id": "tuya-1",
                        "adapter": "tuya",
                        "host": "10.0.0.9",
                        "dev_id": "d",
                        "local_key": "secret",
                        "channels": {"state": {"dp": 1, "dir": "rw", "type": "b"}},
                    }
                ],
            }
        )
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "config.yaml")
            save_config(path, cfg)
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
            loaded = load_config(path)
            self.assertEqual(loaded.devices[0]["local_key"], "secret")
            self.assertEqual(loaded.devices[0]["channels"]["state"]["dp"], 1)


class RunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_poll_command_and_shutdown(self) -> None:
        cfg = {
            "id": "dev1",
            "name": "Dev 1",
            "poll_interval_s": 0.05,
            "timeout_s": 0.5,
        }
        adapter = FakeAdapter(cfg)
        bridge = FakeBridge()
        runner = DeviceRunner(cfg, adapter, bridge, __import__("logging").getLogger("test"))
        task = asyncio.create_task(runner.run())
        await asyncio.wait_for(bridge.state_event.wait(), 1)
        self.assertIn("dev1", bridge.announces)
        self.assertEqual(bridge.states["dev1"], {"state": True})
        self.assertTrue(bridge.online_state["dev1"])

        bridge.state_event.clear()
        runner.submit({"state": False})
        await asyncio.wait_for(bridge.state_event.wait(), 1)
        self.assertEqual(adapter.writes, [{"state": False}])
        self.assertEqual(bridge.states["dev1"], {"state": False})

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(bridge.online_state["dev1"])
        self.assertTrue(adapter.closed)

    async def test_bad_command_keeps_device_online(self) -> None:
        cfg = {"id": "dev1", "name": "Dev 1", "poll_interval_s": 0.05, "timeout_s": 0.5}
        adapter = FakeAdapter(cfg)
        bridge = FakeBridge()
        runner = DeviceRunner(cfg, adapter, bridge, __import__("logging").getLogger("test"))
        task = asyncio.create_task(runner.run())
        await asyncio.wait_for(bridge.state_event.wait(), 1)

        class BadWrite(FakeAdapter):
            async def write(self, values: dict[str, Any]) -> None:
                raise AdapterError("bad channel")

        # swap write to fail; reading still keeps the device online
        adapter.write = BadWrite.write.__get__(adapter, FakeAdapter)  # type: ignore[method-assign]
        bridge.state_event.clear()
        runner.submit({"bogus": 1})
        await asyncio.wait_for(bridge.state_event.wait(), 1)
        self.assertTrue(bridge.online_state["dev1"])
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_read_failure_marks_offline(self) -> None:
        cfg = {"id": "dev1", "name": "Dev 1", "poll_interval_s": 0.05, "timeout_s": 0.5}
        adapter = FakeAdapter(cfg)
        calls = {"n": 0}

        async def flaky_read() -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 2:
                raise AdapterError("network down")
            return {"state": True}

        adapter.read = flaky_read  # type: ignore[method-assign]
        bridge = FakeBridge()
        runner = DeviceRunner(cfg, adapter, bridge, __import__("logging").getLogger("test"))
        task = asyncio.create_task(runner.run())
        await asyncio.wait_for(bridge.state_event.wait(), 1)
        for _ in range(50):
            if not bridge.online_state.get("dev1", True):
                break
            await asyncio.sleep(0.02)
        self.assertFalse(bridge.online_state["dev1"])
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task


class TuyaTests(unittest.IsolatedAsyncioTestCase):
    async def test_dp_mapping_scale_invert_and_write(self) -> None:
        class FakeTuyaDevice:
            def __init__(self, **kwargs: Any) -> None:
                self.kwargs = kwargs
                self.dps = {"1": 1, "19": 123, "20": True, "21": 10}
                self.set_calls: list[tuple[Any, Any]] = []

            def status(self) -> dict[str, Any]:
                return {"dps": self.dps}

            def set_value(self, dp: Any, value: Any) -> dict[str, Any]:
                self.set_calls.append((dp, value))
                self.dps[str(dp)] = value
                return {"dps": {str(dp): value}}

            def close(self) -> None:
                pass

        fake_mod = types.SimpleNamespace(Device=FakeTuyaDevice)
        old = sys.modules.get("tinytuya")
        sys.modules["tinytuya"] = fake_mod  # type: ignore[assignment]
        try:
            cfg = {
                "id": "tuya-1",
                "name": "Tuya",
                "host": "10.0.0.3",
                "dev_id": "dev",
                "local_key": "key",
                "version": 3.3,
                "poll_interval_s": 5,
                "timeout_s": 5,
                "channels": {
                    "state": {"dp": 1, "dir": "rw", "type": "b"},
                    "power": {"dp": 19, "dir": "r", "type": "i", "scale": 0.1},
                    "inverted": {"dp": 20, "dir": "r", "type": "b", "invert": True},
                    "setpoint": {"dp": 21, "dir": "rw", "type": "i", "scale": 1.5},
                },
            }
            adapter = TuyaAdapter(cfg)
            await adapter.connect()
            self.assertEqual(
                adapter.announce()["channels"][0]["name"], "state"
            )
            state = await adapter.read()
            self.assertEqual(
                state,
                {
                    "state": True,
                    "power": 12.3,
                    "inverted": False,
                    "setpoint": 15,
                },
            )
            await adapter.write({"state": False})
            dev = adapter._dev
            self.assertEqual(dev.set_calls, [("1", False)])
            await adapter.write({"setpoint": 30})
            self.assertEqual(dev.set_calls[-1], ("21", 20))
        finally:
            if old is None:
                sys.modules.pop("tinytuya", None)
            else:
                sys.modules["tinytuya"] = old


class KasaTests(unittest.IsolatedAsyncioTestCase):
    async def test_feature_mapping_and_write(self) -> None:
        class FakeType:
            def __init__(self, name: str) -> None:
                self.name = name

        class FakeFeature:
            def __init__(self, fid: str, name: str, ftype: str, value: Any) -> None:
                self.id = fid
                self.name = name
                self.type = FakeType(ftype)
                self.value = value
                self.unit = None
                self.set_values: list[Any] = []

            async def set_value(self, value: Any) -> None:
                self.set_values.append(value)
                self.value = value

        class FakeDev:
            alias = "Lamp"
            model = "HS220"

            def __init__(self) -> None:
                self.features = {
                    "state": FakeFeature("state", "State", "Switch", True),
                    "brightness": FakeFeature("brightness", "Brightness", "Number", 50),
                    "current_power": FakeFeature(
                        "current_power", "Power", "Sensor", 12.5
                    ),
                    "mode": FakeFeature("mode", "Mode", "Choice", "normal"),
                }

            async def update(self) -> None:
                pass

            async def disconnect(self) -> None:
                pass

        cfg = {"id": "kasa-1", "name": "Lamp", "host": "10.0.0.4", "poll_interval_s": 5}
        adapter = KasaAdapter(cfg)
        adapter._dev = FakeDev()
        adapter._build_features()
        info = adapter.announce()
        self.assertEqual(info["kind"], "light")
        names = [c["name"] for c in info["channels"]]
        self.assertEqual(names, ["state", "brightness", "current_power"])
        state = await adapter.read()
        self.assertEqual(state, {"state": True, "brightness": 50, "current_power": 12.5})
        await adapter.write({"state": False, "brightness": 75})
        self.assertEqual(adapter._dev.features["state"].set_values, [False])
        self.assertEqual(adapter._dev.features["brightness"].set_values, [75])
        with self.assertRaises(AdapterError):
            await adapter.write({"current_power": 1})


class FakeMqttBridge:
    def __init__(self) -> None:
        self.announces: dict[str, Any] = {}
        self.states: dict[str, Any] = {}
        self.online_state: dict[str, bool] = {}
        self.published: list[tuple[str, dict[str, Any]]] = []
        self.cleared: list[str] = []
        self.state_publishes = 0

    def announce(self, device_id: str, info: dict[str, Any]) -> None:
        self.announces[device_id] = info

    def state(self, device_id: str, values: dict[str, Any]) -> None:
        self.states[device_id] = values
        self.state_publishes += 1

    def online(self, device_id: str, online: bool) -> None:
        self.online_state[device_id] = online

    def publish_raw(self, topic: str, payload: dict[str, Any]) -> None:
        self.published.append((topic, payload))

    def clear_device(self, device_id: str) -> None:
        self.cleared.append(device_id)

    async def stop(self) -> None:
        pass


class BridgeControlTests(unittest.IsolatedAsyncioTestCase):
    async def test_add_remove_scan_bridge_protocol(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "config.yaml")
            cfg = parse_config({"devices": []})
            save_config(path, cfg)
            svc = Wifi2Mqtt(cfg, config_path=path)
            svc.loop = asyncio.get_running_loop()
            bridge = FakeMqttBridge()
            svc.bridge = bridge
            self.assertEqual(svc._bridge_announce()["meta"]["bridge"], "wifi2mqtt")

            with patch("wifi2mqtt.service.create_adapter", side_effect=lambda c: FakeAdapter(c)):
                await svc._handle_bridge_request(
                    "add",
                    {
                        "id": "req-1",
                        "device": {
                            "id": "test-plug-1",
                            "adapter": "kasa",
                            "name": "Plug",
                            "host": "10.0.0.5",
                        },
                    },
                )
            self.assertEqual(bridge.published[-1][0], "wifi2mqtt/bridge/response/add")
            self.assertEqual(bridge.published[-1][1]["status"], "ok")
            self.assertEqual(bridge.published[-1][1]["id"], "req-1")
            self.assertIn("test-plug-1", svc.tasks)
            self.assertEqual(bridge.states[BRIDGE_ID]["devices"], 1)
            reloaded = load_config(path)
            self.assertEqual(reloaded.devices[0]["id"], "test-plug-1")
            for _ in range(50):
                if "test-plug-1" in bridge.announces:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(bridge.announces["test-plug-1"]["meta"]["bridge"], "wifi2mqtt")

            await svc._handle_bridge_request(
                "rename",
                {"id": "req-r", "device_id": "test-plug-1", "name": "Новое имя"},
            )
            self.assertEqual(bridge.published[-1][1]["status"], "ok")
            self.assertEqual(load_config(path).devices[0]["name"], "Новое имя")

            await svc._handle_bridge_request(
                "remove", {"id": "req-2", "device_id": "test-plug-1"}
            )
            self.assertEqual(bridge.published[-1][0], "wifi2mqtt/bridge/response/remove")
            self.assertEqual(bridge.published[-1][1]["status"], "ok")
            self.assertEqual(bridge.cleared, ["test-plug-1"])
            self.assertEqual(load_config(path).devices, [])
            self.assertNotIn("test-plug-1", svc.tasks)

            async def fake_scan(timeout: float) -> list[dict[str, Any]]:
                return [{"adapter": "kasa", "host": "10.0.0.5"}]

            with patch("wifi2mqtt.service.scan_network", side_effect=fake_scan):
                await svc._handle_bridge_request("scan", {"id": "req-3", "timeout": 2})
            self.assertEqual(bridge.published[-1][0], "wifi2mqtt/bridge/response/scan")
            self.assertEqual(bridge.published[-1][1]["devices"][0]["host"], "10.0.0.5")

            await svc._handle_bridge_request(
                "add",
                {"id": "req-4", "device": {"id": BRIDGE_ID, "adapter": "kasa", "host": "x"}},
            )
            self.assertEqual(bridge.published[-1][1]["status"], "error")
            await svc.stop()

    async def test_bridge_heartbeat_republishes_state(self) -> None:
        svc = Wifi2Mqtt(parse_config({"devices": []}))
        bridge = FakeMqttBridge()
        svc.bridge = bridge
        with patch("wifi2mqtt.service.BRIDGE_HEARTBEAT_S", 0.02):
            task = asyncio.create_task(svc._heartbeat_loop())
            await asyncio.sleep(0.07)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertGreaterEqual(bridge.state_publishes, 2)
        self.assertEqual(bridge.states[BRIDGE_ID]["bridge_type"], "wifi2mqtt")


class MiioTests(unittest.IsolatedAsyncioTestCase):
    async def test_plug_channels_read_write(self) -> None:
        class FakeStatus:
            is_on = True
            usb_power = None
            load_power = 21.5
            temperature = 34
            led = True

        class FakeDev:
            def __init__(self) -> None:
                self.on_calls: list[str] = []
                self.led_calls: list[bool] = []

            def status(self) -> FakeStatus:
                return FakeStatus()

            def on(self) -> None:
                self.on_calls.append("on")

            def off(self) -> None:
                self.on_calls.append("off")

            def set_led(self, value: bool) -> None:
                self.led_calls.append(value)

        cfg = {"id": "miio-1", "name": "Plug", "host": "x", "token": "t", "poll_interval_s": 5}
        adapter = MiioAdapter(cfg)
        adapter._dev = FakeDev()
        adapter._build_channels(FakeStatus())
        names = [c["name"] for c in adapter.announce()["channels"]]
        self.assertEqual(names, ["state", "load_power", "temperature", "led"])
        self.assertEqual(
            await adapter.read(),
            {"state": True, "load_power": 21.5, "temperature": 34, "led": True},
        )
        await adapter.write({"state": False, "led": False})
        self.assertEqual(adapter._dev.on_calls, ["off"])
        self.assertEqual(adapter._dev.led_calls, [False])


class BroadlinkTests(unittest.IsolatedAsyncioTestCase):
    async def test_code_decoding(self) -> None:
        self.assertEqual(_decode_code("hex:260001"), b"\x26\x00\x01")
        self.assertEqual(_decode_code("b64:JgAB"), b"&\x00\x01")

    async def test_switch_get_state_fallback(self) -> None:
        class FakeDev:
            async def get_state(self) -> dict[str, Any]:
                return {"pwr": 1}

        cfg = {"id": "bl-1", "name": "BL", "host": "x", "poll_interval_s": 5}
        adapter = BroadlinkAdapter(cfg)
        adapter._dev = FakeDev()
        self.assertTrue(await adapter._read_switch())


if __name__ == "__main__":
    unittest.main()
