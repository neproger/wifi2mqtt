# wifi2mqtt

**wifi2mqtt** — отдельный Python-сервис-мост между проприетарными Wi-Fi
устройствами и MQTT-интерфейсом умного дома HAE.

Сервис говорит с устройствами их локальными протоколами (через проверенные
библиотеки), а в MQTT публикует стандартные устройства HAE
(`hae/devices/<id>/announce`, `state`, `set`, `online/offline`). Ядро HAE при
этом не меняется и не обрастает зависимостями.

## Статус

На 2026-12-28 реализованы базовый сервис (конфиг, MQTT, per-device воркеры,
retry/offline, graceful stop) и адаптеры:

- `kasa` (TP-Link Kasa/Tapo, `python-kasa`);
- `miio` (Xiaomi miIO: plug/powerstrip/yeelight/philips, `python-miio`);
- `broadlink` (SP/MP1/BG1-реле и RM-пульты с командами, `python-broadlink`);
- `tuya` (Tuya local по маппингу DP, `tinytuya`).

Сервис также публикует координатор `wifi2mqtt` (Wi-Fi мост) и принимает
команды `scan`/`add`/`remove` через `wifi2mqtt/bridge/request/*` — HAE
показывает карточку Wi-Fi моста с подключением устройств, сканом и вводом
ключей без отдельного HTTP API на wifi2mqtt. Python 3.14.4 и отдельный venv
`~/wifi2mqtt-venv` уже подготовлены на MI8. Реальные устройства ещё не
проверялись.

## Структура

```
wifi2mqtt/
  docs/            архитектура, контракт MQTT/HAE, адаптеры, эксплуатация
  wifi2mqtt/       Python-пакет сервиса (config, mqtt, service, adapters/)
  tests/           unit-тесты (unittest)
  config.example.yaml
  pyproject.toml
```

## Запуск

```bash
python -m pip install -e '.[all]'   # или нужный extra: .[kasa] ...
cp config.example.yaml config.yaml  # chmod 600, заполнить устройства
python -m wifi2mqtt --config config.yaml
python -m unittest discover -s tests -v
```

## Принципы

- локальное управление в приоритете; облако — только если локального протокола нет;
- без HA-фреймворка и без копирования/вендоринга чужого кода и лицензий;
- минимум зависимостей: базовый MQTT/конфиг + библиотека конкретного протокола;
- секреты — только в локальном конфиге (права 600), не в git и не в логах.
