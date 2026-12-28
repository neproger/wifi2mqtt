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
ключей без отдельного HTTP API на wifi2mqtt. Python 3.14.4 установлен на
MI8; окружение проекта — локальная папка `.venv/` (создаётся
`scripts/setup-venv.sh`, в git не коммитится). Реальные устройства ещё не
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

Окружение живёт внутри проекта — `.venv/` (в git не попадает, параметры
зависимостей — в `pyproject.toml` и `config.example.yaml`):

```bash
# Debian/Ubuntu: для сборки netifaces (python-miio) нужны заголовки Python
# sudo apt-get install -y python3-dev
./scripts/setup-venv.sh             # создать .venv и поставить -e '.[all]'
cp config.example.yaml config.yaml  # chmod 600, устройства добавляются из UI HAE или вручную
.venv/bin/python -m wifi2mqtt --config config.yaml
.venv/bin/python -m unittest discover -s tests -v
```

`deploy/up.sh` HAE автоматически подхватывает соседний `../wifi2mqtt`, если в
нём есть `.venv` и `config.yaml` (создаёт минимальный конфиг из
`config.example.yaml`, если файла нет), и добавляет процесс в process-compose.

## Принципы

- локальное управление в приоритете; облако — только если локального протокола нет;
- без HA-фреймворка и без копирования/вендоринга чужого кода и лицензий;
- минимум зависимостей: базовый MQTT/конфиг + библиотека конкретного протокола;
- секреты — только в локальном конфиге (права 600), не в git и не в логах.
