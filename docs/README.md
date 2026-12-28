# wifi2mqtt — архитектура, адаптеры и эксплуатация

Состояние на **2026-12-28**: реализован базовый сервис и первые адаптеры
`kasa`, `miio`, `broadlink`, `tuya`; HAE-контракт по MQTT не менялся.

## 1. Цель

Подключать к HAE проприетарные Wi-Fi устройства (Tuya, Kasa/Tapo, miIO,
Broadlink, eWeLink и т.п.) через отдельный Python-сервис **wifi2mqtt**, не
меняя ядро `hae-core` и не превращая его в зоопарк протоколов.

```
Wi-Fi устройство
      │ локальный протокол (TCP/UDP/библиотека)
      ▼
wifi2mqtt (Python, отдельный venv)
      │ MQTT (loopback broker HAE)
      ▼
hae-core (source: mqtt) → устройства, сценарии, дашборд, история, MCP
```

## 2. Границы ответственности

**HAE (`hae-core`)** уже умеет:
- принимать retained-анонс `hae/devices/<id>/announce` с `source: "mqtt"`;
- хранить состояние устройства, писать историю и события;
- отправлять команды в `set_topic` JSON-объектом;
- вычислять presence по `availability` и TTL;
- работать со сценариями, дашбордом и MCP без знания о бренде.

**wifi2mqtt** отвечает только за:
1. настройки устройств (IP, адаптер, ключи/токены, интервал опроса);
2. локальное подключение к устройству и опрос/подписку;
3. преобразование состояния в HAE-каналы и публикацию в MQTT;
4. приём `set`-команд из MQTT и отправку их устройству;
5. `online/offline`, retry/backoff, таймауты, логирование без секретов.

**Не делаем:** HA-фреймворк, entity registry, config flow HA, вендоринг
исходников/лицензий HA. Используем только библиотеки протоколов как pip-
зависимости (их лицензии остаются у пакетов; в репозиторий код не копируем).

## 3. Контракт с HAE по MQTT

MQTT-брокер HAE слушает `127.0.0.1:1883`. Сервис работает на том же хосте
(MI8) и подключается локально.

Для каждого устройства адаптер публикует retained-анонс:

```json
{
  "source": "mqtt",
  "name": "Реле освещения",
  "kind": "switch",
  "vendor": "TP-Link",
  "model": "Kasa HS100",
  "description": "...",
  "channels": [
    {"name": "state", "dir": "rw", "type": "b", "label": "Питание"},
    {"name": "power", "dir": "r", "type": "i", "label": "Мощность"}
  ],
  "state_topic": "hae/devices/<id>/state",
  "set_topic": "hae/devices/<id>/set",
  "availability_topic": "hae/devices/<id>/online",
  "raw": false
}
```

Топики:
- `hae/devices/<id>/announce` — retained JSON выше;
- `hae/devices/<id>/state` — retained JSON-объект состояния (HAE мержит по
  ключам);
- `hae/devices/<id>/set` — HAE публикует сюда `{канал: значение}`;
- `hae/devices/<id>/online` — retained `online` / `offline`.

Правила:
- `id` стабильный, `[A-Za-z0-9_.-]{1,64}`, не начинается с `esp32-`, лучше с
  префиксом бренда (`kasa-...`, `tuya-...`);
- каналы HAE — только `b` (bool) и `i` (int/число); строковые/enum-свойства
  адаптеры пока не публикуют;
- `raw` всегда `false`: команды идут JSON-объектом;
- секреты в announce/state никогда не попадают.

Сервис кэширует announce/state/online и переопубликовывает их после
переподключения к MQTT. При недоступности устройства публикуется `offline`,
при восстановлении — `online` и актуальное состояние. Managed-устройства
получают `meta: {"bridge": "wifi2mqtt"}`, чтобы HAE знал, что удаление нужно
отправить в wifi2mqtt.

### 3.1. Wi-Fi мост и управление по MQTT

Сервис дополнительно публикует координатор-устройство **`wifi2mqtt`**:

- `hae/devices/wifi2mqtt/announce` — `kind: "coordinator"`,
  `meta: {"bridge": "wifi2mqtt", "version": "..."}`, без каналов;
- `hae/devices/wifi2mqtt/state` — `{"bridge_type":"wifi2mqtt","version":"...","devices":N}`;
- `hae/devices/wifi2mqtt/online` — `online` / `offline`.

Оркестрация (скан, добавление, удаление) идёт **только через MQTT**, без HTTP
на стороне wifi2mqtt:

- запрос: `wifi2mqtt/bridge/request/<action>` (JSON с полем `id`);
- ответ: `wifi2mqtt/bridge/response/<action>` (`{"id": ..., "status": "ok"|"error", ...}`);
- действия:
  - `scan` `{timeout?}` → `{"status":"ok","devices":[{adapter,host,name,vendor,model,needs?,dev_id?,protocol_version?}]}`
    (Kasa/Tapo discovery, Broadlink discovery, Tuya UDP scan; miIO добавляется вручную с token);
  - `add` `{"device":{...}}` → валидирует конфиг устройства, сохраняет его в
    `config.yaml` (атомарно, chmod 600), запускает воркер, отвечает
    `{"status":"ok","device_id":"..."}`; тот же `id` заменяет устройство;
  - `remove` `{"device_id":"..."}` → отменяет воркер, убирает из конфига,
    очищает retained announce/state/online;
  - `rename` `{"device_id":"...","name":"..."}` → обновляет имя в
    `config.yaml`, чтобы переименование из HAE не сбрасывалось при
    переподключении/рестарте.

HAE публикует запросы по этим топикам через свои REST-ручки
`/api/wifi/scan` и `/api/wifi/add` и коррелирует ответ по `id`; на карточке
Wi-Fi моста в UI есть кнопка «Подключить устройство». Секреты (token,
local_key, пароль) идут из UI HAE до wifi2mqtt по loopback MQTT и не
сохраняются в HAE.

## 4. Сервис и рантайм

- **Python**: глобально на MI8 установлен `Python 3.14.4`, `pip 25.1.1`.
- **venv внутри проекта**: `.venv/` в папке `wifi2mqtt` (не коммитится,
  `.gitignore`); создаётся/обновляется `./scripts/setup-venv.sh`, который
  ставит проект с extras `.[all]` (`paho-mqtt 2.2.0`, `PyYAML 6.0.5`,
  `python-kasa 0.13.0`, `python-miio 0.5.12`, `python-broadlink 1.0.6`,
  `tinytuya 1.22.0`). Отдельные адаптеры можно ставить `pip install -e '.[kasa]'`
  и т.п.; системный Python остаётся чистым. Зависимости и параметры
  зафиксированы в `pyproject.toml` (в git). На Debian/Ubuntu для сборки
  `netifaces` (зависимость `python-miio`) нужен пакет `python3-dev` —
  `sudo apt-get install -y python3-dev` (скрипт проверяет наличие `Python.h`).
- **Запуск**: `.venv/bin/python -m wifi2mqtt --config config.yaml`;
  проверка конфига — `--check-config`. Путь к конфигу нужен для сохранения
  устройств, добавленных через Wi-Fi мост в HAE.
- **Конфиг**: `config.yaml` рядом с сервисом (chmod 600, в `.gitignore`),
  минимальный шаблон с `devices: []` и примерами в комментариях —
  `config.example.yaml`.
- **Жизненный цикл**:
  - MQTT-клиент paho с переподключением (1…30 с), QoS 1, retained announce/
    state/online; координатор `wifi2mqtt` каждые 10 с переопубликовывает
    state (heartbeat), чтобы HAE не помечал мост offline по TTL;
  - отдельная asyncio-задача на устройство; подключение/опрос/команды
    сериализованы, чтобы не дёргать устройство параллельно;
  - таймаут на connect/read/write (`timeout_s`, по умолчанию 10 с);
  - ошибка чтения → `offline`, закрытие клиента, backoff 1…30 с, затем
    повторный connect и announce;
  - ошибка команды (например, неверный канал) логируется, устройство остаётся
    online;
  - после команды состояние перечитывается сразу, не ждём poll;
  - корректное завершение по SIGTERM/SIGINT: `offline` и disconnect;
  - логи в stdout без паролей/токенов.
- **Развёртывание**: процесс `wifi2mqtt` добавлен в `deploy/process-compose.yaml`
  HAE: соседняя папка `../wifi2mqtt`, запуск
  `.venv/bin/python -m wifi2mqtt --config config.yaml` (через `WIFI2MQTT_CMD`),
  лог в `data/wifi2mqtt.log` (источник «Wi-Fi мост» в разделе «Логи»).
  `deploy/up.sh` сам создаёт `config.yaml` из `config.example.yaml` (chmod 600),
  если его нет, и отключает процесс, если отсутствует `.venv` или конфиг.

## 5. Адаптеры

| Адаптер | Библиотека | Что поддержано | Ограничения |
|---|---|---|---|
| `kasa` | `python-kasa` 0.13 | Kasa/Tapo: все `Switch`/`Number`/numeric `Sensor`/`BinarySensor` features автоматически (`state`, `brightness`, `color_temp`, мощность и т.п.) | `Choice`/`Action` и строковые сенсоры не публикуются; новые Tapo/Kasa требуют TP-Link cloud-креды и Third-Party Compatibility |
| `miio` | `python-miio` 0.5.12 | драйверы `plug` (ChuangmiPlug), `powerstrip`, `yeelight`, `philips_bulb`, `philips_white_bulb` | остальные классы miio (пылесосы, кондиционеры, IR и т.п.) — добавлять отдельными драйверами |
| `broadlink` | `python-broadlink` 1.0.6 | SP/MP1/BG1-реле (SP4/SP2/MP1, датчики SP4), RM-пульты через именованные `commands` (hex/base64) | learned-коды/IR-обучение через UI пока нет; MP1 — 4 розетки `s1..s4`; SP1 без чтения состояния — write-only |
| `tuya` | `tinytuya` 1.22.0 | любые Wi-Fi Tuya по явному маппингу DP в `channels` (`dir`, `type`, `scale`, `invert`); версии 3.1–3.5 | нужен `dev_id` + `local_key`, DP-маппинг пишется вручную; enum/string DPs не поддержаны |

Планируемые/будущие направления: eWeLink/Sonoff (локальные модели и/или
облачный API), более широкие miio-драйверы, Tuya DP discovery/подсказки,
Broadlink learn, discovery (zeroconf/SSDP) и UI настройки.

### Примеры конфигурации

Полный пример — в `config.example.yaml`. Кратко:

```yaml
mqtt:
  host: 127.0.0.1
  port: 1883

devices:
  - id: kasa-plug-1
    adapter: kasa
    host: 192.168.1.50
    # username/password/port — для новых Tapo/Kasa
  - id: miio-plug-1
    adapter: miio
    host: 192.168.1.51
    token: "0123456789abcdef0123456789abcdef"
    driver: plug
  - id: broadlink-plug-1
    adapter: broadlink
    host: 192.168.1.52
  - id: tuya-plug-1
    adapter: tuya
    host: 192.168.1.54
    dev_id: "..."
    local_key: "..."
    version: 3.3
    channels:
      state: {dp: 1, dir: rw, type: b}
      power: {dp: 19, dir: r, type: i, scale: 0.1}
```

## 6. Как добавить новый адаптер

1. Создать `wifi2mqtt/adapters/<name>.py` с классом, наследующим `Adapter`
   (`connect`, `announce`, `read`, `write`, `close`).
2. Библиотеку импортировать лениво внутри `connect`, чтобы сервис работал без
   установленных чужих пакетов.
3. Блокирующие библиотеки вызывать через `asyncio.to_thread`.
4. Каналы отдавать через `channel(name, dir, type, label)`; значения состояния —
   только `bool`/числа; запись принимать словарём `{channel: value}`.
5. Зарегистрировать адаптер в `wifi2mqtt/adapters/__init__.py` и добавить
   optional-dependency в `pyproject.toml`.
6. Добавить хотя бы один unit-тест маппинга/записи.

Эталон логики — интеграции Home Assistant (coordinator + нормализация в
сущности), но без HA-фреймворка.

## 7. Тесты и проверка

```bash
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m wifi2mqtt --config config.example.yaml --check-config
```

Покрыты: валидация конфига, MQTT-анонс, цикл connect/poll/set/offline/stop,
маппинг Kasa features и Tuya DP (scale/invert). Реальные устройства на
момент написания кода не проверялись — только после появления в сети.

## 8. Безопасность и чистка

- сервис слушает только локальную сеть/loopback MQTT; наружу не публикует;
- секреты только в `config.yaml` (600), не в логах;
- не коммитим пароли, токены, локальные ключи и `config.yaml`;
- не вендорим чужие исходники и не добавляем лишние лицензии/зависимости:
  базовые зависимости — `paho-mqtt`, `PyYAML`; протокольная библиотека
  ставится только под конкретный адаптер.
