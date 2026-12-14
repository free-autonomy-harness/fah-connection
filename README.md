# fah-connection

Шина модулей FAH: event-store, канонический реестр модулей, console-view и
downstream-коннекторы. Точка входа события из базы и модулей —
`connectors/telegram/send.py`: workflow принимает `repository_dispatch` типа
`harness-event`, сначала пишет событие в `data/events.jsonl`, затем запускает
подписчиков из `modules.json`.

## Раскладка

```
modules.json                     # канонический реестр {version, modules: [...]}
module.yml                       # манифест модуля console (рядом с реестром)
connectors/telegram/
  module.yml                     # манифест модуля telegram
  send.py                        # top-level dispatch + consumer
modules/hello-export/
  module.yml                     # манифест эталонного модуля
  hello_export/events.py         # consume/healthcheck/main
fah_connection/
  bus.py                         # store-first publish + dispatch
  event_store.py                 # нормализация, канонический id, JSONL append
  manifest.py                    # строгая валидация module.yml
  registry.py                    # строгий разбор modules.json (v2 + legacy v1)
  migrate.py                     # миграция реестров inline/core-v1 -> v2
  modules.py                     # loader/prepare, memo, изоляция модулей
  executor.py                    # subprocess, таймаут, минимальный env
  console.py                     # console-consumer и UI-view реестра
data/events.jsonl                # event-store (append-only JSONL)
```

## Контракт события

`client_payload` должен быть JSON-объектом со следующими полями:

- `type` — обязательный тип события, например `daily_digest` или
  `publish_dispatched`;
- `title` — обязательный короткий заголовок;
- `detail` — необязательное описание (в хранилище сохраняется как пустая строка);
- `url` — необязательная ссылка (аналогично `detail`);
- `id` — необязательный идентификатор события;
- `run_id` — необязательный идентификатор запуска;
- `source` — необязательный источник события, например `daily` или `publish`.

Пример запроса `repository_dispatch`:

```json
{
  "event_type": "harness-event",
  "client_payload": {
    "type": "publish_dispatched",
    "title": "[fain] #43",
    "detail": "success via minimax",
    "url": "https://example.com/run/43",
    "id": "publish-43",
    "run_id": "run-43",
    "source": "publish"
  }
}
```

## Event-store и канонический id

`fah_connection.event_store.EventStore` валидирует payload и сохраняет только
разрешённые поля в `data/events.jsonl`. Каждая строка файла — отдельный JSON
объект со схемой:

```json
{
  "type": "publish_dispatched",
  "title": "[fain] #43",
  "detail": "success via minimax",
  "url": "https://example.com/run/43",
  "received_at": "2026-01-02T03:04:05.000Z",
  "source": "publish",
  "id": "publish-43",
  "run_id": "run-43"
}
```

Идентификатор события канонический (как `event_store._event_id` в core):

- `id` из payload, если передан;
- иначе `run:<run_id>:<type>`, если передан `run_id`;
- иначе `sha256:<hex>` от канонического JSON
  `{type, title, detail, url, source}` (`received_at` не входит).

Поэтому повтор события без `id`/`run_id` дедуплицируется: тот же контент даёт
тот же `sha256`, а разные события — разный. Запись атомарно защищена
lock-файлом: чтение, проверка идентификатора и append выполняются под одной
блокировкой. Некорректный payload не изменяет store; лишние поля и значения
секретов в JSONL не сохраняются.

Шина работает в порядке store-first: `EventBus.publish()` сначала завершает
append, затем читает сохранённый объект обратно и только после этого передаёт
его подписчикам. Ошибка одного модуля не откатывает запись и не мешает
следующим модулям. Console и Telegram являются только потребителями store.

Путь к хранилищу переопределяется переменной `FAH_EVENT_STORE`, путь к
реестру — `FAH_MODULES`. Workflow `integrations / telegram` запущен с
`permissions: contents: read`, поэтому append внутри GitHub Actions живёт
только на runner и не коммитится обратно; публикация durable store остаётся
follow-up (нужен `contents: write` + commit или внешнее хранилище).

## Реестр модулей

Канонический формат реестра — v2 (`fah_connection/registry.py`):

```json
{
  "version": 2,
  "modules": [
    {
      "name": "hello-export",
      "repo": "free-autonomy-harness/fah-connection",
      "manifest": "modules/hello-export/module.yml",
      "sha": "0123456789abcdef0123456789abcdef01234567",
      "enabled": true
    }
  ]
}
```

- `version` — целое `2` (v1 читается как legacy, см. «Версии и миграция»);
- `modules` — список записей: обязательные `name`, `repo`; опциональные
  `manifest`, `sha`, `enabled`;
- `repo` — `owner/name` GitHub-репозитория модуля;
- `manifest` — относительный путь к `module.yml`/`module.yaml` внутри
  репозитория модуля (по умолчанию `module.yml`); `..`, `.`, абсолютные пути,
  обратные слэши и NUL запрещены;
- `sha` — 40-hex коммит, к которому пинован модуль; отсутствие = не пинован,
  all-zero sha запрещён. В фазе B sha показывается (`--prepare`) и
  проверяется (`--require-sha`), а загрузка `repo@sha` из кэша — фаза C
  (`loader.py`);
- `enabled` — bool, по умолчанию `true`. Модуль исполняется, только если
  включён и в реестре, и в манифесте (fail-closed).

Неизвестные ключи, дубликаты `name` и `(repo, manifest)`, невалидные
`repo`/`sha`/`manifest`, невалидный JSON (включая дубликаты JSON-ключей) и
inline-записи (манифест внутри реестра) — ошибка. Одно задокументированное
отличие от core-валидатора: несколько модулей могут быть вендорены в один
репозиторий шины, поэтому `repo` не обязан быть уникальным (уникальны `name` и
пара `(repo, manifest)`).

### Версии и миграция

v1 (`{"version": 1, "modules": [{name, repo, manifest, enabled}]}`) читается
для совместимости: манифест локальный, рядом с реестром, `sha` в v1 запрещён;
загрузка v1 даёт `DeprecationWarning`. Inline-формат (поля
`kind`/`entrypoint`/`healthcheck` прямо в записи реестра) больше не
исполняется: `ModuleRegistry.load` падает с подсказкой мигратора.

`fah_connection/migrate.py` переводит реестр в v2:

```bash
python3 -m fah_connection.migrate --registry modules.json            # в stdout
python3 -m fah_connection.migrate --registry modules.json \
    --repo-map repo-map.json --sha-map sha-map.json --out modules.json --force
```

- inline → v2: обязателен `--repo-map` (`{name: owner/repo}`); inline-поля
  заменяются ссылкой на `module.yml` в репозитории модуля;
- `--sha-map` (`{name: 40hex}`) пиннит записи; без него — warning, а с
  `--strict` — ошибка;
- core-v1 → v2: `repo`/`manifest` сохраняются, `sha` берётся из `--sha-map`;
  локальные манифесты проверяются (битый/отсутствующий — ошибка);
- v2 идемпотентен; дубли `name` и `(repo, manifest)` после миграции —
  ошибка;
- `--dry-run` ничего не пишет; `--out` пишется атомарно (`os.replace`), и
  существующий файл перезаписывается только с `--force`.

### module.yml

Манифест модуля валидируется `fah_connection/manifest.py` по тому же
контракту ядра, что и `scripts/module_manifest.py` в core:

- обязательные `name`, `kind` (`connector`/`ui`/`workflow`), `entrypoint`,
  `healthcheck`; опциональные `enabled`, `subscribe`, `publish`,
  `required_secrets`;
- `entrypoint` — относительный posix-путь к существующему файлу **внутри
  каталога манифеста** (абсолютные пути, `..`, `./`-префикс, `\` и symlink за
  корень запрещены);
- `subscribe` — имена событий, разрешён хвостовой wildcard `telegram.*`;
  `publish` — только точные имена. Контракт ядра не допускает `subscribe:
  ["*"]`: новый тип события добавляется в `subscribe` манифестов
  console/telegram (или покрывается хвостовым wildcard, если у события есть
  namespace);
- `required_secrets` — только ИМЕНА переменных `[A-Z][A-Z0-9_]*`, без значений;
- `healthcheck` — `command` (shell-строка без `$`/backtick/переводов строк или
  `argv`), `http` (`url`, `expect_status`, `timeout_seconds`) или `tcp`
  (`host`, `port`, `timeout_seconds`).

Проверка и нормализованный вывод:

```bash
python3 -m fah_connection.manifest modules/hello-export/module.yml --json
python3 -m fah_connection.modules --registry modules.json
python3 -m fah_connection.modules --registry modules.json --prepare --offline
python3 -m fah_connection.modules --registry modules.json --require-sha
python3 -m fah_connection.modules --registry modules.json --health
```

`ModuleRegistry.prepare(loader)` мемоизирует загрузку: каждый манифест
читается один раз, `dispatch`/`healthchecks` принимают `loader` и готовят
записи сами. `--prepare` печатает `name/version/sha/source`, `--offline`
фиксирует запрет сети (в фазе B загрузчик и так локальный), `--require-sha`
требует sha у каждого включённого модуля.

## Исполнение модулей (изоляция)

Модуль не импортируется в процесс шины. Каждый entrypoint и healthcheck
запускается отдельным процессом (`fah_connection/executor.py`):

- `cwd` — каталог модуля (каталог его `module.yml`);
- таймаут: 30 с на entrypoint, 5 с на healthcheck (http/tcp — из манифеста);
- окружение процесса: только `PATH`, `LANG`, `LC_ALL`, `TZ`, `TMPDIR`,
  `PYTHONPATH` (каталог модуля + корень шины) и значения
  `required_secrets` этого модуля из окружения шины. Весь остальной environ
  родителя (токены других модулей, `EVENT_JSON`, пути store) не передаётся;
- healthcheck не получает `required_secrets` вообще;
- событие передаётся в stdin как JSON сохранённого события, а не сырого payload;
- коды выхода entrypoint: `0` — delivered, `3` — skipped (`consume` вернул
  `False`), остальные — error; таймаут — `timeout`;
- stdout/stderr модуля ретранслируются с маскировкой значений его секретов;
  текст ошибок не логируется;
- падение, таймаут или нездоровый healthcheck модуля дают статус в результате
  и не прерывают остальных. Ошибка самого реестра не откатывает append.

## hello-export

Эталонный модуль E2E-1 (`modules/hello-export/`): вендорен в шину (загрузчик
`repo@sha` из кэша появится в фазе C, `loader.py`).

- `hello_export/events.py`: `consume(event) -> bool` дописывает событие
  строкой JSONL в `FAH_HELLO_EXPORT_OUT` (или `data/hello-export.jsonl`) и
  возвращает `False` при ошибке записи; `healthcheck() -> bool` проверяет
  каталог экспорта; `main()` читает событие из stdin.
- `FAH_HELLO_EXPORT_OUT` объявлен в `required_secrets` манифеста: это не
  секрет, а обязательная переменная конфигурации, и контракт ядра передаёт
  модулю окружение только через имена `required_secrets`.

## Console-view

`fah_connection/console.py` генерирует массив карточек для UI из реестра:

```bash
python3 -m fah_connection.console --view --registry modules.json
```

Элемент массива: `name`, `kind`, `enabled`, `repo`, `manifest`, `sha`,
`source` (путь, откуда загружен манифест), `subscribe`, `publish`,
`required_secrets` (только имена), `healthcheck` (тип). Значения секретов в
view не попадают никогда.

## Telegram

`TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` читаются только из окружения,
которое workflow заполняет из GitHub Secrets. Токен попадает в URL Bot API,
но не выводится в stdout/stderr. При отсутствии секретов, `EVENT_JSON` или
stdin-события коннектор завершается с кодом 0 (skip). HTTP 429, 5xx и сетевые
ошибки повторяются с backoff (для 429 учитывается `retry_after`, не более
30 секунд). Недоступность Telegram не отменяет append, не блокирует console и
не роняет харнес.

Один и тот же `send.py` работает в двух ролях: top-level dispatch (когда задан
`EVENT_JSON` — append + рассылка) и модуль-подписчик шины (событие в stdin,
только `required_secrets` в окружении). Живая доставка требует secrets в
репозитории `free-autonomy-harness/fah-connection`; значения нельзя хранить
в `modules.json`, `module.yml`, `data/events.jsonl`, коде или логах.

## Локальная проверка

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s connectors/telegram -p 'test_*.py' -v
```

Тесты используют временные модули и mock HTTP/sleep: секретов и сети не
требуют. Зависимости: `requirements.txt` (PyYAML для строгого разбора
`module.yml`).
