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
  durable_store.py               # durable commit+push event-store для GitHub Actions
  event_store.schema.json        # машиночитаемое зеркало контракта fah-event/v1
  manifest.py                    # строгая валидация module.yml
  modules.py                     # валидация modules.json + изоляция модулей
  executor.py                    # subprocess, таймаут, минимальный env
  console.py                     # console-consumer и UI-view реестра
data/events.jsonl                # event-store (append-only JSONL)
```

## Контракт события

`client_payload` должен быть JSON-объектом со следующими полями:

- `type` — обязательный тип события, например `daily_digest` или
  `publish_dispatched`;
- `title` — обязательный короткий заголовок;
- `schema` — необязательный маркер контракта `fah-event/v1`; чужая версия
  отклоняется (`EventValidationError`);
- `detail` — необязательное описание (в хранилище сохраняется как пустая строка);
- `url` — необязательная ссылка (аналогично `detail`);
- `id` — необязательный идентификатор события;
- `run_id` — необязательный идентификатор запуска: **положительное целое**
  (JSON number или decimal string). Значение приводится к канонической
  десятичной строке без ведущих нулей; `"abc"`, дробное, отрицательное, ноль
  и bool отклоняются (`EventValidationError`);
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
    "run_id": "43",
    "source": "publish"
  }
}
```

## Event-store и канонический id

`fah_connection.event_store.EventStore` валидирует payload и сохраняет только
разрешённые поля в `data/events.jsonl`. Каждая строка файла — отдельный JSON
объект формата `fah-event/v1`:

```json
{
  "schema": "fah-event/v1",
  "type": "publish_dispatched",
  "title": "[fain] #43",
  "detail": "success via minimax",
  "url": "https://example.com/run/43",
  "received_at": "2026-01-02T03:04:05.000Z",
  "source": "publish",
  "id": "publish-43",
  "run_id": "43"
}
```

- `received_at` — метка записи, строгий ISO-8601 UTC с суффиксом `Z`
  (`2026-01-02T03:04:05Z`, дробная часть 1–6 цифр). Формат проверяется и при
  записи, и при чтении: мусорная строка — `EventValidationError` на записи и
  `EventStoreError` на чтении.
- `run_id` хранится нормализованным: положительное целое в виде десятичной
  строки без ведущих нулей.
- Исторические записи старого writer'а (без `schema`, `id` и/или
  `received_at`) остаются читаемыми: отсутствие этих полей не ошибка, но
  присутствующий `received_at` обязан быть валидным.

Идентификатор события канонический (как `event_store._event_id` в core):

- `id` из payload, если передан;
- иначе `run:<run_id>:<type>`, если передан `run_id`;
- иначе `sha256:<hex>` от канонического JSON
  `{type, title, detail, url, source}` (`received_at` не входит).

Поэтому повтор события без `id`/`run_id` дедуплицируется: тот же контент даёт
тот же `sha256`, а разные события — разный. Legacy-запись без `id` получает
стабильный производный ключ из `run_id`+event+`received_at`+payload-hash: она не
схлопывается с другим legacy-событием, но повтор той же записи считается тем же
событием (в том числе для delivery-ledger). Доступ к файлу защищён flock:
читатели (`read_events`) держат `LOCK_SH`, а проверка идентификатора и append
идут под `LOCK_EX`. Перед append проверяется завершающий newline (недостающий
разделитель дописывается), а незавершённая последняя строка после сбоя
писателя карантинится в `events.jsonl.quarantine` и отрезается до последней
валидной строки с fsync. Создание файла и каталога завершается fsync каталога,
а некорректный UTF-8/JSONL отдаётся как `EventStoreError`. Некорректный
payload не изменяет store; лишние поля и значения секретов в JSONL не
сохраняются.

Машиночитаемое зеркало контракта — `fah_connection/event_store.schema.json`:
`harnessEventDispatch` (тело dispatch), `eventRecord` (нормализованная строка) и
`legacyEventRecord` (историческая строка старого writer'а).

Шина работает в порядке store-first: `EventBus.publish()` сначала завершает
append, затем читает сохранённый объект обратно (если read-back упал, наружу
исключение не выходит: диспатчится уже записанный объект) и только после этого
передаёт его подписчикам. Ошибка одного модуля не откатывает запись и не
мешает следующим модулям. Успешные доставки фиксируются в delivery-ledger
(`events.jsonl.delivery/<sha256>.json`, поле `received_by`): повтор события не
перезапускает модули, уже получившие success, а до-доставляет остальным;
результат уже доставленных модулей восстанавливается как `delivered`.
Console и Telegram являются только потребителями store.

Путь к хранилищу переопределяется переменной `FAH_EVENT_STORE`, путь к
реестру — `FAH_MODULES`.

### Durable event-store в GitHub Actions (fah-core#299, вариант A)

Локальный JSONL и `EventStore` остаются дефолтом и fallback. Для workflow
`integrations / telegram` выбран **вариант A**: `contents: write` + commit-шаг в
этом же репозитории (`fah_connection/durable_store.py`), без внешнего сервиса.
Вариант B (внешнее хранилище) не реализуется: он требует нового сервиса или
секрета, то есть отдельного решения владельца.

Ключевые решения:

- **Сериализация.** У workflow есть `concurrency`-группа event-store с
  `cancel-in-progress: false`. Это не заменяет retry: GitHub держит максимум
  один pending run, третий dispatch может вытеснить pending (payload теряется
  на уровне GHA). Push-конфликт разрешает ограниченный retry-цикл
  (`--attempts`, по умолчанию 5): `git fetch origin` → `reset --hard
  origin/<branch>` → заново `EventStore.append` к свежему дереву
  (идемпотентность по каноническому id перепроверяется; локальная копия не
  «приклеивается» поверх чужой) → commit → push. Исчерпание попыток — падающий
  run (`DurableStoreError`), не тихий успех; force-push запрещён.
- **Порядок (A2).** commit события → доставка модулям → commit
  delivery-ledger. Окно дублей: сбой между commit события и доставкой повторит
  доставку всем модулям; сбой между доставкой и commit ledger повторит
  доставку модулям, чей success не закоммичен. Семантика доставки —
  at-least-once (не ровно один раз), это зафиксировано, а не подразумевается.
- **Ledger.** Коммитится отдельным commit-шагом после доставки в
  `data/events.jsonl.delivery/<sha256(identity)>.json` (`.gitignore` сужен до
  `*.delivery/*` + `!*.delivery/*.json`). На чистом runner повтор события
  видит `received_by` и не перезапускает модули с `delivered`. Слияние при
  push-гонке: `received_by` объединяется, `delivered` не понижается;
  несовпадение identity или битый ledger — fail-closed.
- **Права и секреты.** `contents: write` только у commit-job (`store`,
  `ledger`); job доставки — `contents: read`, `persist-credentials: false`, в
  его env нет `GITHUB_TOKEN`. Коммитятся только allowlist-пути
  (`data/events.jsonl` и JSON ledger), автор `github-actions[bot]`,
  неожиданные пути в worktree валят шаг, пустой commit при чистом дубликате не
  создаётся. Секреты вычищаются `EventStore` до append; `.quarantine`,
  `*.acks.jsonl` и `*.corrupt` не коммитятся никогда (карантин может
  содержать значения до redaction).
- **Fail-closed.** Повреждённый JSONL-префикс, конфликт ledger или ошибка push
  после всех попыток дают ненулевой exit шага: событие не считается durable и
  не доставляется. Невалидный payload (как и раньше) не меняет store и не
  коммитится (skip, exit 0).

Что вариант A не решает: `events.jsonl` растёт в git-истории неограниченно
(ротация/compaction вне объёма), а значение секрета, ошибочно попавшее в
коммит, остаётся в истории навсегда. Поэтому redaction обязателен до append, а
права на запись имеет только commit-job.

## Реестр модулей

Канонический формат реестра повторяет строгий контракт ядра
(`scripts/module_manifest.py`):

```json
{
  "version": 1,
  "modules": [
    {
      "name": "hello-export",
      "repo": "free-autonomy-harness/fah-connection",
      "manifest": "modules/hello-export/module.yml",
      "enabled": true
    }
  ]
}
```

- `version` — целое `1`;
- `modules` — список записей, у каждой только `name`, `repo`, `manifest`,
  `enabled`, `sha` (последнее поле опционально);
- `manifest` — безопасный относительный путь к `module.yml` **внутри каталога
  реестра** (по умолчанию `module.yml`); манифест обязан существовать, а его
  `name` совпадать с именем записи. Для записи с `sha` тот же путь трактуется
  относительно fetched-дерева внешнего репозитория;
- `enabled` — bool, по умолчанию `true`. Модуль исполняется, только если
  включён и в реестре, и в манифесте (fail-closed);
- `sha` — опциональный полный 40-hex commit SHA внешнего leaf-модуля. Запись
  **без** `sha` вендорена: код и манифест живут в дереве `fah-connection`.
  Запись **с** `sha` означает внешний источник: loader забирает `repo` строго
  на этом SHA во внешний кэш и исполняет fetched-дерево (см. «Внешние
  pinned-модули»).

Неизвестные ключи, дубликаты `name`/`manifest`, несуществующие манифесты,
выход за каталог реестра и невалидный JSON (включая дубликаты JSON-ключей) —
ошибка. Одно задокументированное отличие от core-валидатора: несколько
модулей могут быть вендорены в один репозиторий шины, поэтому `repo` не
обязан быть уникальным (уникальны `name` и манифест в пределах источника).
Для внешних записей `manifest` уникален в пределах `repo@sha`, а не всего
реестра: два разных репозитория могут иметь `module.yml` в корне.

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
python3 -m fah_connection.modules --registry modules.json --health
```

## Исполнение модулей (изоляция)

Модуль не импортируется в процесс шины. Каждый entrypoint и healthcheck
запускается отдельным процессом (`fah_connection/executor.py`):

- `cwd` — каталог модуля (каталог его `module.yml`; для внешнего pinned-
  модуля это fetched-каталог в кэше, см. ниже);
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

## Подключение leaf-модуля

`module.yml` — готовый шаблон манифеста нового leaf-модуля. Он не содержит
значений секретов и может быть скопирован в отдельный репозиторий. Есть две
механические модели подключения, обе без правок ядра:

**A. Вендоринг (по умолчанию; так живут все текущие записи `modules.json`)**

1. `manage/repo-new` создаёт leaf-репозиторий и копирует в него
   `module.yml` как отправную точку.
2. Leaf реализует `entrypoint` и `healthcheck`, объявленные в манифесте, и
   публикует события из контракта выше.
3. PR в `fah-connection` добавляет код модуля в дерево (например,
   `modules/<name>/`) и запись в `modules.json` **без** `sha`.
4. Провенанс копии (upstream repo + SHA, с которого скопирован код) и правило
   обновления (новый PR на новый upstream SHA) фиксируются в README модуля
   или каталога. Core не меняется.

**B. Внешний pinned-модуль (`sha`)**

1. Leaf живёт в своём репозитории; PR в `fah-connection` добавляет только
   запись `{name, repo, manifest, sha}` с полным 40-hex commit SHA.
2. Loader забирает источник строго на этом SHA во внешний кэш и исполняет
   fetched-дерево; ветки, теги, `latest` и сокращённые SHA запрещены.
3. Для приватного источника нужен `FAH_MODULE_FETCH_TOKEN` в env шины
   (см. «Внешние pinned-модули»).
4. После merge запускается health-check. До успешной проверки новый модуль
   можно оставить с `enabled: false`.

Проверить шаблон и получить готовую запись реестра:

```bash
python3 -m fah_connection.manifest module.yml --json
```

Примеры leaf-модулей: Telegram (`connectors/telegram/send.py`), console
(`fah_connection/console.py`) и вендоренные `modules/hello-export/`,
`modules/webhook-notify/`, `modules/telegram-digest/`,
`modules/github-issue-sync/`. NYAD пока не имеет записи в `modules.json`:
его внешний `repo@sha` не предоставлен владельцем, поэтому как внешний модуль
он не упражняется (выдумывать источник запрещено).

## Внешние pinned-модули (loader `repo@sha`)

Запись реестра с `sha` материализуется до валидации манифестов отдельной
стадией (`fah_connection/sources.py`):

- источник — только `https://github.com/<repo>.git` (в тестах подменяется
  локальным `file://`), доступ строго в pinned commit SHA;
- кэш: `FAH_MODULE_CACHE` или `$XDG_CACHE_HOME/fah-connection/modules`
  (по умолчанию `~/.cache/...`), **вне дерева `fah-connection`**; кэш внутри
  дерева шины отвергается;
- после checkout детерминированно проверяется `HEAD == sha`; кэш с чужим
  `HEAD` или изменёнными отслеживаемыми файлами пересоздаётся;
- fetched `module.yml` валидируется тем же строгим контрактом, а `entrypoint`/
  манифест перепроверяются на traversal и symlink-выход из fetched-дерева
  после checkout; `executor` запускает модуль с `cwd` = каталог fetched-
  манифеста;
- fail-closed: недоступный repo, отсутствующий SHA, расхождение pin и
  checkout, symlink-выход — запись попадает в `failures`; она **никогда** не
  исполняется и не подменяется вендоренной копией или веткой. Остальные
  модули доставляются, append события не откатывается. `python3 -m
  fah_connection.modules --registry modules.json` печатает причину и выходит
  с кодом 1, шина пишет предупреждение в stderr, dispatch возвращает статус
  `error`;
- секреты: токен приватного источника читается только из
  `FAH_MODULE_FETCH_TOKEN` в env загрузчика и передаётся git через
  env-конфигурацию (не argv, не логи). Модулю он не передаётся никогда,
  даже если объявлен в `required_secrets` (`executor.LOADER_ONLY_ENV`). Тексты
  ошибок загрузчика не содержат URL, stderr git или токен.

## hello-export

Эталонный модуль E2E-1 (`modules/hello-export/`): вендорен в шину в
`modules/hello-export/`. Загрузчик `repo@sha` для внешних модулей существует
(см. выше), но hello-export остаётся вендоренным: его внешний pinned-источник
не предоставлен, а придумывать `repo@sha` запрещено.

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

Элемент массива: `name`, `kind`, `enabled`, `repo`, `manifest`, `subscribe`,
`publish`, `required_secrets` (только имена), `healthcheck` (тип). Значения
секретов в view не попадают никогда.

## Telegram

`TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` читаются только из окружения,
которое workflow заполняет из GitHub Secrets. Токен помещается в URL Bot API,
но не выводится в stdout или stderr; сетевые ошибки логируются без текста
исключения и URL запроса.

При отсутствии секретов или `EVENT_JSON`, а также при некорректном JSON в
`EVENT_JSON` коннектор пропускает обработку и завершается с кодом 0 (skip).
В роли модуля-подписчика отсутствие stdin-события — также skip с кодом 0,
а некорректный stdin-JSON логируется как invalid event (skip). HTTP 429,
любой HTTP 5xx и сетевые ошибки повторяются с backoff (для 429 учитывается
`retry_after`, не более 30 секунд, отрицательное значение трактуется как
0). HTTP 200 с `{"ok": false}` — тоже недоставка: успех только при
`ok is true`, при `error_code: 429` учитывается `retry_after`, иначе в лог
пишется только `error_code` (тело ответа не логируется). Недоступность
Telegram не отменяет уже выполненный append, не блокирует console и не
роняет харнес.

Один и тот же `send.py` работает в двух ролях: top-level dispatch (когда задан
`EVENT_JSON` — append + рассылка) и модуль-подписчик шины (событие в stdin,
только `required_secrets` в окружении). Живая доставка требует настроенных
`TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` в secrets репозитория
`free-autonomy-harness/fah-connection`; эти значения нельзя хранить в
`modules.json`, `module.yml`, `data/events.jsonl`, коде или логах.

## Локальная проверка

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest discover -s connectors/telegram -p 'test_*.py' -v
```

Тесты используют временные модули, локальные временные git-репозитории для
loader и mock HTTP/sleep: секретов и сети не требуют. Зависимости:
`requirements.txt` (PyYAML для строгого разбора `module.yml`).
