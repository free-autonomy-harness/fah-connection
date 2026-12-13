# harness-integrations

Интеграционный лист FAH: event-store, реестр модулей и downstream-коннекторы.
Основная точка входа события — `connectors/telegram/send.py`; она вызывается
workflow, который принимает `repository_dispatch` типа `harness-event`.

## Контракт события

`client_payload` должен быть JSON-объектом со следующими полями:

- `type` — обязательный тип события, например `daily_digest` или
  `publish_dispatched`;
- `title` — обязательный короткий заголовок;
- `detail` — необязательное описание (в хранилище сохраняется как пустая строка,
  если не передано);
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

Событие из daily/publish использует тот же контракт и попадает в тот же
event-store. Событие с уже сохранённым `id` считается дубликатом и не
добавляется второй раз. Если `id` отсутствует, для дедупликации используется
`run_id`. Событие без обоих идентификаторов сохраняется, но не может быть
дедуплицировано.

### Event-store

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

Запись атомарно защищена lock-файлом: чтение существующих событий, проверка
идентификатора и append выполняются под одной блокировкой. Некорректный
payload не изменяет store. Лишние поля payload и значения секретов в JSONL
не сохраняются.

Шина работает в порядке store-first: `EventBus.publish()` сначала завершает
append, затем читает сохранённый объект обратно и только после этого передаёт
его подписчикам. Ошибка одного модуля не откатывает запись и не мешает
следующим модулям. Console и Telegram являются только потребителями store.

Путь к хранилищу можно переопределить переменной окружения `FAH_EVENT_STORE`,
путь к реестру — `FAH_MODULES`; это же используют тесты. Обратите внимание:
workflow `integrations / telegram` запущен с `permissions: contents: read`,
поэтому append внутри GitHub Actions живёт только на runner и не коммитится
обратно в репозиторий. Постоянное хранение событий из CI требует либо
`contents: write` + шага commit, либо внешнего хранилища; изменение workflow
здесь намеренно не делается — это решение владельца репозитория. Локально и в
долгоживущем runner файл `data/events.jsonl` сохраняется как обычно.

## Реестр модулей

`modules.json` имеет версию `1` и список модулей. Каждая запись обязана
содержать ровно следующие поля:

- `name` — уникальное имя в lowercase DNS-style;
- `kind` — `connector`, `ui` или `workflow`;
- `entrypoint` — Python `package.module:function`;
- `subscribe` — список типов событий (`*` означает все события);
- `publish` — список типов событий, которые модуль публикует;
- `required_secrets` — только имена переменных окружения, без значений;
- `healthcheck` — Python `package.module:function`;
- `enabled` — boolean.

Проверить реестр и выполнить health-check:

```bash
python3 -m fah_connection.modules --registry modules.json --health
```

Модуль с `enabled: false` не вызывается и не проверяется, но не мешает append
события и работе остальных модулей. Если secret не задан или health-check
модуля падает, этот модуль пропускается, а остальные продолжают работать.

## Подключение leaf-репозитория

`module.yml` — готовый шаблон манифеста нового leaf-модуля. Он не содержит
значений секретов и может быть скопирован в отдельный репозиторий:

1. `manage/repo-new` создаёт leaf-репозиторий и копирует в него
   `module.yml` как отправную точку.
2. Leaf реализует `entrypoint` и `healthcheck`, объявленные в манифесте, и
   публикует события из контракта выше.
3. PR в `harness-integrations` добавляет или обновляет запись в
   `modules.json`. Core не меняется: ядро читает реестр и вызывает модули по
   их entrypoint.
4. После merge запускается health-check. До успешной проверки новый модуль
   можно оставить с `enabled: false`.

Проверить шаблон и получить готовую запись реестра:

```bash
python3 -m fah_connection.manifest module.yml --json
```

Примеры leaf-модулей: Telegram (`connectors/telegram/send.py`), console
(`fah_connection/console.py`), NYAD и hello-export. Для NYAD и hello-export
используется тот же формат `module.yml`; фактический leaf-код находится в его
отдельном репозитории.

## Telegram

`TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` читаются только из окружения,
которое workflow заполняет из GitHub Secrets. Токен помещается в URL Bot API,
но не выводится в stdout или stderr; сетевые ошибки логируются без текста
исключения и URL запроса.

При отсутствии секретов или `EVENT_JSON`, а также при некорректном JSON
коннектор пропускает обработку и завершается с кодом 0. HTTP 429, любой HTTP
5xx и сетевые ошибки повторяются с backoff (для 429 учитывается
`retry_after`, не более 30 секунд). Недоступность Telegram не отменяет уже
выполненный append, не блокирует console и не роняет харнес.

Живая доставка требует настроенных `TELEGRAM_BOT_TOKEN` и
`TELEGRAM_CHAT_ID` в secrets репозитория
`free-autonomy-harness/harness-integrations`; эти значения нельзя хранить в
`modules.json`, `data/events.jsonl`, коде или логах.

## Локальная проверка

```bash
python3 -m unittest discover -s tests -v
python3 -m unittest connectors/telegram/test_send.py -q
```

Тесты используют mock для HTTP и sleep, поэтому не требуют секретов и
сетевого доступа.
