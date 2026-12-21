# Примеры событий

Готовые payload'ы для локального запуска шины без GitHub:

```bash
FAH_EVENT_STORE=/tmp/fah/events.jsonl \
FAH_HELLO_EXPORT_OUT=/tmp/fah/hello-export.jsonl \
python3 -m fah_connection.bus --event examples/daily_digest.json
```

- `console` и `hello-export` подписаны на `daily_digest` и получают событие;
  `telegram` без `TELEGRAM_BOT_TOKEN`/`TELEGRAM_CHAT_ID` пропускается
  (`missing-secrets`) и не мешает остальным.
- Inline-событие и stdin тоже работают:
  `python3 -m fah_connection.bus --event '{"type": "daily_digest", "title": "local"}'`
  и `python3 -m fah_connection.bus --event -`.
- `--dry-run` печатает нормализованное событие, ничего не записывая и не
  запуская модулей.
- `--store`/`--registry` переопределяют пути, `--ack-log` — путь ack-журнала
  (по умолчанию `<store>.acks.jsonl` или `FAH_ACK_LOG`).
- Код выхода: `0` — событие обработано (ожидаемые пропуски не ошибка), `1` —
  хотя бы один модуль в статусе `error`/`timeout`/`unhealthy`/`invalid`,
  `2` — событие отклонено до append (кривой JSON, недоступный store).

## Примеры для модулей T121

По одному событию на модуль: `webhook_notify.json` (webhook-notify),
`telegram_digest.json` (telegram-digest), `github_issue_sync.json`
(github-issue-sync). Секретов и реальных адресов в файлах нет — только
фиктивные значения.

```bash
# webhook-notify: POST события на ваш URL с HMAC-подписью (2xx = доставлено)
FAH_EVENT_STORE="$(mktemp -d)/events.jsonl" \
FAH_WEBHOOK_URL=http://127.0.0.1:8080/hook FAH_WEBHOOK_SECRET=local-test-secret \
  python3 -m fah_connection.bus --event examples/webhook_notify.json

# telegram-digest: agent_failed попадает в окно дайджеста (отправка позже);
# реестр примера включает digest и не содержит коннектор telegram
TMPDIR="$(mktemp -d)" FAH_EVENT_STORE="$(mktemp -d)/events.jsonl" \
TELEGRAM_BOT_TOKEN=123456:local TELEGRAM_CHAT_ID=42 \
  python3 -m fah_connection.bus --event examples/telegram_digest.json \
    --registry examples/registries/telegram-digest/modules.json

# github-issue-sync: dry-run плана issue, полностью офлайн
FAH_EVENT_STORE="$(mktemp -d)/events.jsonl" \
FAH_ISSUE_REPO=example/repo FAH_ISSUE_SYNC_MODE=dry-run GITHUB_TOKEN=dummy \
  python3 -m fah_connection.bus --event examples/github_issue_sync.json
```

- `FAH_EVENT_STORE` (или `--store`) уводит event-store и ack-журнал из
  checkout во временный каталог; без него прогон дописывает `data/events.jsonl`.
- Без переменных модуль пропускается (`missing-secrets`/`disabled`) и не
  мешает остальным: пример можно запускать и без env (exit 0).
- `webhook-notify` и `github-issue-sync` в `modules.json` включены, а
  `telegram-digest` по умолчанию `enabled: false` и в `module.yml`, и в
  `modules.json` (итоговый флаг — конъюнкция). Для его прогона в примере есть
  изолированный реестр `examples/registries/telegram-digest/`: копия манифеста
  с `enabled: true`, а коннектора `telegram` в нём нет. Свой `--registry`
  должен ссылаться на манифест с `enabled: true`: одной записи в реестре мало,
  если в `module.yml` стоит `false`. Если включаете digest в основных файлах,
  выключите `telegram`, иначе оба модуля отправят сообщение в один чат.
- `--dry-run` проверяет и печатает нормализованное событие без записи и запуска
  модулей:
  `python3 -m fah_connection.bus --event examples/webhook_notify.json --dry-run`.
- Переменные и поведение каждого модуля: `modules/<name>/README.md`.
