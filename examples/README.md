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
