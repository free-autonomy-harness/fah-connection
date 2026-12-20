# telegram-digest

Фильтр по типам + группировка + MarkdownV2-дайджест в Telegram.
Транспорт не дублируется: используется `connectors/telegram` (`send_message`,
`send_with_retry`, `format_event`, `read_stdin_event`).

## Переменные окружения

| Имя | Вид | Назначение |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | секрет | токен бота (тот же, что у `telegram`) |
| `TELEGRAM_CHAT_ID` | секрет/конфиг | id чата получателя (тот же, что у `telegram`) |

Других переменных нет: фильтр, окно и лимиты - константы кода
(`INCLUDE_TYPES` / `WINDOW_SECONDS` / `FLUSH_EVENTS` в `telegram_digest/digest.py`,
`MAX_ITEMS_PER_GROUP` в `telegram_digest/render.py`).

## Фильтр и окно

- `INCLUDE_TYPES = ("agent_failed", "daily_digest")`: `module.yml.subscribe` шире
  (как у коннектора), но остальные типы отбрасываются с exit 3.
- События копятся в state-файле `$TMPDIR/fah-telegram-digest/state-<hash>.json`
  (в имени только `sha256(chat_id)[:16]`) под `flock`.
- Flush ленивый, при приходе события: тип `daily_digest`, 20 событий или 1 час окна.
  Фонового таймера в subprocess-модели нет - дайджест уйдёт со следующим событием.
- Дедуп по `id` события: повтор не отправляется и не задваивается в окне. Если
  отправка не удалась, pending сохраняется, а id снимается с дедупа, чтобы повторная
  доставка повторила отправку.
- Повреждённый state карантинится в `….json.corrupt` и начинается с чистого.
- State ограничен: pending - 50 записей, seen - 200 id, файл - 64 KiB. id
  события нормализуется (`state.short_id`): длиннее `MAX_FIELD_CHARS` (500) -
  заменяется стабильным `sha256:…`, поэтому один pending не обходит лимит файла.

## Важно

Если включены и `telegram`, и `telegram-digest` на одном чате - будут двойные
сообщения. Включайте только один: `telegram-digest` по умолчанию выключен и в
`modules.json`, и в `module.yml`. Итоговый флаг - конъюнкция: модуль исполняется,
только если `enabled: true` в обоих файлах (`RegistryEntry.effective_enabled`).

Доставка шины at-least-once: модуль идемпотентен по `id` события, но при сбое
отправки дайджест может прийти повторно.

## Локальный запуск

```bash
export TMPDIR="$(mktemp -d)"
export TELEGRAM_BOT_TOKEN=... TELEGRAM_CHAT_ID=...
printf '%s' '{"id":"local-1","type":"agent_failed","title":"local","received_at":"2026-12-19T10:00:00.000Z"}' \
  | PYTHONPATH="$PWD/modules/telegram-digest:$PWD" python3 modules/telegram-digest/telegram_digest/digest.py
python3 modules/telegram-digest/telegram_digest/digest.py --healthcheck
```

Unit-тесты - `tests/test_telegram_digest.py` (без сети, фейковый транспорт).
