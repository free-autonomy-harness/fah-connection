# webhook-notify

POST события шины FAH на ваш URL с подписью HMAC-SHA256.

## Переменные окружения

| Имя | Вид | Назначение |
| --- | --- | --- |
| `FAH_WEBHOOK_URL` | конфиг | http/https URL получателя (без userinfo; query разрешён) |
| `FAH_WEBHOOK_SECRET` | секрет | ключ HMAC-SHA256 для подписи |

Обе переменные обязательны: без них шина ставит `missing-secrets` и модуль не
запускается.

## Payload и подпись

Тело — канонический JSON (`sort_keys`, компактные разделители, UTF-8):

```json
{"schema":"fah-event/v1","module":"webhook-notify","sent_at":"...","event":{"id":"...","type":"...","title":"...","detail":"...","url":"...","source":"...","received_at":"..."}}
```

`event` — whitelist полей сохранённого события (плюс `run_id`, если он есть).

Заголовки: `Content-Type`, `User-Agent`, `X-FAH-Event-Id`, `X-FAH-Event-Type`,
`X-FAH-Timestamp` (unix seconds), `X-FAH-Delivery-Attempt` (1..3),
`X-FAH-Signature: sha256=<hex>`.

Подпись: `HMAC-SHA256(FAH_WEBHOOK_SECRET, "<X-FAH-Timestamp>." + raw_body)`.
Проверка на принимающей стороне:

```python
import hashlib
import hmac

expected = "sha256=" + hmac.new(
    secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256
).hexdigest()
assert hmac.compare_digest(expected, request.headers["X-FAH-Signature"])
```

Timestamp в подписи защищает от replay: отклоняйте старые `X-FAH-Timestamp`.

## Поведение

- `2xx` — доставлено (exit 0).
- `408`, `429`, `5xx`, сеть/таймаут — retry: до 3 попыток, таймаут 5 с,
  backoff 0.5/1.0 с; для `429` уважается `Retry-After` (0..10 с).
  Бюджет без `Retry-After` — 16.5 с при таймауте шины 30 с.
- Прочие `4xx`/`3xx` и исчерпание попыток — fail-soft, exit 3 (шина повторит
  доставку позже).
- Невалидный stdin JSON — exit 2.

Доставка at-least-once: модуль не хранит состояние, дедуплицируйте повторы по
`X-FAH-Event-Id` на своей стороне.

URL, секрет, заголовки и тела запроса/ответа в логах не появляются: в stderr
только номер попытки, HTTP-статус и класс ошибки.

## Локальный запуск

```bash
export FAH_WEBHOOK_URL=http://127.0.0.1:8080/hook
export FAH_WEBHOOK_SECRET=local-test-secret
printf '%s' '{"id":"evt-1","type":"daily_digest","title":"hello"}' \
  | python3 modules/webhook-notify/webhook_notify/events.py
python3 modules/webhook-notify/webhook_notify/events.py --healthcheck
```

Unit-тесты (без сети): `python3 -m unittest tests.test_webhook_notify -v`
