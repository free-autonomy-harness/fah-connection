# github-issue-sync

Событие шины FAH -> создание/обновление issue в целевом GitHub-репозитории.
Дедуп по маркеру `<!-- fah-issue-sync:key=<sha256> -->` в теле issue,
идемпотентное обновление managed-блока: ручные правки вне
`<!-- fah:managed:begin/end -->` сохраняются.

## Переменные окружения

| Имя | Вид | Назначение |
| --- | --- | --- |
| `GITHUB_TOKEN` | секрет | fine-grained token с `issues:write` только на целевой репозиторий |
| `FAH_ISSUE_REPO` | конфиг | `owner/repo` целевого репозитория |
| `FAH_ISSUE_SYNC_MODE` | конфиг | `dry-run` или `live`; любое иное значение = `dry-run` |

Переменные читаются только эти: контракт шины передаёт модулю значения из
`required_secrets`, остальной environ недоступен.

## Порядок включения

1. Выставить `FAH_ISSUE_SYNC_MODE=dry-run` и посмотреть план в выводе шины:
   `repo`, `key` маркера, `title`, `action=would-create`. Dry-run **полностью
   офлайн** — ни одного HTTP-запроса (даже GET для дедупа).
2. Убедиться в плане и выставить `FAH_ISSUE_SYNC_MODE=live` (+ `GITHUB_TOKEN`).
   Модуль уже `enabled: true` и в `modules.json`, и в `module.yml`; итоговый флаг -
   конъюнкция (`RegistryEntry.effective_enabled`), поэтому выключать его нужно
   в обоих файлах.

Без `FAH_ISSUE_SYNC_MODE` шина ставит модулю `missing-secrets` и не запускает
его; код модуля при этом по умолчанию тоже `dry-run` (fail-safe).

## Права токена

Fine-grained personal access token, `issues: write` только на целевой
репозиторий. Токен передаётся в заголовке `Authorization`, никогда не попадает
в URL, логи или тело issue.

## Поведение

- маркер: `sha256(id события)[:32]` (сырой id в issue не пишется);
- live: `GET /repos/{owner}/{repo}/issues?state=all&per_page=100&page=N`
  (обход страниц до пустой/неполной; защитный предел `MAX_PAGES=100` страниц
  (~10k issues) → явная ошибка `ApiError`, не тихий обрыв), найден маркер ->
  `PATCH .../issues/{number}` только телом, не найден -> `POST .../issues` с
  `title`/`body`;
- если новое тело равно старому (кроме `synced_at`) — PATCH не выполняется;
- retry только на 429 (`Retry-After`, до 10 с), 403 secondary rate limit
  (только при `Retry-After`, до 10 с), 5xx (backoff 0.5 с) и сетевые ошибки,
  максимум 2 попытки, таймаут запроса 5 с; 401/403 без `Retry-After`/404 ->
  skip (exit 3);
- `POST .../issues` не повторяется вслепую (не идемпотентен): одна попытка, а
  после сетевой ошибки/5xx - повторный GET-поиск по маркеру; issue найден ->
  он и возвращается (без дубликата), не найден -> ошибка без повтора POST
  (следующая доставка события начнётся с GET-дедупа);
- полный обход страниц точен, но в большом репозитории стоит несколько GET
  на событие (rate limit учитывается retry-политикой выше);
- коды выхода: `0` доставлено, `3` пропущено, `2` невалидное событие/конфиг.

## Локальный запуск

```bash
# healthcheck (без env и сети)
python3 github_issue_sync/sync.py --healthcheck

# dry-run плана (токен для dry-run не нужен, но при наличии маскируется)
GITHUB_TOKEN=dummy FAH_ISSUE_REPO=owner/repo FAH_ISSUE_SYNC_MODE=dry-run \
  python3 github_issue_sync/sync.py <<'JSON'
{"id": "local-1", "type": "agent_failed", "title": "local failure"}
JSON
```

Unit-тесты без сети: `python3 -m unittest discover -s tests -p 'test_github_issue_sync.py' -v`
из корня шины.
