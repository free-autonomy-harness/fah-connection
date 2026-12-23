# Модуль FAH за 10 минут

Гайд для разработчика leaf-модуля шины `fah-connection`: что такое модуль,
как написать его за 10 минут по шаблону `modules/_template/`, как проверить
локально (без GitHub) и что проверит ревью.

## Модель исполнения за минуту

Модуль — обычный каталог с `module.yml` и файлом entrypoint. Шина **не
импортирует** ваш код: каждый entrypoint и healthcheck запускается отдельным
subprocess-ом (`fah_connection/executor.py`), поэтому:

- `cwd` — каталог вашего `module.yml`;
- событие приходит **JSON-объектом в stdin** (сохранённое событие store, не
  сырой payload);
- в окружении только `PATH`, `LANG`, `LC_ALL`, `TZ`, `TMPDIR`, `PYTHONPATH`
  (каталог модуля + корень шины), `PYTHONIOENCODING` и значения тех переменных,
  которые вы объявили в `required_secrets`; остальной environ шины (включая
  токены других модулей) не передаётся;
- таймауты: 30 с на entrypoint, 5 с на command-healthcheck (http/tcp — из
  манифеста); по таймауту entrypoint и command-healthcheck убивается вся их
  группа процессов (прямой процесс и потомки, оставшиеся в той же группе),
  а не только прямой процесс; потомок, создавший новую сессию или группу
  (`setsid`/`setpgid`), из неё выходит и не убивается;
- группа процессов command-healthcheck очищается при **любом** исходе,
  включая успех: команда может запустить фонового ребёнка и выйти 0, а проба
  не должна оставлять демонов;
- exit 0 entrypoint ещё не гарантирует `delivered`: stdout/stderr читаются
  до EOF, и если ребёнок унаследовал их и держит pipe, `communicate()` ждёт
  до таймаута — статус будет `timeout`, а группа убита. Не оставляйте
  фоновых детей с унаследованным выводом;
- коды выхода entrypoint: `0` — доставлено, `3` — пропущено (это не ошибка),
  любой другой код или таймаут/падение — статус `error`/`timeout` в результате;
  шина продолжает работу остальных модулей.

Healthcheck модуля обязан быть быстрым, без сети к своим зависимостям, если
это возможно, и **не получает секретов вообще**.

## Шаги: 0–10 минут

```bash
# 0. Свежая ветка от main
git switch main && git pull --ff-only
git switch -c feat/my-module

# 1. Скопируйте шаблон
cp -r modules/_template modules/my-module
```

2. **Манифест** `modules/my-module/module.yml`: замените `name` на уникальное
   имя модуля (строчные латинские буквы/цифры/`-`/`_`, DNS-style), выберите
   `kind` (`connector`, `ui` или `workflow`), перечислите события в
   `subscribe` (хвостовой wildcard `telegram.*` разрешён) и, если публикуете,
   точные имена в `publish`. Секреты — **только именами** в `required_secrets`.
3. **Логика** `modules/my-module/module.py`: реализуйте `consume(event) -> bool`
   и `healthcheck() -> bool`. `False` из `consume` = skip (exit 3), исключение
   = error. Не логируйте значения секретов: stdout/stderr ретранслируются в шину
   с маскировкой объявленных секретов, но полагаться только на неё нельзя.
4. **Проверка манифеста** одной командой:

   ```bash
   python3 -m fah_connection.manifest modules/my-module/module.yml --json
   ```

5. **Прямой прогон entrypoint** без шины:

   ```bash
   printf '%s' '{"type": "daily_digest", "title": "hello"}' \
     | python3 modules/my-module/module.py
   echo "exit=$?"
   python3 modules/my-module/module.py --healthcheck
   ```

6. **Регистрация**: добавьте запись в `modules.json` (формат ниже) и проверьте
   весь реестр:

   ```bash
   python3 -m fah_connection.modules --registry modules.json
   python3 -m fah_connection.modules --registry modules.json --health
   ```

   Две модели записи: вендоринг (код модуля в дереве `fah-connection`, запись
   без `sha`) или внешний pinned-модуль (`{name, repo, manifest, sha}` с полным
   40-hex commit SHA). Во втором случае loader забирает источник строго на
   этом SHA во внешний кэш (`FAH_MODULE_CACHE`, вне дерева шины) и исполняет
   fetched-дерево; ветки/теги/`latest` запрещены. Для приватного источника
   нужен `FAH_MODULE_FETCH_TOKEN` в env шины (модулю он не передаётся).

7. **Тесты**: добавьте `tests/test_my_module.py` по образцу
   `tests/test_hello_export.py` (unit без сети, фейковый транспорт) и
   прогоните suite:

   ```bash
   python3 -m unittest discover -s tests -v
   ```

8. **Локальный прогон через шину** (store в temp, чтобы не трогать
   `data/events.jsonl`):

   ```bash
   export FAH_EVENT_STORE="$(mktemp -d)/events.jsonl"
   export FAH_MODULES="$PWD/modules.json"
   python3 -m fah_connection.bus --event examples/daily_digest.json
   ```

   `--event` принимает файл, inline JSON-объект или `-` (stdin):
   `python3 -m fah_connection.bus --event '{"type": "daily_digest", "title": "local"}'`.
   Legacy-форма `EVENT_JSON='...' python3 -m fah_connection.bus` тоже работает;
   `--dry-run` печатает нормализованное событие, ничего не записывая и не
   запуская модулей.

9. **Healthcheck-результат** посмотрите глазами: `unhealthy`/`error` модуля не
   должны влиять на остальные.
10. Откройте PR и приложите: exact head SHA, числа тестов, вывод
    `manifest --json` и `modules --health`.

## Манифест `module.yml`

Строгая схема ядра (`fah_connection/manifest.py`), неизвестные ключи
запрещены:

| Поле | Обязательное | Значение |
| --- | --- | --- |
| `name` | да | уникальное DNS-style имя модуля |
| `kind` | да | `connector` \| `ui` \| `workflow` |
| `entrypoint` | да | относительный posix-путь к существующему файлу внутри каталога модуля (без `..`, `./`, `\`, абсолютных путей и symlink за корень) |
| `healthcheck` | да | command-строка без `$`/backtick/переводов строк, `{type: command, command/argv}`, `{type: http, url, expect_status?, timeout_seconds?}` или `{type: tcp, host, port, timeout_seconds?}` |
| `enabled` | нет (по умолчанию `true`) | bool; модуль исполняется, только если true и в реестре, и в манифесте |
| `subscribe` | нет | имена событий; хвостовой wildcard `telegram.*` разрешён, `*` — нет |
| `publish` | нет | точные имена событий, wildcard запрещён |
| `required_secrets` | нет | только ИМЕНА `[A-Z][A-Z0-9_]*`; значения берутся из окружения шины |

Манифест не должен содержать значений секретов ни в каком поле: валидатор
отказывает секретоподобным ключам и встроенным токенам/ключам (fail-closed).

## Регистрация в `modules.json`

```json
{
  "version": 1,
  "modules": [
    {
      "name": "my-module",
      "repo": "free-autonomy-harness/fah-connection",
      "manifest": "modules/my-module/module.yml",
      "enabled": true
    }
  ]
}
```

`manifest` — путь к `module.yml` внутри каталога реестра (или внутри fetched-
дерева, если у записи есть `sha`), имя записи обязано совпадать с `name` из
манифеста. Дубликаты `name`/`manifest`, неизвестные ключи и выход за каталог
реестра запрещены. Внешняя запись добавляет `"sha": "<полный 40-hex commit
SHA>"`; без `sha` модуль считается вендоренным в дерево. До первого успешного
healthcheck модуль можно держать с `enabled: false`.

## Секреты

- В коде только `os.environ.get("MY_SECRET", "")`; имя объявлено в
  `required_secrets` — иначе переменная не попадёт в окружение модуля.
- Никогда не печатайте значения секретов, URL с токеном и тела ответов API:
  ошибки логируйте кодом/классом.
- Если обязательного секрета нет, модуль не запускается: шина ставит
  `missing-secrets` и идёт дальше. Это нормальный режим, не паника.
- Значения секретов задаются только в окружении/секретах репозитория, не в
  `module.yml`, `modules.json`, коде или логах.

## Статусы доставки (at-least-once)

Событие сначала durable-записывается в event-store, и только потом
раздаётся подписчикам. Успешные доставки фиксируются в delivery-ledger
(`events.jsonl.delivery/<sha256>.json`): повтор события или повторный запуск
не перезапускает модули, уже получившие success (`delivered`), а
до-доставляет остальным. Итоговые статусы: `delivered`, `skipped`,
`disabled`, `missing-secrets`, `unhealthy`, `timeout`, `error`.

«Ack» модуля — это exit code `0` и запись `delivered` в ledger. Если ваш
модуль сделал работу, но упал после неё, он может быть вызван повторно:
обработка обязана быть идемпотентной (дедуп по `id` события или маркеру).

Каждая попытка доставки пишется в ack-журнал `<store>.acks.jsonl`
(override: `--ack-log` или `FAH_ACK_LOG`): `identity` события, `module`,
`status`, `ack` (true только для `delivered`), `duplicate` и время `at`.
Журнал append-only, уже подтверждённые модули в нём не дублируются, а его
сбой не отменяет доставку (пишется предупреждение в stderr).

## Чеклист PR

- [ ] `module.yml` валиден: `python3 -m fah_connection.manifest ... --json`
- [ ] `modules.json` валиден: `python3 -m fah_connection.modules --health`
- [ ] entrypoint не читает чужие env, не печатает секреты, не ходит в сеть в тестах
- [ ] healthcheck быстрый и без секретов
- [ ] есть unit-тесты (без сети) и они зелёные
- [ ] падение/таймаут модуля не ломает шину (изоляция)
- [ ] в PR: exact head SHA, числа тестов, границы изменения
