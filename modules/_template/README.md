# _template

Шаблон leaf-модуля шины: `module.yml` + `module.py` + короткий гайд
[`docs/module-dev-guide.md`](../../docs/module-dev-guide.md).

```bash
cp -r modules/_template modules/my-module
# поправьте name/kind/subscribe/required_secrets в modules/my-module/module.yml,
# реализуйте consume() и healthcheck() в modules/my-module/module.py
python3 -m fah_connection.manifest modules/my-module/module.yml --json
printf '%s' '{"type": "daily_digest", "title": "hello"}' | python3 modules/my-module/module.py
```

Каталог не зарегистрирован в `modules.json`: `_template` — не живой модуль и
не получает события шины.
