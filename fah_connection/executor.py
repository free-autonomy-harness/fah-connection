#!/usr/bin/env python3
"""Изолированное исполнение модулей шины: subprocess, таймаут, минимум env.

Контракт (решение владельца 2026-12-14): модуль не импортируется в процесс
шины. Каждый entrypoint и healthcheck запускается отдельным процессом с
``cwd`` каталога модуля и таймаутом; в окружение попадают только базовые
runtime-переменные и значения ``required_secrets`` этого модуля (не весь
environ родителя). Любая ошибка модуля возвращается статусом и не поднимается
в шину (fail-closed, остальные модули продолжают работу).
"""
from __future__ import annotations

import json
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]

DISPATCH_TIMEOUT_SECONDS = 30.0
HEALTHCHECK_TIMEOUT_SECONDS = 5.0
# Сколько ждать reap прямого процесса после SIGKILL группе (он умирает сразу).
PROCESS_REAP_TIMEOUT_SECONDS = 5.0
# Код выхода entrypoint: consume вернул False (событие не доставлено, не ошибка).
EXIT_SKIPPED = 3

# Предел захвата stdout/stderr одного entrypoint (символов на поток): модуль
# не может заставить шину держать в памяти гигабайты вывода. Хвост сверх
# лимита вычитывается и выбрасывается, к результату добавляется маркер.
MAX_OUTPUT_CHARS = 1024 * 1024
TRUNCATED_MARKER = "[truncated]"
_READ_CHUNK_CHARS = 65536

# Базовые переменные рантайма: без них не работает python/subprocess, и они
# не содержат секретов. Всё остальное из environ родителя модулю не передаётся.
BASE_ENV_KEYS = ("PATH", "LANG", "LC_ALL", "TZ", "TMPDIR")

# Переменные инфраструктуры загрузчика внешних модулей (fah_connection.sources):
# токен fetch принадлежит загрузчику и не передаётся модулю никогда, даже если
# он объявил это имя в required_secrets.
LOADER_ONLY_ENV = frozenset({"FAH_MODULE_FETCH_TOKEN"})
# Зарезервированные имена рантайма: base_env уже задаёт их (PATH/LANG/...,
# курированный PYTHONPATH = каталог модуля + корень шины, PYTHONIOENCODING =
# utf-8), а прочие PYTHON*/LD_* меняют сам интерпретатор/загрузчик. Модуль не
# может переопределить их через required_secrets (иначе родительский PYTHONPATH
# подменяет курированный и подгружает чужой код, ср. LOADER_ONLY_ENV).
RESERVED_ENV_PREFIXES = ("PYTHON", "LD_")
RESERVED_ENV_KEYS = frozenset(BASE_ENV_KEYS) | LOADER_ONLY_ENV


def _reserved_env_name(name: str) -> bool:
    return name in RESERVED_ENV_KEYS or name.startswith(RESERVED_ENV_PREFIXES)


@dataclass(frozen=True)
class RunResult:
    status: str  # delivered | skipped | timeout | error
    stdout: str = ""
    stderr: str = ""


def base_env(module_dir: str | Path, parent: Mapping[str, str] | None = None) -> dict[str, str]:
    """Минимальное окружение процесса модуля без секретов."""
    source = os.environ if parent is None else parent
    env = {key: source[key] for key in BASE_ENV_KEYS if source.get(key)}
    env.setdefault("PATH", os.defpath)
    # Модуль ищет свой пакет и fah_connection, но не наследует PYTHONPATH родителя.
    search_path = [str(Path(module_dir).resolve())]
    if str(ROOT) not in search_path:
        search_path.append(str(ROOT))
    env["PYTHONPATH"] = os.pathsep.join(search_path)
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def module_env(
    module: Any,
    module_dir: str | Path,
    parent: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Окружение entrypoint: базовые переменные + только required_secrets."""
    source = os.environ if parent is None else parent
    env = base_env(module_dir, source)
    for name in module.required_secrets:
        if _reserved_env_name(name):
            continue
        value = source.get(name)
        if value:
            env[name] = value
    return env


def redact(text: str, secret_values: Iterable[str]) -> str:
    """Убрать значения секретов из любого текста перед логированием."""
    result = str(text)
    for value in sorted({str(item) for item in secret_values if item}, key=len, reverse=True):
        result = result.replace(value, "***")
    return result


def _spawn_kwargs() -> dict[str, Any]:
    """Модульный процесс — лидер своей сессии, чтобы таймаут убивал его группу."""
    if os.name == "posix":
        return {"start_new_session": True}
    return {}  # pragma: no cover - шина работает на POSIX


def _kill_process_group(process: subprocess.Popen[str], pgid: int | None) -> None:
    """SIGKILL группе процессов модуля: оставшиеся в ней дети не переживут.

    Убивается именно группа, а не дерево: потомок, создавший свою сессию или
    группу (``setsid``/``setpgid``), из неё выходит и остаётся жить.

    ``pgid`` снимается сразу после спавна (``start_new_session=True`` делает pid
    лидера группой). К моменту таймаута лидер может быть уже reap'нут
    ``communicate()``: ``getpgid(pid)`` тогда отвечает ProcessLookupError, хотя
    внуки живы и держат pipe. Поэтому убиваем по сохранённой группе.

    ``getpgid`` используется только как живая проверка «не своя группа»: если
    лидер ещё жив и оказался в группе шины (``start_new_session`` не сработал),
    killpg убил бы саму шину, и убивается только прямой процесс.
    """

    if os.name == "posix":
        own_group = os.getpgrp()
        if process.poll() is None:
            try:
                if os.getpgid(process.pid) == own_group:
                    pgid = None
            except OSError:
                pass
        if pgid is not None and pgid != own_group:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass  # группа уже пуста: добивать нечего
            except OSError:
                try:
                    process.kill()
                except OSError:
                    pass
        else:
            try:
                process.kill()
            except OSError:
                pass
    else:  # pragma: no cover - шина работает на POSIX
        try:
            process.kill()
        except OSError:
            pass
    try:
        process.wait(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:  # pragma: no cover - SIGKILL не игнорируется
        pass


def _write_stdin(process: "subprocess.Popen[str]", payload: str) -> None:
    """Записать событие в stdin и закрыть его; ошибка (модуль вышел раньше) не важна."""
    try:
        if process.stdin is not None:
            process.stdin.write(payload)
            process.stdin.close()
    except (OSError, ValueError):
        pass


def _start_readers(
    process: "subprocess.Popen[str]",
) -> tuple[list[threading.Thread], dict[str, list[str]], dict[str, bool]]:
    """Запустить потоки чтения stdout/stderr с ограничением буфера.

    Вывод сверх ``MAX_OUTPUT_CHARS`` на поток вычитывается и выбрасывается:
    pipe обязан дойти до EOF, иначе модуль заблокируется на записи, а статус
    определяется только завершением процесса и закрытием pipe.
    """
    buffers: dict[str, list[str]] = {"stdout": [], "stderr": []}
    sizes = {"stdout": 0, "stderr": 0}
    exceeded = {"stdout": False, "stderr": False}
    lock = threading.Lock()

    def pump(name: str, stream: Any) -> None:
        if stream is None:
            return
        try:
            while True:
                chunk = stream.read(_READ_CHUNK_CHARS)
                if not chunk:
                    break
                with lock:
                    room = MAX_OUTPUT_CHARS - sizes[name]
                    if room > 0:
                        kept = chunk[:room]
                        buffers[name].append(kept)
                        sizes[name] += len(kept)
                    if len(chunk) > max(room, 0):
                        exceeded[name] = True
        except (OSError, ValueError):
            pass
        finally:
            try:
                stream.close()
            except (OSError, ValueError):
                pass

    readers = [
        threading.Thread(target=pump, args=("stdout", process.stdout), daemon=True),
        threading.Thread(target=pump, args=("stderr", process.stderr), daemon=True),
    ]
    for reader in readers:
        reader.start()
    return readers, buffers, exceeded


def _output_text(name: str, buffers: dict[str, list[str]], exceeded: dict[str, bool]) -> str:
    text = "".join(buffers[name])
    if exceeded[name]:
        if text and not text.endswith("\n"):
            text += "\n"
        text += TRUNCATED_MARKER
    return text


def run_entrypoint(
    module: Any,
    module_dir: str | Path,
    event: Mapping[str, Any],
    *,
    timeout: float | None = None,
    parent_env: Mapping[str, str] | None = None,
) -> RunResult:
    """Запустить entrypoint-файл в изолированном процессе, событие — в stdin.

    stdout/stderr читаются до EOF: если entrypoint вышел 0, но оставил
    ребёнка с унаследованным pipe, чтение ждёт до таймаута, статус будет
    ``timeout`` (не ``delivered``), а группа процессов убита. Пока потомок
    может писать в вывод, доставку нельзя считать завершённой.

    В памяти держится не больше ``MAX_OUTPUT_CHARS`` символов на поток;
    остальное вычитывается и выбрасывается с маркером ``[truncated]``.
    """
    if timeout is None:
        timeout = DISPATCH_TIMEOUT_SECONDS
    directory = Path(module_dir).resolve()
    entrypoint = (directory / module.entrypoint).resolve()
    if directory not in entrypoint.parents or not entrypoint.is_file():
        return RunResult("error")
    source = os.environ if parent_env is None else parent_env
    try:
        process = subprocess.Popen(
            [sys.executable, str(entrypoint)],
            cwd=directory,
            env=module_env(module, directory, source),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            **_spawn_kwargs(),
        )
    except (OSError, ValueError):
        return RunResult("error")
    # start_new_session=True (POSIX) делает лидера сессии и группы её pid.
    # Запоминаем группу сразу: после таймаута лидер может быть уже reap'нут,
    # и getpgid(pid) больше не ответит (F1).
    pgid = process.pid if os.name == "posix" else None
    deadline = time.monotonic() + float(timeout)
    readers: list[threading.Thread] = []
    buffers: dict[str, list[str]] = {"stdout": [], "stderr": []}
    exceeded = {"stdout": False, "stderr": False}
    with process:
        try:
            writer = threading.Thread(
                target=_write_stdin,
                args=(process, json.dumps(dict(event), ensure_ascii=False)),
                daemon=True,
            )
            writer.start()
            readers, buffers, exceeded = _start_readers(process)
            process.wait(timeout=max(0.0, deadline - time.monotonic()))
            for reader in readers:
                reader.join(timeout=max(0.0, deadline - time.monotonic()))
            if any(reader.is_alive() for reader in readers):
                raise subprocess.TimeoutExpired([str(entrypoint)], timeout)
            writer.join(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            _kill_process_group(process, pgid)
            for reader in readers:
                reader.join(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
            return RunResult("timeout")
        except (OSError, ValueError):
            _kill_process_group(process, pgid)
            return RunResult("error")
        except BaseException:
            # Ctrl-C/SystemExit: сначала убираем дерево модуля, потом пробрасываем.
            _kill_process_group(process, pgid)
            raise
    stdout = _output_text("stdout", buffers, exceeded)
    stderr = _output_text("stderr", buffers, exceeded)
    if process.returncode == 0:
        status = "delivered"
    elif process.returncode == EXIT_SKIPPED:
        status = "skipped"
    else:
        status = "error"
    return RunResult(status, stdout, stderr)


def _http_healthy(target: Mapping[str, Any]) -> bool:
    expect = int(target.get("expect_status", 200))
    request = urllib.request.Request(str(target["url"]), method="GET")
    try:
        with urllib.request.urlopen(
            request, timeout=float(target.get("timeout_seconds", HEALTHCHECK_TIMEOUT_SECONDS))
        ) as response:
            return int(response.status) == expect
    except urllib.error.HTTPError as exc:
        # Не-2xx (например 404 при expect_status=404) urlopen поднимает
        # HTTPError; это валидный HTTP-ответ, статус которого и проверяем.
        code = exc.code
        try:
            exc.close()
        except Exception:
            pass
        return int(code) == expect


def _tcp_healthy(target: Mapping[str, Any]) -> bool:
    with socket.create_connection(
        (str(target["host"]), int(target["port"])),
        timeout=float(target.get("timeout_seconds", HEALTHCHECK_TIMEOUT_SECONDS)),
    ):
        return True


def _run_healthcheck_command(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout: float,
) -> bool:
    """Выполнить command-healthcheck отдельной группой процессов.

    Как и entrypoint, команда становится лидером своей сессии (POSIX).
    Группа убивается в ``finally`` при любом исходе: по таймауту (проба
    вернёт False), по Ctrl-C/SystemExit (группа убирается, исключение
    пробрасывается) и после успеха, когда команда могла оставить фоновых
    детей. Вывод не используется и не логируется.
    """
    try:
        process = subprocess.Popen(
            list(argv),
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            **_spawn_kwargs(),
        )
    except (OSError, ValueError):
        return False
    pgid = process.pid if os.name == "posix" else None
    try:
        process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        return False
    finally:
        # Чистим группу при всех исходах: по таймауту, по Ctrl-C/SystemExit
        # (сначала убираем группу, потом пробрасываем) и после успеха, когда
        # команда могла оставить фоновых детей.
        _kill_process_group(process, pgid)
    return process.returncode == 0


def check_health(
    module: Any,
    module_dir: str | Path,
    *,
    timeout: float | None = None,
    parent_env: Mapping[str, str] | None = None,
) -> bool:
    """Выполнить healthcheck модуля без секретов в окружении. Fail-closed."""
    if timeout is None:
        timeout = HEALTHCHECK_TIMEOUT_SECONDS
    directory = Path(module_dir).resolve()
    target = module.healthcheck
    kind = target.get("type") if isinstance(target, Mapping) else None
    try:
        if kind == "http":
            return _http_healthy(target)
        if kind == "tcp":
            return _tcp_healthy(target)
        env = base_env(directory, parent_env)
        if "command" in target:
            # Shell не используется: строка разбирается в argv, поэтому
            # метасимволы (`;`, `|`, `>`, ...) становятся литеральными аргументами.
            argv = shlex.split(str(target["command"]))
        else:
            argv = [str(item) for item in target["argv"]]
        if not argv:
            return False
        return _run_healthcheck_command(argv, cwd=directory, env=env, timeout=timeout)
    except (Exception, SystemExit):
        # Текст исключения не логируем: healthcheck не имеет доступа к секретам,
        # но URL/ошибка сети тоже не должны попадать в вывод шины.
        return False
