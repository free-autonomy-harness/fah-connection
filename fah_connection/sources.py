#!/usr/bin/env python3
"""Загрузка внешних leaf-модулей по пину ``repo`` + ``sha`` (P8.1-followup).

Запись реестра с полем ``sha`` означает внешний модуль: исполняемого кода в
дереве шины нет, источник забирается из репозитория строго в указанный commit
SHA. Плавающие ссылки запрещены контрактом: только полный 40-hex SHA коммита
(не ветка, не тег, не ``latest`` и не сокращённый SHA).

Безопасность (fail-closed):

- кэш живёт ВНЕ дерева ``fah-connection`` (``FAH_MODULE_CACHE`` или
  ``$XDG_CACHE_HOME/fah-connection/modules``); кэш внутри дерева шины
  отвергается;
- после checkout ``HEAD`` детерминированно сверяется с пином; переиспользуется
  только кэш с тем же ``HEAD`` и без правок отслеживаемых файлов;
- токен приватного репозитория берётся только из env загрузчика
  (``FAH_MODULE_FETCH_TOKEN``) и передаётся git через env-конфигурацию: он не
  попадает ни в argv, ни в логи, ни в окружение модуля (executor передаёт
  модулю только базовые переменные и его ``required_secrets``);
- тексты ошибок не содержат URL, stderr git или значения токена.
"""
from __future__ import annotations

import base64
import fcntl
import os
import re
import shutil
import stat
import subprocess
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Mapping

__all__ = [
    "CACHE_ENV",
    "DEFAULT_REMOTE_BASE",
    "ModuleSourceError",
    "ModuleSourceLoader",
    "TOKEN_ENV",
    "default_cache_dir",
    "normalize_pin",
]

CONNECTION_ROOT = Path(__file__).resolve().parents[1]

PIN_RE = re.compile(r"^[0-9a-fA-F]{40}$")
REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")

CACHE_ENV = "FAH_MODULE_CACHE"
TOKEN_ENV = "FAH_MODULE_FETCH_TOKEN"
DEFAULT_REMOTE_BASE = "https://github.com"
GIT_TIMEOUT_SECONDS = 120.0

# Минимум окружения для git: без HOME и без чужих токенов; git-конфиг
# пользователя и системы не читается (GIT_CONFIG_GLOBAL/SYSTEM в _git_env).
_GIT_ENV_KEYS = ("PATH", "LANG", "LC_ALL", "TZ", "TMPDIR")

# Лимит размера локального .git/config кэша, который мы согласны разбирать.
CONFIG_MAX_BYTES = 1024 * 1024

# Опасные секции/ключи локального .git/config кэша (fail-closed).
#   filter.*.clean/smudge/process/required — исполнение произвольного кода
#     через git-фильтры (diff/checkout/status с фильтрами);
#   include.* / includeif.* — подмешивание внешнего конфига с теми же
#     секциями (обход сканирования);
#   core.attributesfile — внешний файл атрибутов с filter=/diff=;
#   core.worktree — увод git в чужой рабочий каталог;
#   core.fsmonitor / core.hookspath — исполнение хуков (в env git лежит
#     GIT_CONFIG_VALUE_0 с fetch-токеном);
#   extensions.worktreeconfig — включает чтение .git/config.worktree, который
#     `git config --file .git/config` не видит (обходит скан .git/config):
#     туда можно положить filter.*.clean=<hook> и получить исполнение кода;
#   diff.external / core.sshcommand / core.editor / credential.helper —
#     нашими командами не исполняются (--no-ext-diff есть, ssh/editor/credential
#     не зовутся), но дешёвая fail-closed страховка от будущих вызовов git.
# core.autocrlf/core.eol/core.safecrlf код не исполняют (только переводы
# строк) и не запрещаются; git diff --no-textconv не зовёт external diff.
_DANGEROUS_CONFIG_PREFIXES = (
    "filter.",
    "include.",
    "includeif.",
    "core.attributesfile",
    "core.worktree",
    "core.fsmonitor",
    "core.hookspath",
    "extensions.worktreeconfig",
    "diff.external",
    "core.sshcommand",
    "core.editor",
    "credential.helper",
)
_RAW_CONFIG_SECTION_RE = re.compile(
    r"(?im)^\s*\[\s*(?:filter|include|includeif)(?:\s|\]|\")"
)
_RAW_CONFIG_KEY_RE = re.compile(
    r"(?im)^\s*(?:attributesfile|worktree|fsmonitor|hookspath|worktreeconfig"
    r"|sshcommand|editor|helper|external)\s*="
)
# Секция [extensions] с worktreeconfig (в т.ч. в многострочной секции).
_RAW_CONFIG_EXTENSIONS_RE = re.compile(
    r"(?ims)^\s*\[\s*extensions\s*\][^\[]*?^\s*worktreeconfig\s*="
)


class ModuleSourceError(RuntimeError):
    """Внешний модуль не удалось получить или проверить (fail-closed).

    ``reason`` — короткий безопасный код для отчёта/тестов; текст никогда не
    содержит URL, stderr git или токен.
    """

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        message = reason if not detail else f"{reason}: {detail}"
        super().__init__(message)


def normalize_pin(value: object) -> str:
    """Пин источника: только полный 40-hex commit SHA, в нижнем регистре."""
    if not isinstance(value, str) or not PIN_RE.fullmatch(value):
        raise ModuleSourceError(
            "pin-invalid",
            "sha must be a full 40-hex commit SHA (branches, tags and short SHAs are forbidden)",
        )
    return value.lower()


def _checked_repo(repo: object) -> str:
    if not isinstance(repo, str) or not REPO_RE.fullmatch(repo) or ".." in repo:
        raise ModuleSourceError("repo-invalid", "repo must look like owner/repo")
    return repo


def default_cache_dir(env: Mapping[str, str] | None = None) -> Path:
    """Каталог кэша загрузчика: ``FAH_MODULE_CACHE`` или XDG cache."""
    source = os.environ if env is None else env
    override = source.get(CACHE_ENV, "").strip()
    if override:
        return Path(override).expanduser()
    base = source.get("XDG_CACHE_HOME", "").strip()
    root = Path(base).expanduser() if base else Path.home() / ".cache"
    return root / "fah-connection" / "modules"


@dataclass(frozen=True)
class ModuleSource:
    """Материализованный внешний модуль: репозиторий на пине и его каталог."""

    repo: str
    sha: str
    directory: Path


class ModuleSourceLoader:
    """Fetch внешнего репозитория строго в pinned SHA во внешний кэш.

    ``remote_base`` существует для офлайн-тестов на локальных git-репозиториях
    (``file://``); в рантайме по умолчанию только ``https://github.com``.
    """

    def __init__(
        self,
        *,
        cache_dir: str | os.PathLike[str] | None = None,
        remote_base: str = DEFAULT_REMOTE_BASE,
        env: Mapping[str, str] | None = None,
        git: str = "git",
        timeout: float = GIT_TIMEOUT_SECONDS,
    ) -> None:
        self.env = dict(os.environ if env is None else env)
        self.cache_dir = (
            Path(cache_dir) if cache_dir is not None else default_cache_dir(self.env)
        )
        base = str(remote_base).rstrip("/")
        if not base:
            raise ModuleSourceError("remote-invalid", "remote base must not be empty")
        self.remote_base = base
        self.git = git
        self.timeout = timeout

    # --- пути и блокировки --------------------------------------------------

    def _cache_root(self) -> Path:
        try:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ModuleSourceError("cache-invalid", "cannot create cache directory") from exc
        root = self.cache_dir.resolve()
        if root == CONNECTION_ROOT or CONNECTION_ROOT in root.parents:
            raise ModuleSourceError(
                "cache-invalid", "cache must live outside the fah-connection tree"
            )
        return root

    @staticmethod
    def _cache_key(repo: str, sha: str) -> str:
        return f"{repo.replace('/', '@')}-{sha}"

    @contextmanager
    def _locked(self, root: Path, key: str) -> Iterator[int]:
        """Эксклюзивная блокировка на ключ кэша (O_NOFOLLOW: symlink запрещён)."""

        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(root / f"{key}.lock", flags, 0o600)
        except OSError as exc:
            raise ModuleSourceError("cache-invalid", "cache lock is not usable") from exc
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
            except OSError as exc:
                raise ModuleSourceError("cache-invalid", "cache lock is not usable") from exc
            yield fd
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    # --- git ---------------------------------------------------------------

    def _git_env(self) -> dict[str, str]:
        env = {key: self.env[key] for key in _GIT_ENV_KEYS if self.env.get(key)}
        env.setdefault("PATH", os.defpath)
        env["GIT_TERMINAL_PROMPT"] = "0"
        env["GIT_CONFIG_NOSYSTEM"] = "1"
        env["GIT_CONFIG_GLOBAL"] = os.devnull
        token = self.env.get(TOKEN_ENV, "").strip()
        if token:
            # Только env-based config: http.extraHeader не попадает в argv и в
            # логи. Само значение живёт в окружении git-процесса, не модуля.
            header = "Authorization: Basic " + base64.b64encode(
                f"x-access-token:{token}".encode("utf-8")
            ).decode("ascii")
            env["GIT_CONFIG_COUNT"] = "1"
            env["GIT_CONFIG_KEY_0"] = "http.extraHeader"
            env["GIT_CONFIG_VALUE_0"] = header
        return env

    def _git(self, directory: Path, args: list[str]) -> str:
        """Запустить git без shell; stdout возвращается, stderr не читается в текст."""

        command = [self.git, "-C", str(directory)]
        git_dir = directory / ".git"
        if os.path.lexists(git_dir):
            # .git из кэша не доверяем: файл/симлинк вместо каталога мог бы
            # увести git в чужой репозиторий; явные --git-dir/--work-tree
            # нейтрализуют core.worktree из подменённого .git/config.
            if git_dir.is_symlink() or not git_dir.is_dir():
                raise ModuleSourceError("git-failed", "invalid repository metadata")
            command += ["--git-dir", str(git_dir), "--work-tree", str(directory)]
        # Репозиторий-кэш может содержать подменённый .git/config с
        # fsmonitor/hooks, а в env git лежит GIT_CONFIG_VALUE_0 с fetch-токеном:
        # отключаем исполнение внешних хуков и пользовательский файл
        # исключений при всех вызовах. .gitignore и .git/info/exclude от
        # конфигурации не отключить — поэтому _worktree_clean не полагается
        # на ls-files --others вообще (см. обход рабочей копии там).
        command += [
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.excludesFile=/dev/null",
            *args,
        ]
        try:
            process = subprocess.Popen(
                command,
                env=self._git_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                start_new_session=True,
            )
        except (OSError, ValueError) as exc:
            raise ModuleSourceError("git-unavailable", "cannot start git") from exc
        try:
            stdout, _ = process.communicate(timeout=self.timeout)
        except subprocess.TimeoutExpired:
            self._kill(process)
            raise ModuleSourceError("git-timeout", "git operation timed out") from None
        finally:
            if process.poll() is None:  # pragma: no cover - communicate уже ждёт
                self._kill(process)
        if process.returncode != 0:
            # stderr (может содержать URL) не включается в ошибку.
            raise ModuleSourceError("git-failed", f"git exited {process.returncode}")
        return stdout or ""

    @staticmethod
    def _kill(process: "subprocess.Popen[str]") -> None:
        killed = False
        if os.name == "posix" and process.pid != os.getpgrp():
            # start_new_session=True делает pid лидером своей группы; проверка
            # «не своя группа» страхует от убийства процесса шины.
            try:
                os.killpg(process.pid, 9)
                killed = True
            except OSError:
                pass
        if not killed:
            try:
                process.kill()
            except OSError:
                pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:  # pragma: no cover
            pass

    def _head(self, directory: Path) -> str | None:
        try:
            return self._git(directory, ["rev-parse", "HEAD"]).strip().lower()
        except ModuleSourceError:
            return None

    @staticmethod
    def _read_regular_file(path: Path) -> bytes | None:
        """Прочитать обычный файл без гонок: O_NOFOLLOW|O_NONBLOCK + fstat.

        Никаких решений по ``os.path.isfile``/``lstat`` до open: проверка
        ``S_ISREG`` идёт по fstat уже открытого fd (FIFO не повесит open
        благодаря O_NONBLOCK; symlink отвергнет O_NOFOLLOW). Лимит размера —
        по fstat и по фактически прочитанным байтам. None = отказ.
        """
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            fd = os.open(path, flags)
        except OSError:
            return None
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return None
            if info.st_size > CONFIG_MAX_BYTES:
                return None
            chunks: list[bytes] = []
            total = 0
            while total <= CONFIG_MAX_BYTES:
                chunk = os.read(fd, CONFIG_MAX_BYTES + 1 - total)
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
            if total > CONFIG_MAX_BYTES:
                return None
            return b"".join(chunks)
        except OSError:
            return None
        finally:
            os.close(fd)

    def _config_file_safe(self, directory: Path, config_path: Path) -> bool:
        """Проверить один конфиг-файл кэша (без include, fail-closed)."""
        data = self._read_regular_file(config_path)
        if data is None:
            return False
        # Текстовая страховка поверх парсера git (fail-closed): секции
        # [filter ...]/[include]/[includeIf ...], [extensions] с
        # worktreeconfig и ключи attributesfile/worktree/fsmonitor/hooksPath/
        # sshCommand/editor/helper/external в любом регистре/пробелах.
        text = data.decode("utf-8", errors="replace")
        if (
            _RAW_CONFIG_SECTION_RE.search(text)
            or _RAW_CONFIG_KEY_RE.search(text)
            or _RAW_CONFIG_EXTENSIONS_RE.search(text)
        ):
            return False
        try:
            # --file не читает includes; --no-includes дублирует явно.
            # Путь к конфигу передаётся после -C и --git-dir/--work-tree,
            # -c core.fsmonitor=false/-c core.hooksPath=/dev/null стоят перед
            # подкомандой, как и в _git.
            out = self._git(
                directory,
                ["config", "--file", str(config_path), "--no-includes", "--list", "-z"],
            )
        except ModuleSourceError:
            return False
        entries = [item for item in out.split("\0") if item]
        for entry in entries:
            key = entry.split("\n", 1)[0].strip().lower()
            if not key:
                return False
            if any(key.startswith(prefix) for prefix in _DANGEROUS_CONFIG_PREFIXES):
                return False
        return True

    def _local_config_safe(self, directory: Path) -> bool:
        """Локальный .git/config кэша (и .git/config.worktree) безопасен.

        Читается как обычный файл (O_NOFOLLOW|O_NONBLOCK + fstat S_ISREG,
        лимит размера), парсится без include-раскрытия:
        ``git config --file ... --no-includes --list -z`` возвращает пары
        ``key\\nvalue\\0``; нам нужны только имена ключей (часть до первого
        ``\\n``). Любой матч префиксов ``_DANGEROUS_CONFIG_PREFIXES`` —
        кэш недоверенный (fail-closed).

        .git/config.worktree: при ``[extensions] worktreeConfig = true`` git
        читает его КАК ЧАСТЬ локального конфига (``--file .git/config`` его не
        видит), поэтому ``extensions.worktreeconfig`` сам по себе запрещён, а
        существующий .git/config.worktree проверяется тем же способом
        (symlink/FIFO/не-файл -> False). Проверка идёт ДО любого чтения
        worktree/diff в кэше.
        """
        git_dir = directory / ".git"
        if not self._config_file_safe(directory, git_dir / "config"):
            return False
        worktree_config = git_dir / "config.worktree"
        if os.path.lexists(worktree_config):
            # Файл есть — проверяем и требуем безопасность (fail-closed даже
            # без extensions.worktreeConfig: git его тогда не читает, но
            # наличие такого файла в кэше уже подозрительно).
            if not self._config_file_safe(directory, worktree_config):
                return False
        return True

    def _worktree_clean(self, directory: Path) -> bool:
        # status --porcelain обманывается update-index --assume-unchanged /
        # --skip-worktree (скрывают правку tracked). .gitignore,
        # .git/info/exclude и core.excludesFile обманывают git ls-files
        # --others: подсаженный файл можно скрыть от самого git, но не от
        # прямого обхода диска. Поэтому проверяем по отдельности:
        # ls-files -v показывает флаги индекса (только все 'H ' — чисто),
        # обход рабочей копии видит любые лишние файлы независимо от
        # exclude-фильтров, diff --quiet HEAD ловит правки/deletions без
        # assume-флагов.
        # ПЕРЕД любым вызовом git в кэше отвергаем недоверенный .git/config:
        # filter.*.clean/smudge/process исполняется при diff (его не выключает
        # --no-textconv), include/includeIf подмешивает внешний конфиг,
        # core.attributesFile/worktree/fsmonitor/hooksPath — векторы того же
        # класса. Нет фильтров в config — .gitattributes с filter= безвреден.
        if not self._local_config_safe(directory):
            return False
        try:
            flags = self._git(directory, ["ls-files", "-v"])
            tracked = self._git(directory, ["ls-files", "-z"])
        except ModuleSourceError:
            return False
        if any(not line.startswith("H ") for line in flags.splitlines()):
            return False
        if self._untracked_present(directory, tracked):
            return False
        try:
            self._git(
                directory,
                ["diff", "--no-ext-diff", "--no-textconv", "--quiet", "HEAD", "--"],
            )
        except ModuleSourceError:
            return False
        return True

    def _untracked_present(self, directory: Path, tracked: str) -> bool:
        """Любая запись на диске вне индекса — кэш грязный.

        ``git ls-files --others`` не используется: нет надёжного способа
        отключить exclude-фильтры (``.gitignore``, ``.git/info/exclude``,
        ``core.excludesFile``), поэтому рабочая копия обходится напрямую и
        каждая запись сверяется со списком отслеживаемых файлов
        (``git ls-files -z``). ``.git`` не сканируется — это метаданные
        кэша, а не содержимое модуля.
        """
        tracked_paths = {Path(item) for item in tracked.split("\0") if item}
        for root, dirs, files in os.walk(directory):
            dirs[:] = [name for name in dirs if name != ".git"]
            for name in files:
                if Path(root, name).relative_to(directory) not in tracked_paths:
                    return True
            for name in dirs:
                path = Path(root, name)
                if path.is_symlink() and path.relative_to(directory) not in tracked_paths:
                    return True
        return False

    # --- материализация ----------------------------------------------------

    def materialize(self, repo: str, sha: str) -> ModuleSource:
        """Вернуть кэш-каталог репозитория, проверенный на ``HEAD == sha``."""
        repo = _checked_repo(repo)
        pin = normalize_pin(sha)
        root = self._cache_root()
        key = self._cache_key(repo, pin)
        final = root / key
        if final.parent != root:
            raise ModuleSourceError("cache-invalid", "cache path escapes the cache root")
        with self._locked(root, key):
            if final.is_symlink():
                raise ModuleSourceError("cache-invalid", "cache entry must not be a symlink")
            if final.exists() or final.is_dir():
                if not final.is_dir():
                    raise ModuleSourceError(
                        "cache-invalid", "cache entry is not a directory"
                    )
                # Конфиг кэша проверяется ДО первого git-вызова (rev-parse/
                # ls-files/diff): filter.*.clean/include/core.attributesFile
                # могли бы исполнить код уже на этапе проверки HEAD/чистоты.
                if (
                    self._local_config_safe(final)
                    and self._head(final) == pin
                    and self._worktree_clean(final)
                ):
                    return ModuleSource(repo, pin, final)
                shutil.rmtree(final)
            self._fetch(repo, pin, root, final)
            return ModuleSource(repo, pin, final)

    def _fetch(self, repo: str, pin: str, root: Path, final: Path) -> None:
        url = f"{self.remote_base}/{repo}.git"
        tmp = Path(tempfile.mkdtemp(prefix=".fetch-", dir=root))
        try:
            self._git(tmp, ["init", "--quiet"])
            self._git(tmp, ["remote", "add", "origin", url])
            self._git(tmp, ["fetch", "--quiet", "--no-tags", "origin", pin])
            self._git(tmp, ["checkout", "--quiet", "--detach", "FETCH_HEAD"])
            head = self._head(tmp)
            if head != pin:
                raise ModuleSourceError(
                    "pin-mismatch", "checked out HEAD does not match the pinned SHA"
                )
            os.replace(tmp, final)
        finally:
            if tmp.exists():
                shutil.rmtree(tmp, ignore_errors=True)
