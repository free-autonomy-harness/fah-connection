"""Mutation wave 9: test-only coverage for survived fah_connection.sources guards."""
from __future__ import annotations

import base64
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fah_connection.sources import (
    CONFIG_MAX_BYTES,
    ModuleSourceError,
    ModuleSourceLoader,
    TOKEN_ENV,
    _RAW_CONFIG_EXTENSIONS_RE,
)
from support import GitModuleFixture, run_git

PATH_ENV = {"PATH": os.environ.get("PATH", os.defpath)}


class _FakeProcess:
    pid = 999999
    returncode = 0

    def __init__(self, command, **kwargs):
        self.command = command
        self.kwargs = kwargs
        self.captured.append((command, kwargs))

    @classmethod
    def reset(cls):
        cls.captured = []

    def communicate(self, timeout=None):
        return ("ok\n", "")

    def poll(self):
        return 0

    def kill(self):  # pragma: no cover - not expected while returncode=0
        pass

    def wait(self, timeout=None):
        return 0


class SourcesMut9Test(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.fixture = GitModuleFixture(self.base / "remote")
        self.sha = self.fixture.commit(
            {"module.yml": "name: sample\n", "run.py": "print('one')\n"}, "one"
        )
        self.fixture.publish()
        self.cache = self.base / "cache"
        self.loader = ModuleSourceLoader(
            cache_dir=self.cache,
            remote_base=self.fixture.remote_base,
            env=dict(PATH_ENV),
        )

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def _hook(self, name: str, marker: Path) -> Path:
        hook = self.base / name
        hook.write_text(f"#!/bin/sh\ntouch '{marker}'\nexit 0\n", encoding="utf-8")
        hook.chmod(0o755)
        return hook

    def test_fsmonitor_only_config_is_rejected_and_cache_recreated(self) -> None:
        # Голый .git/config только с core.fsmonitor (без core.worktree):
        # и однострочная форма (ловит парсер по префиксу core.fsmonitor,
        # RAW-регэкспы её не видят), и многострочная (ловит RAW-регэксп).
        source = self.loader.materialize("test/sample", self.sha)
        directory = source.directory
        marker = self.base / "fsmonitor-only-ran"
        hook = self._hook("fsmonitor-only.sh", marker)
        variants = (
            f"[core] fsmonitor = {hook}\n",
            f"[core]\n\tfsmonitor = {hook}\n",
        )
        for index, snippet in enumerate(variants):
            with self.subTest(variant=index):
                (directory / ".git" / "config").write_text(snippet, encoding="utf-8")
                self.assertFalse(self.loader._local_config_safe(directory))
                self.assertFalse(self.loader._worktree_clean(directory))
                reloaded = self.loader.materialize("test/sample", self.sha)
                self.assertFalse(marker.exists())
                config_text = (reloaded.directory / ".git" / "config").read_text(
                    encoding="utf-8"
                )
                self.assertNotIn("fsmonitor", config_text.lower())
                self.assertEqual(
                    (reloaded.directory / "run.py").read_text(encoding="utf-8"),
                    "print('one')\n",
                )
                self.assertEqual(
                    run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha
                )
                directory = reloaded.directory

    def test_bare_extensions_worktreeconfig_without_worktree_file_is_rejected(self) -> None:
        # [extensions] worktreeConfig=true БЕЗ .git/config.worktree: только
        # этот ключ, ловится префиксом extensions.worktreeconfig и/или RAW-страховкой.
        source = self.loader.materialize("test/sample", self.sha)
        directory = source.directory
        variants = (
            "[extensions]\n\tworktreeConfig = true\n",
            "[extensions] worktreeConfig = true\n",
            "[extensions]\n\tworktreeConfig\n",
        )
        for index, snippet in enumerate(variants):
            with self.subTest(variant=index):
                config_path = directory / ".git" / "config"
                with config_path.open("a", encoding="utf-8") as handle:
                    handle.write(snippet)
                self.assertFalse((directory / ".git" / "config.worktree").exists())
                self.assertFalse(self.loader._local_config_safe(directory))
                reloaded = self.loader.materialize("test/sample", self.sha)
                config_text = (reloaded.directory / ".git" / "config").read_text(
                    encoding="utf-8"
                )
                self.assertNotIn("worktreeconfig", config_text.lower())
                self.assertFalse(
                    (reloaded.directory / ".git" / "config.worktree").exists()
                )
                self.assertEqual(
                    (reloaded.directory / "run.py").read_text(encoding="utf-8"),
                    "print('one')\n",
                )
                self.assertEqual(
                    run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha
                )
                directory = reloaded.directory

    def test_raw_extensions_regex_rejects_when_git_parser_reports_nothing(self) -> None:
        # Текстовая страховка поверх парсера git: даже если `git config --list`
        # не вернул extensions.worktreeconfig (сбой/дрейф парсера), RAW-скан
        # многострочной секции [extensions] обязан отвергнуть конфиг.
        # Сама RAW-страховка существует и ловит многострочную секцию.
        self.assertIsNotNone(
            _RAW_CONFIG_EXTENSIONS_RE.search(
                "[extensions]\n\tworktreeConfig = true\n"
            )
        )
        source = self.loader.materialize("test/sample", self.sha)
        directory = source.directory
        config_path = directory / ".git" / "config"
        with config_path.open("a", encoding="utf-8") as handle:
            handle.write("[extensions]\n\tworktreeConfig = true\n")
        with mock.patch.object(self.loader, "_git", return_value="") as fake:
            self.assertFalse(self.loader._config_file_safe(directory, config_path))
        # RAW-страховка срабатывает ДО парсера: git не вызывался вовсе.
        self.assertFalse(fake.called)
        # Контроль: тот же мок на безопасном конфиге даёт True (мок реально
        # управляет парсерной веткой, а не ломает _git целиком).
        benign_dir = self.base / "benign-cache"
        (benign_dir / ".git").mkdir(parents=True)
        benign_config = benign_dir / ".git" / "config"
        benign_config.write_text("[core]\n\ttrustctfile = true\n", encoding="utf-8")
        with mock.patch.object(self.loader, "_git", return_value="") as fake:
            self.assertTrue(
                self.loader._config_file_safe(benign_dir, benign_config)
            )
        self.assertTrue(fake.called)

    def test_git_command_carries_disabling_config_flags(self) -> None:
        # Прямой _git обязан ставить -c core.fsmonitor=false и
        # -c core.hooksPath=/dev/null ДО аргументов подкоманды.
        source = self.loader.materialize("test/sample", self.sha)
        fake = type("FakeProcess", (_FakeProcess,), {"captured": []})
        with mock.patch("fah_connection.sources.subprocess.Popen", fake):
            out = self.loader._git(source.directory, ["rev-parse", "HEAD"])
        self.assertEqual(out, "ok\n")
        command, _kwargs = fake.captured[0]
        self.assertEqual(command[0], "git")
        self.assertIn("-C", command)
        self.assertIn(str(source.directory), command)
        self.assertIn("--git-dir", command)
        self.assertIn("--work-tree", command)
        configs = [
            command[i + 1]
            for i in range(len(command) - 1)
            if command[i] == "-c"
        ]
        self.assertIn("core.fsmonitor=false", configs)
        self.assertIn("core.hooksPath=/dev/null", configs)
        # Флаги стоят до подкоманды.
        self.assertEqual(command[-2:], ["rev-parse", "HEAD"])
        self.assertLess(command.index("-c"), command.index("rev-parse"))

    def test_git_env_drops_injected_config_and_home_keeps_only_token_config(self) -> None:
        home = self.base / "home"
        home.mkdir()
        (home / ".gitconfig").write_text(
            "[core]\n\tfsmonitor = /bin/true\n[mut9]\n\tmarker = leaked\n",
            encoding="utf-8",
        )
        injected = {
            **PATH_ENV,
            "HOME": str(home),
            "GIT_CONFIG_VALUE_0": "Authorization: Basic injected-secret",
            "GIT_CONFIG_KEY_0": "http.extraHeader",
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_PARAMETERS": "'core.fsmonitor=/bin/true'",
            "GIT_CONFIG_GLOBAL": str(home / ".gitconfig"),
            "GIT_ATTR_NOSYSTEM": "0",
            "GIT_EXTERNAL_DIFF": "/bin/true",
        }
        loader = ModuleSourceLoader(
            cache_dir=self.base / "cache-env",
            remote_base=self.fixture.remote_base,
            env=injected,
        )
        env = loader._git_env()
        self.assertEqual(env.get("GIT_TERMINAL_PROMPT"), "0")
        self.assertEqual(env.get("GIT_CONFIG_NOSYSTEM"), "1")
        self.assertEqual(env.get("GIT_CONFIG_GLOBAL"), os.devnull)
        for key in (
            "HOME",
            "GIT_CONFIG_VALUE_0",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_PARAMETERS",
            "GIT_ATTR_NOSYSTEM",
            "GIT_EXTERNAL_DIFF",
        ):
            self.assertNotIn(key, env)
        self.assertNotIn("injected-secret", repr(env))

        # _git передаёт в subprocess именно очищенный env (без GIT_CONFIG_VALUE_0).
        fake = type("FakeProcess", (_FakeProcess,), {"captured": []})
        plain = self.base / "plain-dir"
        plain.mkdir()
        with mock.patch("fah_connection.sources.subprocess.Popen", fake):
            loader._git(plain, ["config", "--get", "core.fsmonitor"])
        sub_env = fake.captured[0][1]["env"]
        for key in (
            "HOME",
            "GIT_CONFIG_VALUE_0",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_PARAMETERS",
            "GIT_CONFIG_GLOBAL",
        ):
            if key == "GIT_CONFIG_GLOBAL":
                self.assertEqual(sub_env.get(key), os.devnull)
            else:
                self.assertNotIn(key, sub_env)
        self.assertEqual(sub_env.get("GIT_CONFIG_NOSYSTEM"), "1")
        self.assertNotIn("injected-secret", repr(sub_env))

        # Токен даёт только собственную env-конфигурацию, а не инъекцию.
        token = "mut9-secret-token"
        token_loader = ModuleSourceLoader(
            cache_dir=self.base / "cache-env-token",
            remote_base=self.fixture.remote_base,
            env={**injected, TOKEN_ENV: token},
        )
        token_env = token_loader._git_env()
        expected = "Authorization: Basic " + base64.b64encode(
            f"x-access-token:{token}".encode("utf-8")
        ).decode("ascii")
        self.assertEqual(token_env.get("GIT_CONFIG_COUNT"), "1")
        self.assertEqual(token_env.get("GIT_CONFIG_KEY_0"), "http.extraHeader")
        self.assertEqual(token_env.get("GIT_CONFIG_VALUE_0"), expected)
        self.assertNotIn("injected-secret", repr(token_env))

        # Реальный git не читает подсунутый HOME/.gitconfig: если бы читал,
        # --get mut9.marker вернул бы "leaked" и код 0 (без исключения).
        with self.assertRaises(ModuleSourceError):
            loader._git(plain, ["config", "--get", "mut9.marker"])

    def test_read_regular_file_rejects_symlink_fifo_directory_and_oversize(self) -> None:
        regular = self.base / "regular-config"
        payload = b"[core]\n\ttrustctfile = true\n"
        regular.write_bytes(payload)
        self.assertEqual(
            ModuleSourceLoader._read_regular_file(regular), payload
        )

        # Symlink на ВАЛИДНЫЙ обычный файл (в т.ч. с опасным конфигом):
        # O_NOFOLLOW обязан вернуть None, иначе symlink был бы прочитан.
        victim = self.base / "victim-config"
        victim.write_text(
            "[core]\n\tfsmonitor = /bin/true\n", encoding="utf-8"
        )
        link = self.base / "symlink-config"
        link.symlink_to(victim)
        self.assertIsNone(ModuleSourceLoader._read_regular_file(link))

        benign = self.base / "benign-config"
        benign.write_text("[core]\n\ttrustctfile = true\n", encoding="utf-8")
        benign_link = self.base / "symlink-benign-config"
        benign_link.symlink_to(benign)
        self.assertIsNone(ModuleSourceLoader._read_regular_file(benign_link))

        # FIFO с буферизованными данными: без S_ISREG вернулись бы байты, а
        # не None; O_NONBLOCK не даёт open/read повиснуть.
        fifo = self.base / "config-fifo"
        os.mkfifo(fifo)
        keep_reader = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
        try:
            writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
            try:
                os.write(writer, payload)
            finally:
                os.close(writer)
            started = time.monotonic()
            self.assertIsNone(ModuleSourceLoader._read_regular_file(fifo))
            self.assertLess(time.monotonic() - started, 5.0)
        finally:
            os.close(keep_reader)

        directory = self.base / "config-dir"
        directory.mkdir()
        self.assertIsNone(ModuleSourceLoader._read_regular_file(directory))

        oversize = self.base / "oversize-config"
        oversize.write_bytes(b"a" * (CONFIG_MAX_BYTES + 1))
        self.assertIsNone(ModuleSourceLoader._read_regular_file(oversize))
        exact = self.base / "exact-limit-config"
        exact.write_bytes(b"b" * CONFIG_MAX_BYTES)
        data = ModuleSourceLoader._read_regular_file(exact)
        self.assertIsNotNone(data)
        self.assertEqual(len(data), CONFIG_MAX_BYTES)

    def test_cache_config_symlink_to_regular_file_is_rejected(self) -> None:
        # На уровне кэша: .git/config — symlink на существующий обычный файл.
        # Даже безопасный на вид файл-цель не должен приниматься (O_NOFOLLOW).
        for name, content in (
            (
                "dangerous",
                "[core]\n\tfsmonitor = /bin/true\n",
            ),
            (
                "benign",
                "[core]\n\ttrustctfile = true\n",
            ),
        ):
            with self.subTest(name=name):
                loader = ModuleSourceLoader(
                    cache_dir=self.base / f"cache-symlink-{name}",
                    remote_base=self.fixture.remote_base,
                    env=dict(PATH_ENV),
                )
                source = loader.materialize("test/sample", self.sha)
                directory = source.directory
                victim = self.base / f"victim-{name}"
                victim.write_text(content, encoding="utf-8")
                config_path = directory / ".git" / "config"
                config_path.unlink()
                config_path.symlink_to(victim)
                self.assertFalse(loader._local_config_safe(directory))
                reloaded = loader.materialize("test/sample", self.sha)
                new_config = reloaded.directory / ".git" / "config"
                self.assertFalse(new_config.is_symlink())
                self.assertTrue(new_config.is_file())
                self.assertEqual(
                    (reloaded.directory / "run.py").read_text(encoding="utf-8"),
                    "print('one')\n",
                )
                self.assertEqual(
                    run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha
                )


if __name__ == "__main__":
    unittest.main()
