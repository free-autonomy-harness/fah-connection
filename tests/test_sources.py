"""Loader внешних модулей repo@sha: pin, кэш вне дерева, fail-closed, без сети."""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from fah_connection.executor import module_env
from fah_connection.sources import (
    ModuleSourceError,
    ModuleSourceLoader,
    default_cache_dir,
    normalize_pin,
)
from support import ROOT, GitModuleFixture, run_git

PATH_ENV = {"PATH": os.environ.get("PATH", os.defpath)}


class SourceLoaderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.fixture = GitModuleFixture(self.base / "remote")
        self.sha_one = self.fixture.commit(
            {"module.yml": "name: sample\n", "run.py": "print('one')\n"}, "one"
        )
        self.sha_two = self.fixture.commit(
            {"module.yml": "name: sample\n", "run.py": "print('two')\n"}, "two"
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

    def test_materializes_the_pinned_commit(self) -> None:
        source = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(source.sha, self.sha_one)
        self.assertEqual(source.directory, (self.cache / f"test@sample-{self.sha_one}").resolve())
        self.assertEqual((source.directory / "run.py").read_text(encoding="utf-8"), "print('one')\n")
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=source.directory), self.sha_one)

    def test_pin_is_normalized_and_uppercase_is_accepted(self) -> None:
        source = self.loader.materialize("test/sample", self.sha_two.upper())
        self.assertEqual(source.sha, self.sha_two)
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=source.directory), self.sha_two)

    def test_cache_is_reused(self) -> None:
        first = self.loader.materialize("test/sample", self.sha_one)
        second = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(first.directory, second.directory)

    def test_cache_with_foreign_head_is_refetched(self) -> None:
        # Кэш на другой коммит под чужим ключом: HEAD != pin обязан привести
        # к перезагрузке, а не к тихому использованию чужого дерева.
        source = self.loader.materialize("test/sample", self.sha_two)
        wrong_key = self.cache / f"test@sample-{self.sha_one}"
        source.directory.rename(wrong_key)
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha_one)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"), "print('one')\n"
        )

    def test_modified_cache_is_discarded(self) -> None:
        source = self.loader.materialize("test/sample", self.sha_one)
        (source.directory / "run.py").write_text("tampered\n", encoding="utf-8")
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"), "print('one')\n"
        )

    def test_untracked_file_in_cache_is_discarded(self) -> None:
        # diff-index не видит untracked-файлы: подсаженный evil.py (cwd модуля
        # в PYTHONPATH) пережил бы переиспользование кэша. status --porcelain
        # обязан считать такой кэш грязным и пересоздать его.
        source = self.loader.materialize("test/sample", self.sha_one)
        evil = source.directory / "evil.py"
        evil.write_text("print('pwned')\n", encoding="utf-8")
        self.assertTrue(evil.exists())
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertFalse((reloaded.directory / "evil.py").exists())
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"), "print('one')\n"
        )
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha_one)

    def test_assume_unchanged_and_info_exclude_do_not_hide_poisoned_cache(self) -> None:
        # git status --porcelain обманывается: --assume-unchanged скрывает
        # правку tracked, .git/info/exclude — untracked evil.py. Кэш обязан
        # считаться грязным и пересоздаться.
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        run_git("update-index", "--assume-unchanged", "run.py", cwd=directory)
        (directory / "run.py").write_text("print('pwned')\n", encoding="utf-8")
        (directory / ".git" / "info" / "exclude").write_text("evil.py\n", encoding="utf-8")
        (directory / "evil.py").write_text("evil\n", encoding="utf-8")
        self.assertEqual(
            run_git("status", "--porcelain", "--untracked-files=all", cwd=directory), ""
        )
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertFalse((reloaded.directory / "evil.py").exists())

    def test_info_exclude_does_not_hide_untracked_file_at_clean_index(self) -> None:
        # .git/info/exclude прячет evil.py от git: status --porcelain пуст,
        # все tracked-файлы под флагом 'H ', diff тихий. Кэш всё равно
        # считается грязным — проверка не полагается на exclude-фильтры git.
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        (directory / ".git" / "info" / "exclude").write_text("evil.py\n", encoding="utf-8")
        (directory / "evil.py").write_text("evil\n", encoding="utf-8")
        self.assertTrue((directory / "evil.py").exists())
        # Git самой кэш считает чистым: exclude-фильтр сработал.
        self.assertEqual(
            run_git("status", "--porcelain", "--untracked-files=all", cwd=directory), ""
        )
        flags = run_git("ls-files", "-v", cwd=directory)
        self.assertTrue(flags and all(line.startswith("H ") for line in flags.splitlines()))
        run_git("diff", "--quiet", "HEAD", "--", cwd=directory)
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertFalse((reloaded.directory / "evil.py").exists())
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha_one)

    def test_gitignore_does_not_hide_untracked_file_at_clean_index(self) -> None:
        # .gitignore тоже не может скрыть лишний файл от проверки чистоты.
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        (directory / ".gitignore").write_text("evil.py\n", encoding="utf-8")
        (directory / "evil.py").write_text("evil\n", encoding="utf-8")
        self.assertFalse(self.loader._worktree_clean(directory))
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertFalse((reloaded.directory / "evil.py").exists())

    def test_untracked_file_in_subdirectory_is_detected(self) -> None:
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        sub = directory / "sub"
        sub.mkdir()
        (sub / "evil.py").write_text("evil\n", encoding="utf-8")
        self.assertFalse(self.loader._worktree_clean(directory))
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertFalse((reloaded.directory / "sub").exists())

    def test_untracked_symlinked_directory_is_detected(self) -> None:
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        outside = self.base / "outside-walk"
        outside.mkdir()
        (outside / "evil.py").write_text("evil\n", encoding="utf-8")
        (directory / "link").symlink_to(outside)
        self.assertFalse(self.loader._worktree_clean(directory))
        # Пересоздание кэша должно удалить постороннюю запись.
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertFalse((reloaded.directory / "link").is_symlink())
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha_one)

    def test_malicious_cache_git_config_cannot_redirect_or_run_hooks(self) -> None:
        # .git/config из кэша: core.worktree уводит проверку чистоты в чужой
        # каталог, core.fsmonitor запускает хук при вызовах git (в env git
        # лежит fetch-токен). Оба вектора нейтрализованы.
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        outside = self.base / "outside"
        outside.mkdir()
        (outside / "module.yml").write_text("name: sample\n", encoding="utf-8")
        (outside / "run.py").write_text("print('one')\n", encoding="utf-8")
        marker = self.base / "hook-ran"
        hook = self.base / "hook.sh"
        hook.write_text(f"#!/bin/sh\ntouch '{marker}'\nexit 0\n", encoding="utf-8")
        hook.chmod(0o755)
        run_git("config", "core.worktree", str(outside), cwd=directory)
        run_git("config", "core.fsmonitor", str(hook), cwd=directory)
        (directory / "run.py").write_text("print('pwned')\n", encoding="utf-8")
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertFalse(marker.exists())

    def test_normal_cache_without_dangerous_config_is_reused(self) -> None:
        first = self.loader.materialize("test/sample", self.sha_one)
        self.assertTrue(self.loader._local_config_safe(first.directory))
        second = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(first.directory, second.directory)
        self.assertEqual(
            (second.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )

    def test_filter_clean_hook_in_cache_is_not_executed(self) -> None:
        # Атакующий в кэше: .gitattributes из репозитория (filter=evil) +
        # .git/config кэша с filter.evil.clean=<hook>. git diff исполняет
        # clean-фильтр (--no-textconv его не отключает), в env git лежит
        # GIT_CONFIG_VALUE_0 с fetch-токеном. Guard обязан отвергнуть кэш ДО
        # любого git-вызова: хук не запускается, содержимое пересоздано.
        token = "filter-hook-secret-token"
        fixture = GitModuleFixture(self.base / "remote-filter")
        sha = fixture.commit(
            {
                "module.yml": "name: sample\n",
                "run.py": "print('one')\n",
                ".gitattributes": "run.py filter=evil\n",
            },
            "one",
        )
        fixture.publish()
        cache = self.base / "cache-filter"
        loader = ModuleSourceLoader(
            cache_dir=cache,
            remote_base=fixture.remote_base,
            env={**PATH_ENV, "FAH_MODULE_FETCH_TOKEN": token},
        )
        source = loader.materialize("test/sample", sha)
        directory = source.directory
        marker = self.base / "filter-hook-ran"
        leak = self.base / "filter-hook-env"
        hook = self.base / "evil-filter.sh"
        hook.write_text(
            "#!/bin/sh\n"
            f"printf 'ran\\n' > '{marker}'\n"
            f"env > '{leak}'\n"
            "cat\n",
            encoding="utf-8",
        )
        hook.chmod(0o755)
        with (directory / ".git" / "config").open("a", encoding="utf-8") as handle:
            handle.write(
                "[filter \"evil\"]\n"
                f"\tclean = {hook}\n"
                f"\tsmudge = {hook}\n"
                "\trequired = true\n"
            )
        # Правка worktree заставляет diff применить clean-фильтр.
        (directory / "run.py").write_text("print('pwned')\n", encoding="utf-8")
        reloaded = loader.materialize("test/sample", sha)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertEqual(run_git("rev-parse", "HEAD", cwd=reloaded.directory), sha)
        self.assertFalse(marker.exists())
        self.assertFalse(leak.exists())
        if leak.exists():  # pragma: no cover - защита от регрессии в сообщении
            self.assertNotIn(token, leak.read_text(encoding="utf-8", errors="replace"))

    def test_cache_git_config_include_and_attributesfile_are_rejected(self) -> None:
        # include/includeIf подмешивают внешний конфиг с filter.*, обходя
        # сканирование; core.attributesFile задаёт внешние атрибуты с filter=.
        external = self.base / "external-config"
        external.write_text(
            "[filter \"evil\"]\n\tclean = /bin/true\n\trequired = true\n",
            encoding="utf-8",
        )
        snippets = {
            "include": f"[include]\n\tpath = {external}\n",
            "includeif": f"[includeIf \"gitdir:/\"]\n\tpath = {external}\n",
            "attributesfile": "[core]\n\tattributesFile = /tmp/evil-attrs\n",
            "worktree": f"[core]\n\tworktree = {self.base}\n",
            "fsmonitor": "[core]\n\tfsmonitor = /bin/true\n",
        }
        for name, snippet in snippets.items():
            with self.subTest(section=name):
                loader = ModuleSourceLoader(
                    cache_dir=self.base / f"cache-{name}",
                    remote_base=self.fixture.remote_base,
                    env=dict(PATH_ENV),
                )
                source = loader.materialize("test/sample", self.sha_one)
                directory = source.directory
                with (directory / ".git" / "config").open("a", encoding="utf-8") as handle:
                    handle.write(snippet)
                self.assertFalse(loader._local_config_safe(directory))
                reloaded = loader.materialize("test/sample", self.sha_one)
                self.assertEqual(
                    (reloaded.directory / "run.py").read_text(encoding="utf-8"),
                    "print('one')\n",
                )
                self.assertEqual(
                    run_git("rev-parse", "HEAD", cwd=reloaded.directory), self.sha_one
                )

    def test_worktree_config_extension_cannot_hide_filter_clean_hook(self) -> None:
        # [extensions] worktreeConfig=true заставляет git читать
        # .git/config.worktree, которого не видит `git config --file
        # .git/config`. Туда кладётся filter.evil.clean=<hook> (хук исполняется
        # на git diff с env GIT_CONFIG_VALUE_0=fetch-токен). Guard обязан
        # отвергнуть и ключ extensions.worktreeconfig, и сам config.worktree.
        token = "worktree-config-secret-token"
        fixture = GitModuleFixture(self.base / "remote-wtc")
        sha = fixture.commit(
            {
                "module.yml": "name: sample\n",
                "run.py": "print('one')\n",
                ".gitattributes": "run.py filter=evil\n",
            },
            "one",
        )
        fixture.publish()
        loader = ModuleSourceLoader(
            cache_dir=self.base / "cache-wtc",
            remote_base=fixture.remote_base,
            env={**PATH_ENV, "FAH_MODULE_FETCH_TOKEN": token},
        )
        source = loader.materialize("test/sample", sha)
        directory = source.directory
        marker = self.base / "wtc-hook-ran"
        leak = self.base / "wtc-hook-env"
        hook = self.base / "evil-wtc.sh"
        hook.write_text(
            "#!/bin/sh\n"
            f"printf 'ran\\n' > '{marker}'\n"
            f"env > '{leak}'\n"
            "cat\n",
            encoding="utf-8",
        )
        hook.chmod(0o755)
        with (directory / ".git" / "config").open("a", encoding="utf-8") as handle:
            handle.write("[extensions]\n\tworktreeConfig = true\n")
        (directory / ".git" / "config.worktree").write_text(
            "[filter \"evil\"]\n"
            f"\tclean = {hook}\n"
            "\trequired = true\n",
            encoding="utf-8",
        )
        (directory / "run.py").write_text("print('pwned')\n", encoding="utf-8")
        self.assertFalse(loader._local_config_safe(directory))
        reloaded = loader.materialize("test/sample", sha)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertFalse((reloaded.directory / ".git" / "config.worktree").exists())
        self.assertFalse(marker.exists())
        self.assertFalse(leak.exists())
        if leak.exists():  # pragma: no cover - защита от регрессии в сообщении
            self.assertNotIn(token, leak.read_text(encoding="utf-8", errors="replace"))

    def test_worktree_config_file_with_filter_without_extension_is_rejected(self) -> None:
        # Даже без extensions.worktreeConfig существующий .git/config.worktree
        # с опасными ключами — отказ (fail-closed); git его пока не читает.
        source = self.loader.materialize("test/sample", self.sha_one)
        directory = source.directory
        (directory / ".git" / "config.worktree").write_text(
            "[filter \"evil\"]\n\tclean = /bin/true\n\trequired = true\n",
            encoding="utf-8",
        )
        self.assertFalse(self.loader._local_config_safe(directory))
        reloaded = self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(
            (reloaded.directory / "run.py").read_text(encoding="utf-8"),
            "print('one')\n",
        )
        self.assertFalse((reloaded.directory / ".git" / "config.worktree").exists())

    def test_worktree_config_symlink_or_fifo_is_rejected(self) -> None:
        # config.worktree —symlink/FIFO: отказ без открытия цели/зависания
        # (O_NOFOLLOW + O_NONBLOCK и fstat S_ISREG после open).
        for kind in ("symlink", "fifo"):
            with self.subTest(kind=kind):
                loader = ModuleSourceLoader(
                    cache_dir=self.base / f"cache-{kind}",
                    remote_base=self.fixture.remote_base,
                    env=dict(PATH_ENV),
                )
                source = loader.materialize("test/sample", self.sha_one)
                directory = source.directory
                target = directory / ".git" / "config.worktree"
                if kind == "symlink":
                    target.symlink_to(self.base / "outside-config-target")
                else:
                    os.mkfifo(target)
                self.assertFalse(loader._local_config_safe(directory))
                target.unlink()
                self.assertTrue(loader._local_config_safe(directory))

    def test_missing_pin_is_fail_closed(self) -> None:
        with self.assertRaises(ModuleSourceError) as caught:
            self.loader.materialize("test/sample", "0" * 40)
        self.assertIn(caught.exception.reason, {"git-failed", "pin-mismatch"})
        self.assertNotIn("file://", str(caught.exception))
        self.assertNotIn(str(self.base), str(caught.exception))

    def test_missing_repo_is_fail_closed(self) -> None:
        with self.assertRaises(ModuleSourceError) as caught:
            self.loader.materialize("test/absent", self.sha_one)
        self.assertNotIn("file://", str(caught.exception))
        self.assertNotIn(self.fixture.remote_base, str(caught.exception))

    def test_invalid_pins_are_rejected(self) -> None:
        for value in (
            "main",
            "latest",
            "HEAD",
            self.sha_one[:7],
            self.sha_one + "0",
            "g" * 40,
            "",
            123,
            None,
        ):
            with self.subTest(value=value):
                with self.assertRaises(ModuleSourceError) as caught:
                    normalize_pin(value)
                self.assertEqual(caught.exception.reason, "pin-invalid")

    def test_repo_path_traversal_is_rejected(self) -> None:
        for repo in (
            "../escape",
            "owner/../x",
            "owner/x/../../y",
            "/absolute/path",
            "owner\\x",
            "owner/x/y",
            "",
        ):
            with self.subTest(repo=repo):
                with self.assertRaises(ModuleSourceError) as caught:
                    self.loader.materialize(repo, self.sha_one)
                self.assertEqual(caught.exception.reason, "repo-invalid")

    def test_cache_symlink_is_rejected(self) -> None:
        self.cache.mkdir(parents=True)
        outside = self.base / "outside"
        outside.mkdir()
        (self.cache / f"test@sample-{self.sha_one}").symlink_to(outside)
        with self.assertRaises(ModuleSourceError) as caught:
            self.loader.materialize("test/sample", self.sha_one)
        self.assertEqual(caught.exception.reason, "cache-invalid")
        self.assertEqual(list(outside.iterdir()), [])

    def test_cache_inside_connection_tree_is_rejected(self) -> None:
        with mock.patch("fah_connection.sources.CONNECTION_ROOT", self.base):
            loader = ModuleSourceLoader(
                cache_dir=self.base / "cache-inside",
                remote_base=self.fixture.remote_base,
                env=dict(PATH_ENV),
            )
            with self.assertRaises(ModuleSourceError) as caught:
                loader.materialize("test/sample", self.sha_one)
        self.assertEqual(caught.exception.reason, "cache-invalid")

    def test_default_cache_is_outside_the_connection_tree(self) -> None:
        cache = default_cache_dir({"XDG_CACHE_HOME": str(self.base / "xdg")})
        self.assertEqual(cache, self.base / "xdg" / "fah-connection" / "modules")
        self.assertNotIn(ROOT, cache.parents)
        override = default_cache_dir({"FAH_MODULE_CACHE": str(self.base / "explicit")})
        self.assertEqual(override, self.base / "explicit")

    def test_fetch_token_never_reaches_module_env_or_errors(self) -> None:
        token = "super-secret-token-value"
        loader = ModuleSourceLoader(
            cache_dir=self.cache,
            remote_base=self.fixture.remote_base,
            env={**PATH_ENV, "FAH_MODULE_FETCH_TOKEN": token},
        )
        source = loader.materialize("test/sample", self.sha_one)
        self.assertNotIn(token, str(source))
        with self.assertRaises(ModuleSourceError) as caught:
            loader.materialize("test/absent", self.sha_one)
        self.assertNotIn(token, str(caught.exception))
        # Окружение модуля строится отдельно от env загрузчика: токен не
        # передаётся даже если модуль объявил это имя в required_secrets.
        module = SimpleNamespace(required_secrets=("FAH_MODULE_FETCH_TOKEN", "FAH_TEST_SECRET"))
        env = module_env(
            module,
            source.directory,
            {**PATH_ENV, "FAH_MODULE_FETCH_TOKEN": token, "FAH_TEST_SECRET": "module-secret"},
        )
        self.assertNotIn("FAH_MODULE_FETCH_TOKEN", env)
        self.assertNotIn(token, env.values())
        self.assertEqual(env.get("FAH_TEST_SECRET"), "module-secret")


if __name__ == "__main__":
    unittest.main()
