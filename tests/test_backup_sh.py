#!/usr/bin/env python3
"""backup.sh tests with a fake mysqldump on PATH: atomic rename,
partial cleanup on failure, retention pruning of matching files only,
same-filesystem warning, retention validation. No real database."""

import gzip
import os
import shutil
import stat
import subprocess
import time

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO, "backup.sh")


def _run(tmp_path, mysqldump_body, extra_env=None):
    bindir = tmp_path / "bin"
    bindir.mkdir(exist_ok=True)
    fake = bindir / "mysqldump"
    fake.write_text("#!/bin/bash\n" + mysqldump_body)
    fake.chmod(0o755)
    backup_dir = tmp_path / "backups"
    env = {
        **os.environ,
        "PATH": f"{bindir}:{os.environ['PATH']}",
        "ENV_FILE": str(tmp_path / "no-such.env"),
        "BACKUP_DIR": str(backup_dir),
        "DB_PASSWORD": "-".join(["test", "password"]),
        "DB_NAME": "sensor_data",
    }
    env.pop("BACKUP_RETENTION_DAYS", None)
    if extra_env:
        env.update(extra_env)
    result = subprocess.run(
        [shutil.which("bash"), SCRIPT],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return result, backup_dir


def _age(path, days):
    old = time.time() - days * 86400
    os.utime(path, (old, old))


@pytest.mark.skipif(os.name != "posix", reason="bash script")
class TestBackupSh:
    def test_success_renames_partial_and_chmods(self, tmp_path):
        result, backup_dir = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        files = list(backup_dir.iterdir())
        assert len(files) == 1
        assert files[0].name.startswith("sensor_data-")
        assert files[0].name.endswith(".sql.gz")
        assert gzip.decompress(files[0].read_bytes()) == b"-- dump\n"
        assert stat.S_IMODE(files[0].stat().st_mode) == 0o600

    def test_failure_leaves_no_backup_or_partial(self, tmp_path):
        result, backup_dir = _run(
            tmp_path, "echo '-- partial dump'; exit 1\n"
        )
        assert result.returncode != 0
        assert list(backup_dir.iterdir()) == []

    def test_retention_prunes_only_matching_old_files(self, tmp_path):
        backup_dir = tmp_path / "backups"
        backup_dir.mkdir()
        old_match = backup_dir / "sensor_data-20200101-000000.sql.gz"
        old_other_db = backup_dir / "other-20200101-000000.sql.gz"
        old_unrelated = backup_dir / "notes.txt"
        recent_match = backup_dir / "sensor_data-29990101-000000.sql.gz"
        for path in (old_match, old_other_db, old_unrelated):
            path.write_bytes(b"x")
            _age(path, 40)
        recent_match.write_bytes(b"x")
        _age(recent_match, 1)
        result, _ = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        assert not old_match.exists()
        assert old_other_db.exists()
        assert old_unrelated.exists()
        assert recent_match.exists()
        assert "Pruned old backup" in result.stdout

    def test_retention_zero_disables_pruning(self, tmp_path):
        backup_dir = tmp_path / "backups"
        backup_dir.mkdir()
        old_match = backup_dir / "sensor_data-20200101-000000.sql.gz"
        old_match.write_bytes(b"x")
        _age(old_match, 400)
        result, _ = _run(
            tmp_path, "echo '-- dump'\n", {"BACKUP_RETENTION_DAYS": "0"}
        )
        assert result.returncode == 0, result.stderr
        assert old_match.exists()

    def test_invalid_retention_rejected(self, tmp_path):
        result, backup_dir = _run(
            tmp_path, "echo '-- dump'\n", {"BACKUP_RETENTION_DAYS": "soon"}
        )
        assert result.returncode != 0
        assert "BACKUP_RETENTION_DAYS" in result.stderr
        assert not backup_dir.exists() or list(backup_dir.iterdir()) == []

    def test_same_filesystem_warning(self, tmp_path):
        # tmp_path backup dir is on the same filesystem as the script
        # only if the checkout shares it; assert the warning appears
        # exactly when the device numbers match.
        result, backup_dir = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        same = os.stat(backup_dir).st_dev == os.stat(REPO).st_dev
        assert ("same filesystem" in result.stderr) == same


def _fake_bin(tmp_path, name, body):
    bindir = tmp_path / "bin"
    bindir.mkdir(exist_ok=True)
    fake = bindir / name
    fake.write_text("#!/bin/bash\n" + body)
    fake.chmod(0o755)
    return fake


@pytest.mark.skipif(os.name != "posix", reason="bash script")
class TestBackupShRereview:
    def test_exported_env_overrides_env_file(self, tmp_path):
        env_file = tmp_path / "custom.env"
        env_file.write_text(
            "DB_NAME=from_file\n"
            "DB_PASSWORD=file-password\n"
            f"BACKUP_DIR={tmp_path / 'file-backups'}\n"
        )
        capture = tmp_path / "cnf.txt"
        body = (
            'for arg in "$@"; do case "$arg" in '
            f'--defaults-extra-file=*) cat "${{arg#*=}}" > {capture};; '
            "esac; done\n"
            "echo '-- dump'\n"
        )
        result, backup_dir = _run(
            tmp_path, body, {"ENV_FILE": str(env_file)})
        assert result.returncode == 0, result.stderr
        files = list(backup_dir.iterdir())
        assert len(files) == 1
        assert files[0].name.startswith("sensor_data-")  # exported wins
        cnf = capture.read_text()
        assert 'password="test-password"' in cnf  # exported wins
        assert "file-password" not in cnf
        assert not (tmp_path / "file-backups").exists()

    def test_same_second_collision_gets_suffix(self, tmp_path):
        _fake_bin(tmp_path, "date", "echo 20260101-000000\n")
        first, backup_dir = _run(tmp_path, "echo '-- one'\n")
        second, _ = _run(tmp_path, "echo '-- two'\n")
        assert first.returncode == 0, first.stderr
        assert second.returncode == 0, second.stderr
        names = sorted(p.name for p in backup_dir.iterdir())
        assert names == [
            "sensor_data-20260101-000000-2.sql.gz",
            "sensor_data-20260101-000000.sql.gz",
        ]
        contents = {
            gzip.decompress((backup_dir / name).read_bytes())
            for name in names
        }
        assert contents == {b"-- one\n", b"-- two\n"}

    def test_planted_symlink_not_followed_or_clobbered(self, tmp_path):
        _fake_bin(tmp_path, "date", "echo 20260101-000000\n")
        backup_dir = tmp_path / "backups"
        backup_dir.mkdir()
        outside = tmp_path / "outside.txt"
        outside.write_text("original")
        link = backup_dir / "sensor_data-20260101-000000.sql.gz"
        link.symlink_to(outside)
        result, _ = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        assert outside.read_text() == "original"
        assert link.is_symlink()
        published = backup_dir / "sensor_data-20260101-000000-2.sql.gz"
        assert published.is_file() and not published.is_symlink()
        assert gzip.decompress(published.read_bytes()) == b"-- dump\n"
        assert not list(backup_dir.glob("*.partial.*"))

    def test_pruning_failure_does_not_fail_backup(self, tmp_path):
        _fake_bin(tmp_path, "find", "echo 'find exploded' >&2; exit 1\n")
        result, backup_dir = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        assert "pruning old backups" in result.stderr
        assert len(list(backup_dir.iterdir())) == 1

    def test_password_newline_rejected(self, tmp_path):
        result, backup_dir = _run(
            tmp_path, "echo '-- dump'\n",
            {"DB_PASSWORD": "\n".join(["line-one", "line-two"])})
        assert result.returncode != 0
        assert "DB_PASSWORD" in result.stderr
        assert "newline" in result.stderr
        assert not backup_dir.exists() or list(backup_dir.iterdir()) == []

    def test_password_special_chars_escaped_in_option_file(self, tmp_path):
        capture = tmp_path / "cnf.txt"
        body = (
            'for arg in "$@"; do case "$arg" in '
            f'--defaults-extra-file=*) cat "${{arg#*=}}" > {capture};; '
            "esac; done\n"
            "echo '-- dump'\n"
        )
        password = ''.join(['a"b', chr(92), 'c#d;e f'])
        result, _ = _run(tmp_path, body, {"DB_PASSWORD": password})
        assert result.returncode == 0, result.stderr
        assert 'password="a\\"b\\\\c#d;e f"' in capture.read_text()


@pytest.mark.skipif(os.name != "posix", reason="bash script")
class TestBackupShNoHardLinks:
    def test_falls_back_to_rename_when_ln_fails(self, tmp_path):
        # e.g. FAT USB backup drive: hard links unsupported.
        _fake_bin(tmp_path, "ln", "exit 1\n")
        result, backup_dir = _run(tmp_path, "echo '-- dump'\n")
        assert result.returncode == 0, result.stderr
        files = list(backup_dir.iterdir())
        assert len(files) == 1
        assert gzip.decompress(files[0].read_bytes()) == b"-- dump\n"
