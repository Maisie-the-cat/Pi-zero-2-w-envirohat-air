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
