"""LEDBOT_DATA_DIR: where the database, its backups and winners.json live.

The Docker image sets it to its mounted data directory; unset, every path must
stay what it always was -- the weekly tests rely on the database path being
relative to the working directory. Modules are re-imported with monkeypatch,
which puts the originals back afterwards (see test_module_imports.py).
"""

import importlib
import sqlite3
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
MODULES = ("Functions", "cogs.giveaway", "scripts.backup_db", "scripts.gp_audit")


@pytest.fixture
def fresh(no_bot_run, monkeypatch):
    """Import the modules again under whatever LEDBOT_DATA_DIR the test set."""
    def load():
        for name in MODULES:
            monkeypatch.delitem(sys.modules, name, raising=False)
        loaded = {name: importlib.import_module(name) for name in MODULES}
        opened.append(loaded["Functions"].conn)
        return loaded
    opened = []
    yield load
    for conn in opened:
        conn.close()


def test_unset_keeps_every_path_as_it_was(fresh, monkeypatch):
    monkeypatch.delenv("LEDBOT_DATA_DIR", raising=False)
    modules = fresh()
    assert modules["Functions"].DB_PATH == "DatabaseLedBot.db"
    assert modules["cogs.giveaway"].WINNERS_FILE == "winners.json"
    assert modules["scripts.backup_db"].DB_PATH == REPO_ROOT / "DatabaseLedBot.db"
    assert modules["scripts.backup_db"].BACKUPS_DIR == REPO_ROOT / "Backups"
    assert modules["scripts.gp_audit"].DB_PATH == REPO_ROOT / "DatabaseLedBot.db"


def test_set_moves_all_of_them_into_the_data_directory(fresh, monkeypatch, tmp_path):
    monkeypatch.setenv("LEDBOT_DATA_DIR", str(tmp_path))
    modules = fresh()
    db = tmp_path / "DatabaseLedBot.db"
    assert Path(modules["Functions"].DB_PATH) == db
    assert Path(modules["cogs.giveaway"].WINNERS_FILE) == tmp_path / "winners.json"
    assert modules["scripts.backup_db"].DB_PATH == db
    assert modules["scripts.backup_db"].BACKUPS_DIR == tmp_path / "Backups"
    assert modules["scripts.gp_audit"].DB_PATH == db
    # The bot's own connection opened it there, in WAL mode, so its -wal and
    # -shm files land beside it.
    assert db.exists()
    assert sqlite3.connect(db).execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_the_weekly_backup_lands_in_the_data_directory(fresh, monkeypatch, tmp_path):
    monkeypatch.setenv("LEDBOT_DATA_DIR", str(tmp_path))
    backup = fresh()["scripts.backup_db"].run_backup()
    assert backup.parent == tmp_path / "Backups"
