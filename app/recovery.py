"""Manage registered local backups. Restore only with all app workers stopped."""
import fcntl
import os
import secrets
import sqlite3
import stat
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from werkzeug.security import check_password_hash
from .backups import Store, NAME, atomic_json


def next_run(data, now=None):
    cfg = data["config"]
    if not cfg["enabled"]:
        return None
    now = now or datetime.now(timezone.utc)
    zone = timezone.utc if cfg["zone"] == "UTC" else ZoneInfo(cfg["zone"])
    local = now.astimezone(zone)
    if data["last_day"] > local.date().isoformat():
        return None
    # Compare local times exactly as the scheduler does, including DST skips.
    minute = now.replace(second=0, microsecond=0)
    for _ in range(1561):
        local = minute.astimezone(zone)
        if local.date().isoformat() > data["last_day"] and local.strftime("%H:%M") >= cfg["at"]:
            return int(max(now, minute).timestamp())
        minute += timedelta(minutes=1)
    return None


def selected(store, name):
    if not isinstance(name, str) or not NAME.fullmatch(name) or name not in store.read()["history"]:
        raise ValueError
    path = store.root / name
    if store.root.is_symlink() or not stat.S_ISREG(path.lstat().st_mode) or path.samefile(store.db):
        raise ValueError
    return path


def validate(db):
    db.execute("PRAGMA trusted_schema=OFF")
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise ValueError
    for table in ("users", "app_settings", "user_settings", "user_admin_settings"):
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
            raise ValueError
    if not db.execute("SELECT id,username,password_hash FROM users WHERE is_active=1 AND is_admin=1").fetchone():
        raise ValueError


@contextmanager
def verified(path):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        validate(db)
        yield db


def manage(store, action, name):
    with store.lock():
        path = selected(store, name)
        if action == "delete":
            data = store.read()
            path.unlink()
            data["history"].remove(name)
            atomic_json(store.meta, data)
        elif action == "verify":
            with verified(path):
                pass
        elif action == "download":
            return os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb")
        else:
            raise ValueError


def worker_guard(store, exclusive=False):
    guard = open(str(store.meta)+".workers", "a")
    try:
        fcntl.flock(guard, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
    except Exception:
        guard.close()
        raise
    return guard


def restore(store, name, username, password):
    with worker_guard(store, True), store.lock(), verified(selected(store, name)) as src, \
            closing(sqlite3.connect(store.db.as_uri()+"?mode=rw", uri=True)) as dst:
        query = "SELECT password_hash FROM users WHERE username=? AND is_admin=1 AND is_active=1"
        current = dst.execute(query, (username,)).fetchone()
        if not current or not check_password_hash(current[0], password) or not src.execute(query, (username,)).fetchone():
            raise ValueError
        safety = datetime.now(timezone.utc).strftime("qd-manual-%Y%m%dT%H%M%SZ-")+secrets.token_hex(8)+".sqlite"
        store.snapshot(safety)
        data = store.read()
        data["history"].insert(0, safety)
        atomic_json(store.meta, data)
        print("Verified pre-restore backup:", safety, flush=True)
        atomic_json(store.meta.with_suffix(".epoch"), secrets.token_hex(32))
        # SQLite performs the copy in a destination transaction, including WAL databases.
        src.backup(dst)
        validate(dst)
        return safety


def main():
    import getpass
    import sys
    if len(sys.argv) != 2 or not sys.stdin.isatty():
        sys.exit("Use an interactive terminal and supply one registered backup filename.")
    store = Store()
    name = sys.argv[1]
    try:
        selected(store, name)
        print("Target:", store.db, "\nSource:", name)
        print("All database changes since this backup will be replaced. Sign in with credentials from the backup.")
        user = input("Current admin username: ").strip()
        password = getpass.getpass("Current admin password: ")
        if input("Type RESTORE to continue: ") != "RESTORE":
            sys.exit("Cancelled.")
        restore(store, name, user, password)
    except BlockingIOError:
        sys.exit("Database in use. Stop all QueueDeck workers before recovery.")
    except Exception:
        sys.exit("Recovery did not complete. Check credentials, backup, access and storage before restarting.")
    print("Restored and verified. Restart QueueDeck and sign in again.")


if __name__ == "__main__":
    main()
