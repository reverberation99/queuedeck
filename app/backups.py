"""Private local snapshots. The schedule and inventory live beside the live DB."""
import fcntl
import json
import logging
import os
import re
import secrets
import sqlite3
import tempfile
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

DEFAULT = dict(enabled=False, at="03:00", zone="UTC", keep=14)
NAME = re.compile(r"qd-(daily|manual)-[0-9]{8}T[0-9]{6}Z-[a-f0-9]{16}\.sqlite")


class Busy(Exception):
    pass


def valid(cfg):
    if not isinstance(cfg, dict) or cfg.keys() != DEFAULT.keys():
        return False
    if type(cfg["enabled"]) is not bool or type(cfg["keep"]) is not int or not 1 <= cfg["keep"] <= 90:
        return False
    if not isinstance(cfg["at"], str) or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", cfg["at"]):
        return False
    if not isinstance(cfg["zone"], str) or not re.fullmatch(r"[A-Za-z0-9_+/-]{1,64}", cfg["zone"]):
        return False
    try:
        if cfg["zone"] != "UTC":
            ZoneInfo(cfg["zone"])
        return True
    except (ValueError, ZoneInfoNotFoundError):
        return False


def atomic_json(path, obj):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w") as out:
        tmp = Path(out.name)
        try:
            json.dump(obj, out)
            out.flush()
            os.fsync(out.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


class Store:
    def __init__(self):
        self.db = Path(os.getenv("DB_PATH", "/data/queuedb.sqlite")).absolute()
        self.root = Path(os.getenv("QD_BACKUP_DIR") or self.db.parent / "backups")
        self.meta = self.db.with_name(self.db.name + ".backups.json")

    @contextmanager
    def lock(self):
        with open(str(self.meta) + ".lock", "a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Busy from None
            yield

    def read(self):
        try:
            data = json.loads(self.meta.read_text())
        except FileNotFoundError:
            return dict(config=DEFAULT.copy(), history=[], last_day="", failed=None)
        if not valid(data["config"]) or any(not NAME.fullmatch(n) for n in data["history"]):
            raise ValueError("Invalid backup configuration")
        return data

    def status(self):
        data = self.read()
        files = []
        for name in data["history"]:
            path = self.root / name
            if not path.is_symlink() and path.is_file():
                stat = path.stat()
                files.append(dict(name=name, size=stat.st_size, timestamp=int(stat.st_mtime)))
        return dict(config=data["config"], directory=str(self.root), history=files,
                    failed=data["failed"], missing=len(data["history"]) - len(files))

    def save(self, cfg):
        if not valid(cfg):
            raise ValueError("Invalid schedule")
        with self.lock():
            data = self.read()
            data["config"] = cfg
            atomic_json(self.meta, data)

    def snapshot(self, name):
        if not self.root.is_absolute() or self.root.is_symlink():
            raise ValueError("Invalid destination")
        if os.getenv("QD_BACKUP_DIR") and not self.root.is_dir():
            raise ValueError("Configured backup directory unavailable")
        self.root.mkdir(mode=0o700, exist_ok=True)
        deadline = time.monotonic() + 60

        def progress(*_):
            if time.monotonic() > deadline:
                raise TimeoutError

        with tempfile.TemporaryDirectory(dir=self.root, prefix=".qd-") as folder:
            tmp = Path(folder) / "snapshot.sqlite"
            tmp.touch(mode=0o600)
            with closing(sqlite3.connect(self.db.as_uri()+"?mode=ro", uri=True)) as src, \
                    closing(sqlite3.connect(tmp)) as dst:
                src.backup(dst, pages=256, progress=progress)
                dst.execute("PRAGMA journal_mode=DELETE")
            with closing(sqlite3.connect(tmp.as_uri()+"?mode=ro", uri=True)) as verify:
                if verify.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError("Integrity check failed")
                if verify.execute("PRAGMA foreign_key_check").fetchone():
                    raise ValueError("Foreign key check failed")
                verify.execute("SELECT id FROM users LIMIT 1")
            with tmp.open("rb") as handle:
                os.fsync(handle.fileno())
            tmp.rename(self.root / name)

    def run(self, daily=False, now=None):
        now = now or datetime.now(timezone.utc)
        with self.lock():
            data = self.read()
            cfg = data["config"]
            local = now.astimezone(timezone.utc if cfg["zone"] == "UTC" else ZoneInfo(cfg["zone"]))
            day = local.date().isoformat()
            if daily and (not cfg["enabled"] or local.strftime("%H:%M") < cfg["at"]
                          or data["last_day"] >= day):
                return False
            kind = "daily" if daily else "manual"
            name = f"qd-{kind}-{now.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}-{secrets.token_hex(8)}.sqlite"
            try:
                self.snapshot(name)
                data["history"].insert(0, name)
                if daily:
                    data["last_day"] = day
                data["failed"] = None
                atomic_json(self.meta, data)
                if daily:
                    snapshots = [n for n in data["history"] if n.startswith("qd-daily-")
                                 and (self.root / n).is_file() and not (self.root / n).is_symlink()]
                    for old in snapshots[cfg["keep"]:]:
                        (self.root / old).unlink()
                        data["history"].remove(old)
                    atomic_json(self.meta, data)
            except Exception:
                data["failed"] = int(time.time())
                atomic_json(self.meta, data)
                raise
            return True


def start_scheduler():
    store = Store()

    def loop():
        while True:
            time.sleep(60)
            try:
                if store.meta.exists() and store.read()["config"]["enabled"]:
                    store.run(daily=True)
            except Busy:
                continue
            except Exception:
                logging.getLogger("queuedeck").warning("Scheduled backup or retention failed")
                time.sleep(840)

    threading.Thread(target=loop, daemon=True, name="qd-backups").start()
