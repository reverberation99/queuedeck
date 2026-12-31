import os
import sqlite3
from flask import g

# --- Schema management -------------------------------------------------

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS app_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    is_admin INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    last_login_at TEXT
);

CREATE TABLE IF NOT EXISTS user_settings (
    user_id INTEGER NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (user_id, key),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS user_admin_settings (
    user_id INTEGER NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (user_id, key),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS user_direct_recommendations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_user_id INTEGER NOT NULL,
    to_user_id INTEGER NOT NULL,
    media_kind TEXT NOT NULL,
    media_key TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    poster_url TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    seen INTEGER NOT NULL DEFAULT 0,
    UNIQUE(from_user_id, to_user_id, media_kind, media_key)
);

CREATE TABLE IF NOT EXISTS user_recommendation_state (
    user_id INTEGER NOT NULL,
    media_kind TEXT NOT NULL,
    media_key TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (user_id, media_kind, media_key)
);

CREATE TABLE IF NOT EXISTS user_media_feedback (
    user_id INTEGER NOT NULL,
    media_kind TEXT NOT NULL,
    media_key TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    poster_url TEXT NOT NULL DEFAULT '',
    rating INTEGER,
    recommended INTEGER NOT NULL DEFAULT 0,
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (user_id, media_kind, media_key),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    """
    Ensure required tables exist.
    Safe to run multiple times.
    """
    conn.executescript(_SCHEMA_SQL)
    # Older installs predate unread status. Serialize the check and upgrade
    # so simultaneous worker starts cannot add the same column twice.
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        columns = conn.execute("PRAGMA table_info(user_direct_recommendations)")
        if "seen" not in {row[1] for row in columns}:
            conn.execute("ALTER TABLE user_direct_recommendations ADD COLUMN seen INTEGER NOT NULL DEFAULT 0")


# --- Connection helpers ------------------------------------------------

def get_db() -> sqlite3.Connection:
    """
    Returns a per-request sqlite connection stored in flask.g
    """
    if "db" not in g:
        db_path = os.getenv("DB_PATH", "/data/queuedb.sqlite")
        os.makedirs(os.path.dirname(db_path), exist_ok=True)

        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")


        g.db = conn

    return g.db


def close_db(e=None):
    """
    Close the db at end of request if it exists.
    """
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_app(app):
    """
    Flask app hook for sqlite cleanup.
    """
    app.teardown_appcontext(close_db)
    with app.app_context():
        ensure_schema(get_db())
