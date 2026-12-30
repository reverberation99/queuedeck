from .sonarr_calendar import calendar_rows
import os
from datetime import datetime, timedelta, timezone

import requests

import time

import hashlib
from collections import OrderedDict
from threading import Lock

# One compact catalog per Sonarr connection. Only retain fields needed for matching.
_catalogs = OrderedDict()
_guard = Lock()
_refresh = [Lock() for _ in range(32)]
_fields = ("id", "titleSlug", "slug", "tvdbId", "imdbId", "tmdbId", "title", "year")


def get_series_slug_map(force: bool = False) -> dict[int, str]:
    try:
        rows = _get_all_series_cached(force)
    except (requests.RequestException, ValueError, RuntimeError):
        return {}
    return {row["id"]: str(row.get("titleSlug") or row.get("slug")).strip()
            for row in rows if row.get("titleSlug") or row.get("slug")}


def _get_setting_safe(key: str, default: str = "") -> str:
    """
    Admin-managed per-user settings first, then legacy user settings,
    then global app settings, then default.
    """
    try:
        from app.models_settings import get_current_user_scoped_setting
        v = get_current_user_scoped_setting(key, default="")
        if v is not None and str(v).strip() != "":
            return str(v).strip()
    except Exception:
        pass
    return default


def _cfg(db_key: str, env_key: str, fallback: str = "") -> str:
    v = _get_setting_safe(db_key, default="")
    if v:
        return v
    return os.getenv(env_key, fallback).strip()


def _sonarr_headers():
    api_key = _cfg("sonarr_api_key", "SONARR_API_KEY", "")
    if not api_key:
        raise RuntimeError("SONARR_API_KEY is not set (and sonarr_api_key not set in settings)")
    return {"X-Api-Key": api_key}


def _sonarr_base():
    base = _cfg("sonarr_url", "SONARR_URL", "").rstrip("/")
    if not base:
        raise RuntimeError("SONARR_URL is not set (and sonarr_url not set in settings)")
    return base


def _sonarr_get(path: str, params: dict | None = None):
    """
    Internal helper for GET requests to Sonarr.
    """
    base = _sonarr_base()
    url = f"{base}{path}"
    r = requests.get(url, headers=_sonarr_headers(), params=params, timeout=30)
    r.raise_for_status()
    return r.json()


def get_upcoming(days: int = 7):
    """
    Returns Sonarr calendar items for the next N days (UTC window).
    """
    days = max(1, min(days, 30))  # clamp 1–30

    start = datetime.now(timezone.utc)
    end = start + timedelta(days=days)

    params = {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "includeSeries": "true",
        "includeEpisodeFile": "false",
        "unmonitored": "false",
    }

    return calendar_rows(_sonarr_base(), _sonarr_headers(), params)


def get_calendar(start: str, end: str):
    """
    Returns Sonarr calendar items between two dates.
    start/end format: YYYY-MM-DD
    Used for 'missing' (aired but not downloaded).
    """
    params = {
        "start": start,
        "end": end,
        "includeSeries": "true",
        "includeEpisodeFile": "true",   # needed for hasFile
        "includeImages": "true",
        "unmonitored": "false",
    }

    return calendar_rows(_sonarr_base(), _sonarr_headers(), params)


def get_queue(page_size: int = 200, *, complete=False):
    from ..downloads import read_pages
    params = {"pageSize": max(1, min(page_size, 2000)), "includeSeries": "true", "includeEpisode": "true"}
    rows, partial = read_pages(_sonarr_get, params, complete)
    return (rows, partial) if complete else rows


# Cached Sonarr requested-series lookup
_SONARR_REQ_TTL_SEC = 300  # 5 minutes


def _norm_title(s: str) -> str:
    s = (s or "").strip().lower()
    out = []
    for ch in s:
        if ch.isalnum():
            out.append(ch)
        else:
            out.append(" ")
    return " ".join("".join(out).split())


def _get_all_series_cached(force: bool = False):
    base, headers = _sonarr_base(), _sonarr_headers()
    key = hashlib.sha256(repr((base, sorted(headers.items()))).encode()).digest()
    with _refresh[key[0] % len(_refresh)]:
        with _guard:
            entry = _catalogs.get(key)
            if not force and entry and entry[0] > time.monotonic():
                _catalogs.move_to_end(key)
                return [dict(row) for row in entry[1]]
            _catalogs.pop(key, None)
        r = requests.get(base + "/api/v3/series", headers=headers,
                         timeout=30, allow_redirects=False)
        if r.status_code != 200:
            raise requests.HTTPError("Sonarr catalog unavailable")
        data = r.json()
        if not isinstance(data, list) or any(
                not isinstance(row, dict) or type(row.get("id")) is not int for row in data):
            raise ValueError("Unexpected Sonarr catalog")
        rows = [{k: row[k] for k in _fields if k in row} for row in data]
        with _guard:
            _catalogs[key] = (time.monotonic() + _SONARR_REQ_TTL_SEC, rows)
            while len(_catalogs) > 16:
                _catalogs.popitem(last=False)
        return [dict(row) for row in rows]


def find_requested_series_batch(items: list[dict]) -> dict[str, dict]:
    """
    items: [{key, title, year, tmdb_id, imdb_id, tvdb_id, media_type}]
    returns: {key: {"in_sonarr": bool, "series_id": str, "title": str}}
    """
    out: dict[str, dict] = {}
    rows = _get_all_series_cached(force=False)

    by_tvdb: dict[str, dict] = {}
    by_imdb: dict[str, dict] = {}
    by_tmdb: dict[str, dict] = {}
    by_title_year: dict[str, dict] = {}

    for row in rows:
        if not isinstance(row, dict):
            continue

        tvdb_id = str(row.get("tvdbId") or "").strip()
        imdb_id = str(row.get("imdbId") or "").strip()
        tmdb_id = str(row.get("tmdbId") or "").strip()
        title = str(row.get("title") or "").strip()
        year = str(row.get("year") or "").strip()

        if tvdb_id:
            by_tvdb[tvdb_id] = row
        if imdb_id:
            by_imdb[imdb_id] = row
        if tmdb_id:
            by_tmdb[tmdb_id] = row
        if title:
            by_title_year[f"{_norm_title(title)}::{year}"] = row

    for raw in items:
        key = str(raw.get("key") or "").strip()
        media_type = str(raw.get("media_type") or "").strip().lower()
        if not key or media_type != "tv":
            continue

        tvdb_id = str(raw.get("tvdb_id") or "").strip()
        imdb_id = str(raw.get("imdb_id") or "").strip()
        tmdb_id = str(raw.get("tmdb_id") or "").strip()
        title = str(raw.get("title") or "").strip()
        year = str(raw.get("year") or "").strip()

        hit = None
        if tvdb_id and tvdb_id in by_tvdb:
            hit = by_tvdb[tvdb_id]
        elif imdb_id and imdb_id in by_imdb:
            hit = by_imdb[imdb_id]
        elif tmdb_id and tmdb_id in by_tmdb:
            hit = by_tmdb[tmdb_id]
        elif title:
            hit = by_title_year.get(f"{_norm_title(title)}::{year}")

        if hit:
            out[key] = {
                "in_sonarr": True,
                "series_id": str(hit.get("id") or ""),
                "title": str(hit.get("title") or title),
            }
        else:
            out[key] = {
                "in_sonarr": False,
                "series_id": "",
                "title": title,
            }

    return out

