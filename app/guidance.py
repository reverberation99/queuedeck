"""On-demand US certifications and optional community topic votes."""
import hashlib
import os
import time
from pathlib import Path
from threading import Lock
import requests

_cache = {}
_calls = []
_lock = Lock()


def cached(key, loader):
    now = time.monotonic()
    with _lock:
        hit = _cache.get(key)
        if hit and hit[0] > now:
            return hit[1]
    value = loader()
    with _lock:
        if len(_cache) >= 256:
            _cache.pop(next(iter(_cache)))
        _cache[key] = (now + (3600 if value else 300), value)
    return value


class RateLimited(Exception):
    pass


def fetch(url, headers, params=None):
    if "X-API-KEY" in headers:
        with _lock:
            now = time.monotonic()
            _calls[:] = [t for t in _calls if now - t < 60]
            if len(_calls) >= 30:
                raise RateLimited
            _calls.append(now)
    response = requests.get(url, headers=headers, params=params, timeout=(3, 5), allow_redirects=False)
    if response.status_code == 429 and "X-API-KEY" in headers:
        raise RateLimited
    if response.status_code != 200:
        raise ValueError
    return response.json()


def ratings(media, tid, headers, params):
    endpoint = "release_dates" if media == "movie" else "content_ratings"
    data = fetch(f"https://api.themoviedb.org/3/{media}/{tid}/{endpoint}", headers, params)
    result = {}
    for country in data["results"]:
        if country.get("iso_3166_1") != "US":
            continue
        for row in country.get("release_dates", []) if media == "movie" else [country]:
            label = row.get("certification" if media == "movie" else "rating")
            if isinstance(label, str) and label.strip():
                tags = result.setdefault(label.strip()[:40], [])
                for tag in row.get("descriptors") or []:
                    if isinstance(tag, str) and tag.strip() and tag.strip()[:120] not in tags:
                        tags.append(tag.strip()[:120])
    return result


def community(media, tid, key):
    base = "https://www.doesthedogdie.com/api/v3/items"
    headers = {"X-API-KEY": key, "User-Agent": "QueueDeck/2.3"}
    items = fetch(base, headers, {"tmdb": tid})
    if not isinstance(items, list):
        raise ValueError
    types = {"movie"} if media == "movie" else {"tv", "tv show", "tv series", "television show", "television series"}
    matches = [i for i in items if str(i.get("tmdbId")) == str(tid)
               and str(i.get("itemTypeName")).strip().lower() in types]
    if len(matches) != 1:
        return []
    match = matches[0]
    item_id = int(match["id"])
    data = fetch(f"{base}/{item_id}", headers)
    if (str(data.get("tmdbId")) != str(tid) or data["id"] != item_id
            or data["itemTypeId"] != match["itemTypeId"]):
        return []
    rows = []
    for topic in data["topicItemStats"]:
        if not isinstance(topic, dict):
            continue
        yes, no = topic.get("yesSum"), topic.get("noSum")
        name = topic.get("topicName")
        if not isinstance(name, str) or type(yes) != int or type(no) != int or yes < 1 or no < 0:
            continue
        sev = topic.get("severity") or {}
        if not isinstance(sev, dict):
            sev = {}
        levels, counts = sev.get("levels") or [], sev.get("counts") or []
        votes = []
        if isinstance(levels, list) and isinstance(counts, list) and 2 <= len(levels) == len(counts) <= 4:
            votes = [[label[:40], count] for label, count in zip(levels, counts)
                     if isinstance(label, str) and type(count) == int and count > 0]
        rows.append(dict(name=name[:150], yes=yes, no=no, votes=votes))
    return sorted(rows, key=lambda r: -r["yes"])


def lookup(media, tid):
    from .routes_discover import _tmdb_auth_headers, _tmdb_auth_params, _tmdb_is_configured
    result = dict(ratings={}, topics=[], tmdb="off", community="off")
    if _tmdb_is_configured():
        try:
            headers, params = _tmdb_auth_headers(), _tmdb_auth_params()
            marker = hashlib.sha256(repr((headers, params)).encode()).digest()
            result["ratings"] = cached(("tmdb", marker, media, tid),
                                       lambda: ratings(media, tid, headers, params))
            result["tmdb"] = "ok"
        except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError):
            result["tmdb"] = "unavailable"
    try:
        _, key = credentials()
        if key:
            marker = hashlib.sha256(key.encode()).digest()
            result["topics"] = cached(("dtdd", marker, media, tid), lambda: community(media, tid, key))
            result["community"] = "ok"
    except RateLimited:
        result["community"] = "limited"
    except (OSError, requests.RequestException, ValueError, KeyError, TypeError, AttributeError):
        result["community"] = "unavailable"
    return result


def key_path():
    return Path(os.getenv("DB_PATH", "/data/queuedb.sqlite")).parent / ".qd-guidance-key"


def credentials():
    env = os.getenv("QD_DTDD_API_KEY", "").strip()
    if env:
        return "environment", env
    path = key_path()
    if path.is_symlink():
        raise OSError
    try:
        key = path.read_text().strip()
    except FileNotFoundError:
        key = ""
    return ("file" if key else "none"), key


def change_key(value):
    import tempfile
    path = key_path()
    if value is None:
        path.unlink(missing_ok=True)
    else:
        with tempfile.NamedTemporaryFile(mode="w",dir=path.parent,delete=False) as out:
            tmp = Path(out.name)
            try:
                out.write(value)
                out.flush()
                os.fsync(out.fileno())
                os.replace(tmp, path)
            finally:
                tmp.unlink(missing_ok=True)
    with _lock:
        _cache.clear()


def test_key(key):
    try:
        response = requests.get("https://www.doesthedogdie.com/api/v3/itemtypes",
                                headers={"X-API-KEY":key,"User-Agent":"QueueDeck/2.3"},
                                timeout=(3,5), allow_redirects=False)
        if response.status_code in (401,403):
            return "rejected"
        if response.status_code == 429:
            return "limited"
        if response.status_code == 200 and isinstance(response.json(),list):
            return "accepted"
    except (requests.RequestException, ValueError):
        pass
    return "unavailable"
