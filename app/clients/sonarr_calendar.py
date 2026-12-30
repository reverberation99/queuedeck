"""Sonarr calendar compatibility. Keep the credentials supplied by each caller."""
import os
import requests
import hashlib
import time
from threading import Lock

_catalogs = {}
_locks = [Lock() for _ in range(16)]


def _join(base, headers, rows, timeout, trace):
    ids = {row.get("seriesId") for row in rows}
    if not all(type(sid) is int and sid > 0 for sid in ids):
        return None
    # Retain no plaintext credentials. Different hosts, base paths and keys are isolated.
    key = hashlib.sha256(repr((base, sorted(headers.items()))).encode()).digest()
    bucket = key[0] % len(_locks)
    with _locks[bucket]:
        cached = _catalogs.get(bucket)
        if cached and cached[0] == key and cached[1] > time.monotonic() and ids <= cached[2].keys():
            catalog = cached[2]
            source = "cache"
        else:
            response = requests.get(base + "/api/v5/series", headers=headers,
                                    timeout=min(5, timeout), allow_redirects=False)
            if response.status_code != 200:
                return None
            data = response.json()
            if not isinstance(data, list):
                return None
            catalog = {}
            for show in data:
                if not isinstance(show, dict):
                    return None
                sid = show.get("id")
                if type(sid) is not int or sid in catalog:
                    return None
                if not show.get("title"):
                    continue
                catalog[sid] = {k: show[k] for k in (
                    "id", "title", "titleSlug", "tvdbId", "tmdbId", "monitored",
                    "seriesType", "images", "year", "network", "status") if k in show}
                if show.get("titleSlug"):
                    catalog[sid]["slug"] = show["titleSlug"]
            if not ids <= catalog.keys():
                return None
            _catalogs[bucket] = key, time.monotonic() + 120, catalog
            source = "series"
    if trace is not None:
        trace.append(("v5+" + source, len(rows), len(rows)))
    return [dict(row, series=catalog[row["seriesId"]].copy()) for row in rows]


def calendar_rows(base, headers, params, timeout=30, *, trace=None):
    mode = os.getenv("QD_SONARR_CALENDAR_API", "auto").strip().lower()
    base = base.rstrip("/")
    if mode == "auto":
        mode = "v3"
        try:
            status = requests.get(base + "/api/v3/system/status", headers=headers,
                                  timeout=3, allow_redirects=False)
            if status.status_code == 200 and str(status.json().get("version", "")).startswith("5."):
                mode = "v5"
        except (requests.RequestException, ValueError, AttributeError):
            pass
    if mode not in ("v3", "v5"):
        raise ValueError("Expected QD_SONARR_CALENDAR_API=v3, v5 or auto")
    for version in ([mode, "v3"] if mode == "v5" else [mode]):
        query = dict(params)
        flag = query.pop("unmonitored", query.pop("includeUnmonitored", "false"))
        query["includeUnmonitored" if version == "v5" else "unmonitored"] = str(flag).lower()
        if version == "v5":
            # requests encodes lists as repeated keys. Comma joining loses series.
            resources = [name for name in ("series", "episodeFile")
                         if str(query.pop("include" + name[0].upper() + name[1:], False)).lower() == "true"]
            if resources:
                query["includeSubresources"] = resources
        response = requests.get(f"{base}/api/{version}/calendar", headers=headers,
                                params=query, timeout=timeout, allow_redirects=False)
        if version == "v5" and response.status_code in (404, 405):
            continue
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("Unexpected Sonarr calendar status")
        rows = response.json()
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ValueError("Unexpected Sonarr calendar format")
        need_series = str(params.get("includeSeries", "false")).lower() == "true"
        complete = sum(1 for row in rows if isinstance(row.get("series"), dict)
                       and row["series"].get("title"))
        if trace is not None:
            trace.append((version, len(rows), complete))
        if version == "v5" and need_series and complete < len(rows):
            try:
                joined = _join(base, headers, rows, timeout, trace)
            except (requests.RequestException, ValueError, TypeError):
                joined = None
            if joined is not None:
                return joined
            # Retry once on the same server without mixing episode IDs.
            continue
        return rows
