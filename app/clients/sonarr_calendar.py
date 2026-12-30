"""Sonarr calendar compatibility. Keep the credentials supplied by each caller."""
import os
import requests


def calendar_rows(base, headers, params, timeout=30, *, trace=None):
    mode = os.getenv("QD_SONARR_CALENDAR_API", "v3").strip().lower()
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
        need_series = str(query.get("includeSeries", "false")).lower() == "true"
        complete = sum(1 for row in rows if isinstance(row.get("series"), dict)
                       and row["series"].get("title"))
        if trace is not None:
            trace.append((version, len(rows), complete))
        if version == "v5" and need_series and complete < len(rows):
            # Retry once on the same server without mixing episode IDs.
            continue
        return rows
