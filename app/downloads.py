"""Normalize queue records without exposing download IDs or client details."""
from math import isfinite


def read_pages(get, params, complete):
    rows = []
    for page in range(1, 11 if complete else 2):
        data = get("/api/v3/queue", params={**params, "page": page}) or {}
        batch = data.get("records") or []
        rows.extend(batch)
        if not batch or len(rows) >= int(data.get("totalRecords") or len(rows)):
            return rows, False
    return rows, True


def byte_pair(row):
    try:
        size = float(row.get("size"))
        left = row.get("sizeleft")
        left = float(row.get("sizeLeft") if left is None else left)
        if isfinite(size) and isfinite(left) and size > 0 and 0 <= left <= size:
            return size, left
    except (ValueError, TypeError, OverflowError):
        pass
    return None


def progress(rows):
    # A pack often reports the same transfer once for each episode.
    # Equal observations already give the same ratio. Different file sizes
    # are weighted by bytes rather than taking the most complete episode.
    samples = [byte_pair(r) for r in rows]
    valid = [s for s in samples if s]
    if not valid:
        return None
    if len(valid) != len(rows) and len(set(valid)) > 1:
        return None
    total = sum(size for size, _ in valid)
    remaining = sum(left for _, left in valid)
    if remaining == total and len(rows) > 1:
        return None
    if remaining == 0:
        return 100
    if remaining == total:
        return 0
    return min(99.9, max(0.1, round(100 * (1 - remaining / total), 1)))


def summarize(rows, provider):
    groups = {}
    for row in rows:
        transfer = str(row.get('downloadId') or '').strip()
        # Never collapse unrelated season downloads by series name.
        key = ('transfer', transfer) if transfer else ('queue', row.get('id') or id(row))
        groups.setdefault(key, []).append(row)
    return [describe(group, provider) for group in groups.values()]


def describe(group, provider):
    movie = provider == 'radarr'
    key = 'movie' if movie else 'series'
    media = next((r[key] for r in group if r.get(key)), {})
    title = media.get('title') or group[0].get('title') or 'Untitled'
    states = [str(r.get('status') or r.get('trackedDownloadState') or r.get('trackedDownloadStatus') or 'queued') for r in group]
    status = next((s for s in states if s.lower() == 'downloading'), states[0])
    item = dict(kind='movie' if movie else 'tv', series=title, title=title,
                status=status, progress=progress(group), poster_url=None)
    if movie:
        tmdb = media.get('tmdbId') or group[0].get('tmdbId')
        item.update(year=media.get('year') or group[0].get('year'), tmdb_id=tmdb)
        if tmdb:
            item['poster_url'] = f'/img/radarr/tmdb/{tmdb}.jpg'
        return item
    if media.get('tvdbId'):
        item['poster_url'] = f"/img/sonarr/series/{media['tvdbId']}.jpg"
    episodes = {}
    for row in group:
        for ep in [row.get('episode'), *(row.get('episodes') or [])]:
            if not isinstance(ep, dict) or not ep:
                continue
            season, number = ep.get('seasonNumber'), ep.get('episodeNumber')
            if season is not None and number is not None:
                episodes[(season, number)] = ep.get('title') or ''
    seasons = {s for s, _ in episodes}
    season, number = next(iter(episodes), (None,None))
    code = ''
    if len(seasons) > 1:
        code = f'{len(seasons)} seasons'
    elif len(episodes) > 1:
        code = f'Season {season}'
    elif episodes:
        code = f'S{int(season):02d}E{int(number):02d}'
    detail = episodes.get((season,number)) or group[0].get('title') or ''
    if len(episodes)>1:
        detail = f'{len(episodes)} episodes'
    elif not episodes and len(group)>1:
        detail = f'{len(group)} queue entries'
    item.update(display_code=code, title=detail, season_number=season, episode_number=number)
    return item


def queue_episodes(records):
    """Yield episode-level entries without changing transfer counts or byte totals."""
    for record in records:
        if not isinstance(record, dict):
            continue
        group = record.get("episodes")
        candidates = list(group) if isinstance(group, list) else []
        candidates.append(record.get("episode"))
        for ep in candidates:
            if not isinstance(ep, dict):
                continue
            series = record.get("series") or ep.get("series") or {}
            if not isinstance(series, dict):
                continue
            sid = series.get("id") or ep.get("seriesId") or record.get("seriesId")
            if not sid or ep.get("seriesId") not in (None, sid):
                continue
            if ep.get("seasonNumber") is None or ep.get("episodeNumber") is None:
                continue
            yield dict(series, id=sid), ep
