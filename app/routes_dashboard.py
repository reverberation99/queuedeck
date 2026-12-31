from app.diagnostics import public_error
import ipaddress
import time
from datetime import datetime, timedelta, timezone

import requests
from flask import Blueprint, jsonify, request, render_template

from .utils.auth import login_required, current_user, admin_required
from .downloads import summarize, queue_episodes
from .routes_actions import _get_state_all
from .models_settings import get_user_setting_scoped

from .clients.jellyfin import (
    get_next_up,
    additional_tv_episodes,
    find_user_id_by_name,
)

from .clients.sonarr import get_upcoming, get_calendar, get_series_slug_map, get_queue
from .clients.radarr import get_queue as get_radarr_queue

# IMPORTANT: pull config from DB settings first, then ENV

bp = Blueprint("dashboard", __name__)


def _current_user_id() -> int:
    me = current_user() or {}
    return int(me.get("user_id") or 0)


def _user_setting(key: str) -> str:
    user_id = _current_user_id()
    if user_id <= 0:
        return ""
    try:
        return get_user_setting_scoped(user_id, key, default="")
    except Exception:
        return ""


def _cfg(key: str, env: str, default: str = "") -> str:
    """Per-user setting only. No env fallback in multi-user mode."""
    return _user_setting(key)


def _host_looks_internal(host: str) -> bool:
    h = (host or "").strip().lower()
    if not h:
        return True
    h = h.split(",")[0].strip()
    if ":" in h and h.count(":") == 1:
        h = h.split(":", 1)[0]
    if h in {"localhost", "127.0.0.1", "::1"}:
        return True
    if "." not in h:
        return True
    try:
        ip = ipaddress.ip_address(h)
        return bool(ip.is_private or ip.is_loopback or ip.is_link_local)
    except Exception:
        return False

def _jellyfin_link_base() -> str:
    mode = (_user_setting("jellyfin_play_mode") or "auto").strip().lower()
    internal = _user_setting("jellyfin_url").rstrip("/")
    external = _user_setting("jellyfin_play_base_url").rstrip("/")

    if mode == "internal":
        return internal
    if mode == "external":
        return external or internal

    host = (request.headers.get("X-Forwarded-Host") or request.host or "").strip()
    if external and not _host_looks_internal(host):
        return external
    return internal

def _jellyfin_play_base() -> str:
    return _jellyfin_link_base()



def _hide_future_nextup_for_hidden_series_enabled() -> bool:
    raw = str(_user_setting("hide_future_nextup_for_hidden_series") or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _hidden_series_matchers_for_nextup() -> tuple[set[str], set[str]]:
    """
    Returns:
      (
        hidden_jellyfin_series_ids,
        hidden_series_title_keys
      )

    We suppress Next Up TV when a user has hidden the series from:
      - Series Remaining (kind=remaining_series, item_id is Jellyfin SeriesId)
      - Sonarr Upcoming / Missing (kind=sonarr_series, item_id is Sonarr numeric id)
        -> we try to resolve the Sonarr series title and match by title
      - jellyfin_series (future-proof support if used elsewhere)
    """
    user_id = _current_user_id()
    if user_id <= 0:
        return set(), set()

    hidden_series_ids = set()
    hidden_title_keys = set()

    try:
        state = _get_state_all(user_id) or {}
        hidden_sonarr_ids = []

        for _, row in state.items():
            if not bool(row.get("hidden")):
                continue

            kind = str(row.get("kind") or "").strip()
            item_id = str(row.get("item_id") or "").strip()

            if not item_id:
                continue

            if kind in {"remaining_series", "jellyfin_series"}:
                hidden_series_ids.add(item_id)

            elif kind == "sonarr_series":
                hidden_sonarr_ids.append(item_id)

        # Resolve hidden Sonarr series IDs -> titles so we can suppress Jellyfin Next Up by series name
        if hidden_sonarr_ids:
            base = _cfg("sonarr_url", "SONARR_URL", "").rstrip("/")
            api_key = _cfg("sonarr_api_key", "SONARR_API_KEY", "").strip()

            if base and api_key:
                headers = {"X-Api-Key": api_key}
                for sid in hidden_sonarr_ids:
                    try:
                        r = requests.get(f"{base}/api/v3/series/{sid}", headers=headers, timeout=10)
                        r.raise_for_status()
                        j = r.json() or {}
                        title = str(j.get("title") or "").strip().lower()
                        if title:
                            hidden_title_keys.add(title)
                    except Exception:
                        pass

    except Exception:
        pass

    return hidden_series_ids, hidden_title_keys


# --------------------------------------------------
# Root (Dashboard)
# --------------------------------------------------

@bp.get("/")
@login_required
def root():
    me = current_user() or {}
    return render_template("index.html", me=me)


# --------------------------------------------------
# Mobile Dashboard (v1)
# --------------------------------------------------

@bp.get("/mobile")
@login_required
def mobile_dashboard():
    me = current_user() or {}
    return render_template("index_mobile.html", me=me)


# --------------------------------------------------
# Jellyfin helpers (for season progress enrichment)
# --------------------------------------------------

def _jf_get(base: str, api_key: str, path: str, params: dict | None = None, timeout: int = 25):
    r = requests.get(
        f"{base}{path}",
        headers={"Authorization": f'MediaBrowser Client="QueueDeck", Device="Server", DeviceId="queuedeck", Version="1.0", Token="{api_key}"'},
        params=params or {},
        timeout=timeout,
    )
    r.raise_for_status()
    return r.json() or {}


def _remaining_cards(base, key, uid, limit, blocked):
    deadline = time.monotonic() + 10
    partial = False

    def pages(path, **params):
        result = []
        seen = set()
        for _ in range(40):
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError()
            data = _jf_get(base, key, path, dict(params, StartIndex=len(result), Limit=500,
                           EnableTotalRecordCount="true", EnableUserData="true", Fields=("UserData,ImageTags,ProviderIds" if params.get("IncludeItemTypes") == "Series" else "UserData,ImageTags")),
                           timeout=min(left, 5))
            batch = data.get("Items") or []
            if not batch:
                if len(result) < int(data.get("TotalRecordCount") or 0):
                    raise ValueError("Incomplete page")
                return result
            for item in batch:
                if not item.get("Id") or item["Id"] in seen:
                    raise ValueError("Duplicate or missing item ID")
                seen.add(item["Id"])
            result.extend(batch)
            if len(result) == data.get("TotalRecordCount"):
                return result
        raise ValueError("Paging bound reached")

    # Keep Jellyfin's suggested episode when possible, even for out-of-order viewing.
    try:
        suggested = {e["SeriesId"]: e for e in get_next_up(limit=250)["Items"] if e.get("SeriesId")}
    except (requests.RequestException, RuntimeError, ValueError):
        suggested = {}
        partial = True
    by_id = {sid: {} for sid in suggested}
    try:
        shows = pages(f"/Users/{uid}/Items", Recursive="true", IncludeItemTypes="Series")
        for show in shows:
            ud = show.get("UserData") or {}
            pct = float(ud.get("PlayedPercentage") or 0)
            if show["Id"] in suggested or (0 < pct < 100 and ud.get("UnplayedItemCount") != 0):
                by_id[show["Id"]] = show
    except (requests.RequestException, TimeoutError, ValueError):
        partial = True

    cards = []
    play = _jellyfin_play_base()
    for sid, show in by_id.items():
        if sid in blocked:
            continue
        if time.monotonic() >= deadline:
            partial = True
            break
        try:
            eps = pages(f"/Shows/{sid}/Episodes", UserId=uid, IsMissing="false")
        except (requests.RequestException, TimeoutError, ValueError):
            partial = True
            continue
        eps = [e for e in eps if not e.get("IsMissing") and e.get("LocationType") != "Virtual"]
        if any((e.get("UserData") or {}).get("Played") is None for e in eps):
            partial = True
            continue
        unplayed = [e for e in eps if not e["UserData"]["Played"]]
        if not unplayed:
            continue
        hint = suggested.get(sid, {})
        # A suggestion or resume position alone does not establish a completed episode.
        if len(eps) == len(unplayed):
            continue
        ep = next((e for e in unplayed if e["Id"] == hint.get("Id")), None)
        if ep is None:
            ep = next((e for e in unplayed if e.get("ParentIndexNumber") != 0), unplayed[0])
        season = ep.get("ParentIndexNumber")
        group = [e for e in eps if season is not None and e.get("ParentIndexNumber") == season]
        tag = (show.get("ImageTags") or {}).get("Primary") or hint.get("SeriesPrimaryImageTag")
        image = f"/img/jellyfin/series/{sid}?tag={tag}" if tag else f"/img/jellyfin/primary/{ep['Id']}"
        pct = 100 * len(unplayed) / len(eps)
        cards.append(dict(series_id=sid, series_tmdb=(show.get("ProviderIds") or {}).get("Tmdb"), series=show.get("Name") or ep.get("SeriesName") or hint.get("SeriesName"),
                          next_item_id=ep["Id"], next_title=ep.get("Name"), episode=ep.get("IndexNumber"),
                          season=f"Season {season}" if season is not None else ep.get("SeasonName"),
                          season_number=season, season_total_episodes=len(group),
                          season_watched_episodes=sum(bool(e["UserData"]["Played"]) for e in group),
                          remaining_episodes=len(unplayed), series_total_episodes=len(eps),
                          series_watched_episodes=len(eps)-len(unplayed), series_progress_pct=round(100-pct, 2),
                          remaining_pct=round(pct, 2), primary_image_url=image,
                          jellyfin_web_url=f"{play}/web/index.html#!/details?id={ep['Id']}"))
    cards.sort(key=lambda c: -c["remaining_episodes"])
    return cards[:limit], partial


# --------------------------------------------------
# Jellyfin: Active Sessions
# --------------------------------------------------

@bp.get("/api/jellyfin/active-sessions")
@login_required
def api_jellyfin_active_sessions():
    me = current_user() or {}
    if not bool(me.get("is_admin")):
        return jsonify(ok=True, items=[])

    try:
        limit = int(request.args.get("limit", "2"))
        limit = max(1, min(limit, 10))

        base = _cfg("jellyfin_url", "JELLYFIN_URL").rstrip("/")
        api_key = _cfg("jellyfin_api_key", "JELLYFIN_API_KEY")

        if not base or not api_key:
            return jsonify(ok=True, items=[])

        sessions = _jf_get(
            base,
            api_key,
            "/Sessions",
            params={},
            timeout=20,
        )

        out = []
        for s in sessions if isinstance(sessions, list) else []:
            now_playing = s.get("NowPlayingItem") or {}
            if not now_playing:
                continue

            user_name = str(s.get("UserName") or "").strip() or "Unknown user"
            title = str(now_playing.get("Name") or "").strip() or "Unknown title"
            media_type = str(now_playing.get("Type") or "").strip().lower()

            playback = s.get("PlayState") or {}
            is_paused = bool(playback.get("IsPaused", False))
            state_label = "Paused" if is_paused else "Playing"

            position_ticks = int(playback.get("PositionTicks") or 0)
            run_time_ticks = int(now_playing.get("RunTimeTicks") or 0)

            progress_pct = 0
            if run_time_ticks > 0 and position_ticks > 0:
                try:
                    progress_pct = int(round((position_ticks / float(run_time_ticks)) * 100))
                    progress_pct = max(0, min(100, progress_pct))
                except Exception:
                    progress_pct = 0

            season_num = now_playing.get("ParentIndexNumber")
            episode_num = now_playing.get("IndexNumber")
            series_name = str(now_playing.get("SeriesName") or "").strip()

            subtitle = ""
            if media_type == "episode":
                parts = []
                if series_name:
                    parts.append(series_name)
                if season_num is not None and episode_num is not None:
                    try:
                        parts.append(f"S{int(season_num):02d}E{int(episode_num):02d}")
                    except Exception:
                        pass
                subtitle = " • ".join(parts)
            else:
                year = str(now_playing.get("ProductionYear") or "").strip()
                subtitle = year or (media_type.title() if media_type else "Video")

            out.append({
                "poster_id": str(now_playing.get("SeriesId") or now_playing.get("Id") or ""),
                "remaining_seconds": (
                    (max(0, run_time_ticks - max(0, position_ticks)) + 9_999_999) // 10_000_000
                    if run_time_ticks > 0 and playback.get("PositionTicks") is not None else None
                ),
                "user": user_name,
                "title": title,
                "subtitle": subtitle,
                "state": state_label,
                "progress_pct": progress_pct,
            })

        return jsonify(ok=True, items=out if request.args.get("all") == "1" else out[:limit])
    except Exception as e:
        return jsonify(ok=False, error=public_error(e), items=[]), 500



# --------------------------------------------------
# Jellyfin: Continue Watching
# --------------------------------------------------

@bp.get("/api/jellyfin/continue-watching")
@login_required
def api_jellyfin_continue_watching():
    try:
        limit = int(request.args.get("limit", "12"))
        limit = max(1, min(limit, 120))

        base = _cfg("jellyfin_url", "JELLYFIN_URL").rstrip("/")
        api_key = _cfg("jellyfin_api_key", "JELLYFIN_API_KEY")
        username = _cfg("jellyfin_user", "JELLYFIN_USER")

        if not base or not api_key or not username:
            return jsonify(
                Items=[],
                TotalRecordCount=0,
                items=[],
                count=0,
            )

        user_id = find_user_id_by_name(username)

        r = requests.get(
            f"{base}/Users/{user_id}/Items/Resume",
            headers={"Authorization": f'MediaBrowser Client="QueueDeck", Device="Server", DeviceId="queuedeck", Version="1.0", Token="{api_key}"'},
            params={
                "Limit": str(limit),
                "IncludeItemTypes": "Episode,Movie",
                "Fields": "PrimaryImageAspectRatio,ImageTags,DateCreated,Path,UserData,ProviderIds",
            },
            timeout=20,
        )
        r.raise_for_status()
        raw = r.json() or {}
        raw_items = raw.get("Items", []) or []

        cleaned = []
        for it in raw_items:
            if it.get("Type") not in ("Episode", "Movie"):
                continue
            ud = it.get("UserData") or {}
            primary_tag = (it.get("ImageTags") or {}).get("Primary")

            series_id = it.get("SeriesId")
            series_tag = it.get("SeriesPrimaryImageTag")

            cleaned.append({
                "series": it.get("SeriesName") or "",
                "movie_tmdb": (it.get("ProviderIds") or {}).get("Tmdb") if it.get("Type") == "Movie" else None,
                "season": it.get("SeasonName") or "",
                "episode": it.get("IndexNumber"),
                "title": it.get("Name") or "",
                "premiere_date": it.get("PremiereDate"),
                "path": it.get("Path") or "",
                "progress_percent": round(ud.get("PlayedPercentage") or 0, 1),
                "item_id": it.get("Id"),
                "primary_image_url": (
                    f"/img/jellyfin/series/{series_id}?tag={series_tag}"
                    if series_id and series_tag else
                    f"/img/jellyfin/primary/{it.get('Id')}?tag={primary_tag}"
                ),
                "jellyfin_web_url": f"{_jellyfin_play_base()}/web/index.html#!/details?id={it.get('Id')}",
            })

        return jsonify(
            Items=cleaned,
            TotalRecordCount=raw.get("TotalRecordCount", len(cleaned)),
            items=cleaned,
            count=len(cleaned),
        )

    except Exception as e:
        return jsonify(error=public_error(e)), 500


# --------------------------------------------------
# Jellyfin: Next Up Split
# --------------------------------------------------

@bp.get("/api/jellyfin/nextup/split")
@login_required
def api_jellyfin_nextup_split():
    try:
        limit = int(request.args.get("limit", "60"))
        limit = max(1, min(limit, 200))

        if not _cfg("jellyfin_url", "JELLYFIN_URL") or not _cfg("jellyfin_api_key", "JELLYFIN_API_KEY") or not _cfg("jellyfin_user", "JELLYFIN_USER"):
            return jsonify(
                anime=[],
                tv=[],
                all=[],
                meta={
                    "total": 0,
                    "anime": 0,
                    "tv": 0,
                    "anime_paths": [],
                },
            )

        tv_cap = max(1, min(120, int(request.args.get("tv_limit", limit))))
        anime_cap = max(1, min(120, int(request.args.get("anime_limit", limit))))
        suppressed = {r["item_id"] for r in _get_state_all(_current_user_id()).values()
                      if r["kind"] == "jellyfin_episode" and (r["hidden"] or r["snooze_until"] > time.time())}
        data = get_next_up(limit=250)
        items = data.get("Items", []) or []

        raw_paths = _cfg("anime_paths", "ANIME_PATHS", "")
        anime_paths = [p.strip() for p in raw_paths.split(",") if p.strip()]


        anime = []
        tv = []

        hide_future = _hide_future_nextup_for_hidden_series_enabled()
        hidden_series_ids, hidden_series_title_keys = _hidden_series_matchers_for_nextup() if hide_future else (set(), set())

        base = _cfg("jellyfin_url", "JELLYFIN_URL").rstrip("/")
        key = _cfg("jellyfin_api_key", "JELLYFIN_API_KEY")
        viewer = find_user_id_by_name(_cfg("jellyfin_user", "JELLYFIN_USER")) if items else None
        deadline = time.monotonic() + 8
        partial = False
        for it in items:
            p = it.get("Path") or ""
            extra_tv = it.get("_qd_extra_tv") is True
            is_anime = not extra_tv and any(p.startswith(ap) for ap in anime_paths)

            series_name = str(it.get("SeriesName") or "").strip()
            series_id = str(it.get("SeriesId") or "").strip()

            if it.get("Id") in suppressed or len(anime if is_anime else tv) >= (anime_cap if is_anime else tv_cap):
                continue
            if hide_future and not is_anime:
                series_name_key = series_name.lower()
                if (series_id and series_id in hidden_series_ids) or (series_name_key and series_name_key in hidden_series_title_keys):
                    continue

            if not series_id or (it.get("UserData") or {}).get("Played"):
                continue
            if not extra_tv:
                # Ask for just one completed episode belonging to this viewer and show.
                budget = deadline - time.monotonic()
                if budget <= 0:
                    partial = True
                    break
                try:
                    history = _jf_get(base, key, f"/Users/{viewer}/Items", dict(
                        ParentId=series_id, Recursive="true", IncludeItemTypes="Episode",
                        Filters="IsPlayed", IsMissing="false", EnableUserData="true",
                        EnableTotalRecordCount="false", Limit=1), timeout=min(3, budget))
                except (requests.RequestException, ValueError):
                    partial = True
                    continue
                if not any(e.get("SeriesId") == series_id and (e.get("UserData") or {}).get("Played") is True
                           for e in history.get("Items") or []):
                    continue

            ud = it.get("UserData") or {}
            primary_tag = (it.get("ImageTags") or {}).get("Primary")

            series_id = it.get("SeriesId")
            series_tag = it.get("SeriesPrimaryImageTag")

            cleaned = {
                "series": it.get("SeriesName"),
                "season": it.get("SeasonName"),
                "episode": it.get("IndexNumber"),
                "title": it.get("Name"),
                "premiere_date": it.get("PremiereDate"),
                "path": p,
                "progress_percent": round(ud.get("PlayedPercentage") or 0, 1),
                "item_id": it.get("Id"),
                "primary_image_url": (
                    f"/img/jellyfin/series/{series_id}?tag={series_tag}"
                    if series_id and series_tag else
                    f"/img/jellyfin/primary/{it.get('Id')}?tag={primary_tag}"
                ),
                "jellyfin_web_url": f"{_jellyfin_play_base()}/web/index.html#!/details?id={it.get('Id')}" if _jellyfin_play_base() else "",
            }

            (anime if is_anime else tv).append(cleaned)

        return jsonify(
            anime=anime,
            tv=tv,
            all=(anime + tv),
            partial=partial,
            meta={
                "total": len(anime) + len(tv),
                "anime": len(anime),
                "tv": len(tv),
                "anime_paths": anime_paths,
            },
        )

    except Exception as e:
        return jsonify(error=public_error(e)), 500


# --------------------------------------------------
# Jellyfin: Series Remaining (NOW with season progress)
# --------------------------------------------------

@bp.get("/api/jellyfin/series-remaining")
@login_required
def api_jellyfin_series_remaining():
    try:
        limit = int(request.args.get("limit", "30"))
        limit = max(1, min(limit, 120))

        if not _cfg("jellyfin_url", "JELLYFIN_URL") or not _cfg("jellyfin_api_key", "JELLYFIN_API_KEY") or not _cfg("jellyfin_user", "JELLYFIN_USER"):
            return jsonify(count=0, items=[])

        blocked = {r["item_id"] for r in _get_state_all(_current_user_id()).values()
                   if r["kind"] == "remaining_series" and (r["hidden"] or r["snooze_until"] > time.time())}
        items, partial = _remaining_cards(_cfg("jellyfin_url", "JELLYFIN_URL").rstrip("/"),
                                          _cfg("jellyfin_api_key", "JELLYFIN_API_KEY"),
                                          find_user_id_by_name(_cfg("jellyfin_user", "JELLYFIN_USER")),
                                          limit, blocked)
        return jsonify(count=len(items), items=items, partial=partial)

    except Exception as e:
        return jsonify(error=public_error(e)), 500




# --------------------------------------------------
# Jellyfin: Latest Unwatched TV / Anime
# --------------------------------------------------

def _latest_unwatched_series_split(tv_limit: int = 10, anime_limit: int = 10):
    tv_limit = max(1, min(int(tv_limit or 10), 120))
    anime_limit = max(0, min(int(anime_limit), 120))

    base = _cfg("jellyfin_url", "JELLYFIN_URL").rstrip("/")
    api_key = _cfg("jellyfin_api_key", "JELLYFIN_API_KEY")
    username = _cfg("jellyfin_user", "JELLYFIN_USER")

    if not base or not api_key or not username:
        return {"tv_items": [], "anime_items": [], "tv_count": 0, "anime_count": 0}

    user_id = find_user_id_by_name(username)

    raw_paths = _cfg("anime_paths", "ANIME_PATHS", "") or ""
    anime_paths = [p.strip() for p in str(raw_paths).split(",") if str(p).strip()]

    def _is_anime_path(path_val: str) -> bool:
        p = str(path_val or "").strip()
        if not p:
            return False
        return any(p.startswith(ap) for ap in anime_paths)

    def _jf_get(path: str, params: dict | None = None, timeout: int = 30):
        r = requests.get(
            f"{base}{path}",
            headers={"Authorization": f'MediaBrowser Client="QueueDeck", Device="Server", DeviceId="queuedeck", Version="1.0", Token="{api_key}"'},
            params=params or {},
            timeout=timeout,
        )
        r.raise_for_status()
        return r.json() or {}

    # Walk Jellyfin in date order. Stop once both distinct-series quotas are met.
    tv_items, anime_items = [], []
    if not anime_paths or not anime_limit:
        anime_limit = 0
    state = _get_state_all(_current_user_id())
    now = int(time.time())
    seen = {str(row['item_id']) for row in state.values()
            if row['kind'] in ('remaining_series', 'jellyfin_series')
            and (row['hidden'] or row['snooze_until'] > now)}
    # Watch-and-delete series belong in Next Up even without retained history.
    seen.update(additional_tv_episodes(user_id))
    deadline = time.monotonic() + 10
    play_base = _jellyfin_play_base()

    def pages(path, query):
        offset = 0
        previous = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise requests.Timeout()
            data = _jf_get(path, dict(query, StartIndex=str(offset), Limit='500',
                                      EnableTotalRecordCount='true'), timeout=min(remaining, 10))
            batch = data.get('Items') or []
            if not batch:
                return
            marker = tuple(item.get('Id') for item in batch)
            if previous == marker:
                raise ValueError('Jellyfin repeated an episode page')
            previous = marker
            yield batch
            offset += len(batch)
            total = int(data.get('TotalRecordCount') or 0)
            if (total and offset >= total) or (not total and len(batch) < 500):
                return

    def started(ep):
        ud = ep.get('UserData') or {}
        return bool(ud.get('Played') or float(ud.get('PlayedPercentage') or 0) > 0
                    or int(ud.get('PlaybackPositionTicks') or 0) > 0)

    def unstarted_count(sid):
        count = 0
        for batch in pages(f'/Shows/{sid}/Episodes',
                           dict(UserId=user_id, Fields='UserData', EnableUserData='true')):
            if any(started(ep) for ep in batch):
                return 0
            count += len(batch)
        return count

    query = dict(Recursive='true', IncludeItemTypes='Episode', Filters='IsUnplayed',
                 SortBy='DateCreated,SortName', SortOrder='Descending',
                 Fields='DateCreated,Path,UserData', EnableUserData='true')
    try:
        for batch in pages(f'/Users/{user_id}/Items', query):
            for it in batch:
                sid = str(it.get('SeriesId') or '').strip()
                name = str(it.get('SeriesName') or '').strip()
                if not sid or not name or sid in seen:
                    continue
                seen.add(sid)
                anime = _is_anime_path(it.get('Path'))
                target, limit = (anime_items, anime_limit) if anime else (tv_items, tv_limit)
                if len(target) >= limit:
                    continue
                try:
                    count = 0 if started(it) else unstarted_count(sid)
                except (ValueError, TypeError, requests.RequestException):
                    if time.monotonic() >= deadline:
                        raise requests.Timeout()
                    continue
                if not count:
                    continue
                season, episode = it.get('ParentIndexNumber'), it.get('IndexNumber')
                tag = it.get('SeriesPrimaryImageTag')
                image = (f'/img/jellyfin/series/{sid}?tag={tag}' if tag else
                         f"/img/jellyfin/primary/{it.get('Id')}?tag={(it.get('ImageTags') or {}).get('Primary')}")
                target.append(dict(series=name, series_id=sid, item_id=sid,
                    latest_added=it.get('DateCreated') or '', unwatched_count=count,
                    latest_season_number=season, latest_episode_number=episode,
                    season=f'Season {season}' if season is not None else '', episode=episode,
                    primary_image_url=image, jellyfin_web_url=f'{play_base}/web/index.html#!/details?id={sid}'))
                if len(tv_items) >= tv_limit and len(anime_items) >= anime_limit:
                    break
            if len(tv_items) >= tv_limit and len(anime_items) >= anime_limit:
                break
    except (requests.RequestException, ValueError):
        if not (tv_items or anime_items):
            raise

    return {
        "tv_items": tv_items,
        "anime_items": anime_items,
        "tv_count": len(tv_items),
        "anime_count": len(anime_items),
    }


@bp.get("/api/jellyfin/latest-unwatched-tv")
@login_required
def api_jellyfin_latest_unwatched_tv():
    try:
        limit = int(request.args.get("limit", "10"))
        limit = max(1, min(limit, 120))
        data = _latest_unwatched_series_split(tv_limit=limit, anime_limit=0)
        items = data.get("tv_items") or []
        return jsonify(items=items, count=len(items))
    except Exception as e:
        return jsonify(error=public_error(e)), 500


@bp.get("/api/jellyfin/latest-unwatched-split")
@login_required
def api_jellyfin_latest_unwatched_split():
    try:
        tv_limit = int(request.args.get("tv_limit", "10"))
        anime_limit = max(1, int(request.args.get("anime_limit") or _user_setting("limit_latest_unwatched_anime") or 10))
        data = _latest_unwatched_series_split(tv_limit=tv_limit, anime_limit=anime_limit)
        return jsonify(
            tv_items=data.get("tv_items") or [],
            anime_items=data.get("anime_items") or [],
            tv_count=data.get("tv_count") or 0,
            anime_count=data.get("anime_count") or 0,
        )
    except Exception as e:
        return jsonify(error=public_error(e)), 500



def _get_sonarr_finale_types(series_id):
    """
    Return {(seasonNumber, episodeNumber): finaleType}.
    Use Sonarr's explicit finale metadata, never episode counts.
    """
    try:
        from app.clients.sonarr import _sonarr_get
        eps = _sonarr_get("/api/v3/episode", params={"seriesId": series_id}) or []
        return {
            (ep.get("seasonNumber"), ep.get("episodeNumber")):
                str(ep.get("finaleType") or "").strip().lower()
            for ep in eps
            if ep.get("finaleType")
        }
    except Exception:
        return {}


# --------------------------------------------------
# Sonarr: Upcoming
# --------------------------------------------------

@bp.get("/api/sonarr/upcoming")
@login_required
def sonarr_upcoming():
    try:
        days = int(request.args.get("days", "14"))
        days = max(1, min(days, 30))

        limit = int(request.args.get("limit", "60"))
        limit = max(1, min(limit, 120))

        if not _cfg("sonarr_url", "SONARR_URL") or not _cfg("sonarr_api_key", "SONARR_API_KEY"):
            return jsonify(count=0, items=[])

        items = get_upcoming(days=days)

        slug_map = None
        cleaned = []

        for it in items:
            series = it.get("series") or {}
            series_id = series.get("id")
            season_number = it.get("seasonNumber")

            slug = series.get("titleSlug") or series.get("slug")
            if not slug and slug_map is None:
                slug_map = get_series_slug_map()
            cleaned.append({
                "series": series.get("title"),
                "series_tmdb": series.get("tmdbId"),
                "season_number": season_number,
                "episode_number": it.get("episodeNumber"),
                "title": it.get("title"),
                "air_date_utc": it.get("airDateUtc"),
                "episode_id": it.get("id"),
                "series_id": series_id,
                "series_slug": (slug or slug_map.get(series_id)),
                "poster_url": (
                    f"/img/sonarr/series/{series.get('tvdbId')}.jpg"
                    if series.get("tvdbId") else None
                ),
                "finale_type": str(it.get("finaleType") or "").strip().lower(),
            })

        cleaned.sort(key=lambda x: x.get("air_date_utc") or "")
        cleaned = cleaned[:limit]

        return jsonify(count=len(cleaned), items=cleaned)

    except Exception as e:
        return jsonify(error=public_error(e)), 500



# --------------------------------------------------
# Sonarr: Missing (aired but not downloaded)
#   Fixes:
#   - include all of "today" by using end = tomorrow
#   - union: calendar missing + queue records (grabbed/pending)
# --------------------------------------------------

def _build_sonarr_missing_items(days: int = 14, limit: int = 60):
    days = max(1, min(int(days or 14), 60))
    limit = max(1, min(int(limit or 60), 200))
    now = datetime.now(timezone.utc)

    start = (now - timedelta(days=days)).date().isoformat()
    end = (now + timedelta(days=1)).date().isoformat()

    if not _cfg("sonarr_url", "SONARR_URL") or not _cfg("sonarr_api_key", "SONARR_API_KEY"):
        return []

    cal = get_calendar(start=start, end=end)
    queue_records = get_queue(page_size=400)

    slug_map = None
    items = []
    seen = set()
    season_cache = {}

    def add_item(series_obj: dict, ep_obj: dict, air_utc: str, *, from_queue=False):
        series_id = series_obj.get("id")
        season_number = ep_obj.get("seasonNumber")
        episode_number = ep_obj.get("episodeNumber")

        key = (series_id, season_number, episode_number)
        if key in seen:
            return
        seen.add(key)

        # Calendar rows already carry explicit finale metadata. Queue-only
        # episodes can be sparse, so retain one detail lookup per series there.
        finale = str(ep_obj.get("finaleType") or "").strip().lower()
        if from_queue and not finale and series_id:
            if series_id not in season_cache:
                season_cache[series_id] = _get_sonarr_finale_types(series_id)
            finale = season_cache[series_id].get((season_number, episode_number), "")

        nonlocal slug_map
        slug = series_obj.get("titleSlug") or series_obj.get("slug")
        if not slug and slug_map is None:
            slug_map = get_series_slug_map()
        tvdb_id = series_obj.get("tvdbId")
        poster_url = f"/img/sonarr/series/{tvdb_id}.jpg" if tvdb_id else None

        items.append({
            "series": series_obj.get("title") or "",
            "series_tmdb": series_obj.get("tmdbId"),
            "title": ep_obj.get("title") or "",
            "season_number": season_number,
            "episode_number": episode_number,
            "air_date_utc": air_utc,
            "episode_id": ep_obj.get("id") or ep_obj.get("episodeId"),
            "series_id": series_id,
            "series_slug": (slug or slug_map.get(series_id)),
            "poster_url": poster_url,
            "finale_type": finale,
        })

    for ep in cal:
        air_utc = ep.get("airDateUtc") or ep.get("airDate")
        if not air_utc:
            continue

        try:
            aired = datetime.fromisoformat(air_utc.replace("Z", "+00:00"))
            if aired.tzinfo is None:
                aired = aired.replace(tzinfo=timezone.utc)
        except Exception:
            continue

        if aired > now:
            continue
        if ep.get("hasFile") is True:
            continue
        if ep.get("monitored") is False:
            continue

        series = ep.get("series") or {}
        if series.get("monitored") is False:
            continue

        add_item(series, ep, air_utc)

    for series, ep in queue_episodes(queue_records):
        air_utc = ep.get("airDateUtc") or ep.get("airDate")
        if not air_utc:
            continue

        try:
            aired = datetime.fromisoformat(air_utc.replace("Z", "+00:00"))
            if aired.tzinfo is None:
                aired = aired.replace(tzinfo=timezone.utc)
        except Exception:
            continue

        if aired > now:
            continue
        if ep.get("hasFile") is True:
            continue
        if ep.get("monitored") is False:
            continue
        if series.get("monitored") is False:
            continue

        add_item(series, ep, air_utc, from_queue=True)

    items.sort(key=lambda x: x.get("air_date_utc") or "", reverse=True)
    return items[:limit]



# --------------------------------------------------
# Admin download queue
@bp.app_context_processor
def download_preferences():
    if not (current_user() or {}).get("is_admin"):
        return {}
    show = _user_setting("show_sec_downloads").lower() not in {"0","false","off","no"}
    hide = _user_setting("hide_download_activity").lower() in {"1","true","yes","on"}
    return {"queue_badge": show and not hide}


@bp.get("/now-watching")
@admin_required
def now_watching_page():
    return render_template("now_watching.html")


@bp.get("/downloads")
@admin_required
def downloads_page():
    try:
        limit = int(_user_setting("limit_download_activity") or 12)
    except ValueError:
        limit = 12
    return render_template("downloads.html", queue_limit=max(1, min(120, limit)))


def _summary(provider, fetch):
    if not (current_user() or {}).get("is_admin"):
        return jsonify(count=0, items=[])
    try:
        if not _user_setting(provider+"_url") or not _user_setting(provider+"_api_key"):
            return jsonify(configured=False, count=0, items=[])
        complete = request.args.get("all") == "1"
        if complete:
            rows, partial = fetch(page_size=200, complete=True)
        else:
            limit = request.args.get("page_size", default=50, type=int)
            rows, partial = fetch(page_size=max(1,min(limit,200))), False
        items = summarize(rows or [], provider)
        return jsonify(configured=True, partial=partial, count=len(items), items=items)
    except Exception as exc:
        return jsonify(error=public_error(exc)), 502


@bp.get("/api/sonarr/queue-summary")
@login_required
def api_sonarr_queue_summary():
    return _summary("sonarr", get_queue)


@bp.get("/api/radarr/queue-summary")
@login_required
def api_radarr_queue_summary():
    return _summary("radarr", get_radarr_queue)


@bp.get("/api/sonarr/missing")
@login_required
def api_sonarr_missing():
    try:
        days = int(request.args.get("days", "14"))
        days = max(1, min(days, 60))

        limit = int(request.args.get("limit", "60"))
        limit = max(1, min(limit, 200))

        items = _build_sonarr_missing_items(days=days, limit=limit)
        return jsonify(count=len(items), items=items)

    except Exception as e:
        return jsonify(error=public_error(e)), 500


# --------------------------------------------------
# Health Check (Docker)
# --------------------------------------------------
@bp.get("/healthz")
def healthz():
    from .db import get_db
    try:
        get_db().execute("SELECT id FROM users LIMIT 1").fetchone()
        get_db().execute("SELECT key FROM app_settings LIMIT 1").fetchone()
    except Exception:
        return jsonify(ok=False), 503
    return jsonify(ok=True)


@bp.get("/api/jellyfin/latest-anime")
@login_required
def api_jellyfin_latest_anime():
    try:
        data = api_jellyfin_nextup_split().get_json()

        anime = (
            data.get("anime_items")
            or data.get("anime")
            or []
        )

        return jsonify({"items": anime[:40]})
    except Exception as e:
        return jsonify({"items": [], "error": public_error(e)})
