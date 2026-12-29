"""Personal annual recaps. No client-supplied SQL, server, or viewer ID."""
import hashlib
import json
import time
from threading import Lock
from collections import OrderedDict
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone

import requests
from flask import Blueprint, abort, jsonify, render_template, request
from .db import get_db
from .models_settings import set_setting
from .utils.auth import current_user, login_required, admin_required

bp = Blueprint("rewind", __name__)


# Only rendered aggregates survive the request. No raw history on disk.
_cache = OrderedDict()
_guard = Lock()
_builders = [Lock() for _ in range(16)]


def recap(owner, viewer, year):
    uid = viewer_id(owner, viewer)
    settings = json.dumps([owner, viewer], sort_keys=True).encode()
    key = (current_user()['user_id'], uid, year, hashlib.sha256(settings).digest())
    with _builders[hash(key) % len(_builders)]:
        with _guard:
            now = time.monotonic()
            for k in list(_cache):
                if _cache[k][0] <= now:
                    del _cache[k]
            if key in _cache:
                return _cache[key][1]
        slides = records(owner, viewer, year, uid)
        if slides and not slides[0].get('partial'):
            with _guard:
                _cache[key] = (time.monotonic() + 600, slides)
                while len(_cache) > 64:
                    _cache.popitem(last=False)
        return slides


def config():
    if not get_db().execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='app_settings'").fetchone():
        return dict(start=15, end=31, enabled=False)
    row = get_db().execute("SELECT value FROM app_settings WHERE key='rewind_v1'").fetchone()
    return json.loads(row[0]) if row else dict(start=15, end=31, enabled=False)


def season(c, today):
    if today.month == 12 and today.day >= c['start']:
        return today.year
    if today.month == 1 and today.day <= c['end']:
        return today.year - 1


def assigned(uid):
    return {k: v.strip() for k, v in get_db().execute(
        """SELECT key,value FROM user_admin_settings WHERE user_id=?
        AND key IN ('jellyfin_url','jellyfin_api_key','jellyfin_user','anime_paths')""", (uid,))}


def active(uid, admin=False):
    row = get_db().execute('SELECT is_admin FROM users WHERE id=? AND is_active=1', (uid,)).fetchone()
    return bool(row and (not admin or row[0]))


def access():
    user = current_user()
    c = config()
    if not user or not c['enabled'] or not active(user['user_id']) or not active(c['owner'], True):
        return
    year = season(c, datetime.now(timezone.utc))
    if not year and not (user['is_admin'] and active(user['user_id'], True)):
        return
    owner, viewer = assigned(c['owner']), assigned(user['user_id'])
    if (owner.get('jellyfin_url','').rstrip('/') == c['server'] ==
            viewer.get('jellyfin_url','').rstrip('/') and owner.get('jellyfin_api_key')
            and viewer.get('jellyfin_user')):
        return owner, viewer, year


@bp.app_context_processor
def menu():
    def available_year():
        grant = access()
        return (grant[2] or datetime.now(timezone.utc).year) if grant else None
    return {'rewind_visible': available_year}


def api(cfg, path, sql=None, params=None):
    key = cfg.get('jellyfin_api_key')
    base = cfg.get('jellyfin_url','').rstrip('/')
    if not key or not base:
        raise ValueError()
    r = requests.request('POST' if sql else 'GET', base + path, params=params,
        headers={'Authorization': f'MediaBrowser Client="QueueDeck", Device="Server", DeviceId="queuedeck", Version="2.1", Token="{key}"'},
        json={'CustomQueryString': sql, 'ReplaceUserId': False} if sql else None,
        timeout=(2,4) if path == '/Items' else (4,12), allow_redirects=False)
    if r.status_code != 200:
        raise ValueError()
    return r.json()


def report(cfg, sql, width):
    data = api(cfg, '/user_usage_stats/submit_custom_query', sql)
    rows = data['results']
    cols = data.get('colums') or data.get('columns')
    if not isinstance(rows, list) or not isinstance(cols, list) or len(cols) != width or any(
            not isinstance(row, list) or len(row) != width for row in rows):
        raise ValueError()
    return rows


errors = (ValueError, KeyError, TypeError, AttributeError, requests.RequestException)


@bp.route('/admin/rewind', methods=['GET','POST'])
@admin_required
def manage():
    uid = current_user()['user_id']
    if not active(uid, True):
        abort(403)
    if request.method == 'GET':
        return render_template('rewind_admin.html', cfg=config())
    if request.headers.get('X-QueueDeck') != 'rewind' or not request.is_json:
        abort(400)
    data = request.get_json()
    if not isinstance(data, dict) or data.get('action') not in ('test','enable','disable'):
        abort(400)
    if data['action'] in ('enable', 'disable'):
        with _guard:
            _cache.clear()
    if data['action'] == 'disable':
        set_setting('rewind_v1', json.dumps(dict(config(), enabled=False)))
        return jsonify(message='Rewind disabled.')
    cfg = assigned(uid)
    if not cfg.get('jellyfin_user'):
        return jsonify(message='Assign your Jellyfin username in User Management first.'), 422
    try:
        rows = report(cfg, 'SELECT COUNT(*) FROM PlaybackActivity', 1)
        count = int(rows[0][0])
    except (*errors, IndexError):
        return jsonify(message='Check your admin-managed Jellyfin connection and Playback Reporting permissions.'), 422
    if data['action'] == 'test':
        return jsonify(message=f'Playback Reporting connected. {count:,} sessions on this server.')
    if not all(type(data.get(k)) is int and 1 <= data[k] <= 31 for k in ('start','end')):
        abort(400)
    set_setting('rewind_v1', json.dumps(dict(enabled=True, owner=uid,
        server=cfg['jellyfin_url'].rstrip('/'), start=data['start'], end=data['end'])))
    return jsonify(message='Rewind enabled. Refresh any open dashboard to update the sidebar.')


def viewer_id(owner, viewer):
    name = viewer['jellyfin_user'].casefold()
    users = [u for u in api(owner, '/Users') if u['Name'].casefold() == name]
    if len(users) != 1 or (users[0].get('Policy') or {}).get('IsDisabled'):
        raise ValueError()
    uid = users[0]['Id'].replace('-', '').lower()
    if not re.fullmatch('[a-f0-9]{32}', uid):
        raise ValueError()
    return uid


def records(owner, viewer, year, uid):
    sql = f"""SELECT ItemType,ItemId,ItemName,PlayDuration,strftime('%Y-%m-%d',DateCreated) AS PlayDay FROM PlaybackActivity
    WHERE lower(replace(UserId,'-',''))='{uid}' AND DateCreated >= '{year}-01-01'
    AND DateCreated < '{year+1}-01-01' AND PlayDuration BETWEEN 1 AND 21600
    AND ItemType IN ('Movie','Episode','Audio','TvChannel')"""
    rows = report(owner, sql, 5)
    if not rows:
        return []
    paths = [p.strip().rstrip('/').lower() + '/' for p in viewer.get('anime_paths','').replace(chr(92),'/').split(',') if p.strip()]
    anime, series = set(), {}
    partial = False
    deadline = time.monotonic() + 12
    if any(row[0] == "Episode" for row in rows):
        ids = sorted({i for t,i,*_ in rows if t == 'Episode' and re.fullmatch('[a-fA-F0-9-]{32,36}', i or '')})
        for pos in range(0,len(ids),100):
            if pos and (not paths or time.monotonic() > deadline):
                partial = bool(paths)
                break
            if not paths and not pos:
                # Prioritize episodes with the most play time for poster lookup.
                weights = Counter()
                for kind, item, _, secs, _ in rows:
                    if kind == 'Episode':
                        weights[item] += int(secs)
                ids.sort(key=weights.get, reverse=True)
            try:
                items = api(owner, '/Items', params=dict(Ids=','.join(ids[pos:pos+100]),
                    UserId=uid, Fields='Path'))['Items']
            except errors:
                partial = True
                break
            for item in items or []:
                if not isinstance(item, dict) or not item.get('Id'):
                    continue
                if item.get('SeriesId'):
                    series[item['Id'].replace('-','').lower()] = item['SeriesId']
                if (item.get('Path') or '').replace(chr(92),'/').lower().startswith(tuple(paths)):
                    anime.add(item['Id'].replace('-','').lower())
    slides = summarize(rows, anime, series)
    if partial and slides:
        slides[0]['partial'] = True
        slides[0]['note'] += ' · Some artwork or anime matches are unavailable. Unmatched episodes count as TV.'
    return slides


def duration(seconds):
    minutes = seconds // 60
    return (f'{minutes//60:,}h {minutes%60}m' if minutes >= 60 else
            f'{minutes}m' if minutes else f'{seconds}s')


def summarize(rows, anime, series=None):
    series = series or {}
    episodes = defaultdict(set)
    artwork = {}
    skipped = 0
    categories = {'Episode':'TV shows','Movie':'Movies','Audio':'Music','TvChannel':'Live TV'}
    totals, months, days = Counter(), Counter(), set()
    titles = defaultdict(Counter)
    for kind, item, title, raw, date in rows:
        try:
            seconds = int(raw)
            stamp = datetime.strptime(date, '%Y-%m-%d')
        except (ValueError, TypeError):
            skipped += 1
            continue
        if kind not in categories or not 0 < seconds <= 21600:
            continue
        group = categories[kind]
        title = (title or '').strip()
        if kind == 'Episode':
            if item and seconds >= 300:
                episodes[date].add(item.replace('-', '').lower())
            if (item or '').replace('-','').lower() in anime:
                group = 'Anime'
            title = re.split(r'\s+-\s+s\d+e\d+\b', title, flags=re.I)[0]
        totals[group] += seconds
        if title:
            titles[group][title] += seconds
            ident = (item or '').replace('-', '').lower()
            poster = series.get(ident, '') if kind == 'Episode' else ident if kind == 'Movie' else ''
            if re.fullmatch('[a-fA-F0-9]{32}', poster):
                artwork[group,title] = poster
        months[stamp.month] += seconds
        days.add(date[:10])
    if not totals:
        if skipped:
            raise ValueError()
        return []
    slides = [dict(label='Your year in playback', headline=duration(sum(totals.values())),
                   note=f'{len(days):,} active days', entries=[])]
    summary = []
    for group, seconds in totals.most_common():
        top = titles[group].most_common(10)
        if not top:
            continue
        summary.append((group, top[0][0], duration(seconds)))
        slides.append(dict(label=group, headline=top[0][0], poster=artwork.get((group,top[0][0])), note=f'{duration(top[0][1])} of {duration(seconds)} total',
                           entries=[], theme=group))
        if len(top)>1:
            slides.append(dict(label=group, headline='Most played by time', note='', theme=group,
                entries=[(title,duration(n),round(n*100/top[0][1],1)) for title,n in top]))
    if episodes:
        best = min(episodes, key=lambda day: (-len(episodes[day]), day))
        if len(episodes[best]) >= 2:
            slides.append(dict(label='Biggest binge day', headline=f'{len(episodes[best])} episodes',
                note=datetime.fromisoformat(best).strftime('On %A, %B %d').replace(' 0',' '),
                entries=[]))
    peak = months.most_common(1)[0]
    slides.append(dict(label='Your busiest month', headline=datetime(2000,peak[0],1).strftime('%B'),
        note=duration(peak[1]), entries=[], bars=[round(months[m]*100/peak[1]) for m in range(1,13)]))
    slides.append(dict(label='Your year at a glance', headline=duration(sum(totals.values())),
        note=f'{len(days):,} active days', summary=summary, entries=[]))
    return slides


@bp.get('/rewind')
@login_required
def rewind():
    grant = access()
    if not grant:
        abort(404)
    owner, viewer, year = grant
    selected = year or datetime.now(timezone.utc).year
    try:
        slides = recap(owner, viewer, selected)
    except errors:
        return render_template('rewind.html', slides=[], year=selected, failed=True), 503
    if access() != grant:
        abort(404)
    return render_template('rewind.html', slides=slides, year=selected, preview=not year)
