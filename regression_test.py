"""Offline regression checks with a disposable database and synthetic cache entries."""
import os
import secrets
import tempfile
from unittest.mock import patch

with tempfile.TemporaryDirectory() as folder:
    os.environ.update(DB_PATH=folder + '/test.sqlite', SECRET_KEY=secrets.token_hex())
    from app.app import app
    from app import routes_discover as discover
    from app.blueprints.auth import _create_user
    from app.db import get_db
    from flask import session

    app.testing = True
    with app.app_context():
        for name in ('first', 'second'):
            _create_user(name, 'temporary-only', name == 'first')
    a, b = app.test_client(), app.test_client()
    for browser in (a, b):
        browser.environ_base["HTTP_ORIGIN"]="http://localhost"
    for uid, client in enumerate((a, b), 1):
        assert client.post('/login', data=dict(username=('first','second')[uid-1],
                                              password='temporary-only')).status_code == 302
    with app.app_context():
        db = get_db()
        original = db.execute("SELECT * FROM app_settings").fetchall()
        columns = [r[1] for r in db.execute("PRAGMA table_info(app_settings)")]
    shared = dict(tmdb_api_key="fixture", tmdb_bearer_token="token", trakt_client_id="client",
                  letterboxd_rss_urls="feed", discover_weight_tmdb="1.27", discover_title_overrides="override")
    assert a.post("/settings/api", json=shared).json["ok"]
    assert a.post("/settings/api", json=dict(show_guidance="",limit_continue_watching=16)).json["ok"]
    assert b.post("/settings/api", json=dict(tmdb_api_key="")).json["ok"]
    saved = a.get("/settings/api").json
    assert all(saved[k] == v for k,v in shared.items())
    assert a.post("/settings/api", json=dict(trakt_client_id="")).json["ok"]
    saved = a.get("/settings/api").json
    assert saved["tmdb_api_key"] == "fixture" and saved["trakt_client_id"] == "" and saved["show_guidance"] == ""
    with app.app_context():
        db = get_db()
        db.execute("DELETE FROM app_settings")
        db.executemany("INSERT INTO app_settings VALUES (" + ",".join("?" for _ in columns) + ")",original)
        db.execute("DELETE FROM user_settings WHERE user_id=1 AND key IN ('show_guidance','limit_continue_watching')")
        db.commit()
    print("Passed admin preference saves, partial shared edits, viewer isolation and explicit clearing")
    health_url = "/api/admin/integration-health"
    with patch("app.routes_settings.get_user_admin_settings", return_value={
        "sonarr_url":"http://test.invalid","sonarr_api_key":"private-fixture",
        "radarr_url":"http://test.invalid"
    }), patch("requests.get") as probe:
        assert b.post(health_url,json={"service":"summary"}).status_code == 403
        assert a.post(health_url,json={"service":"sonarr","url":"http://other.invalid"}).status_code == 400
        summary = a.post(health_url,json={"service":"summary"}).get_json()
        assert summary["services"] == dict(sonarr="ready",radarr="incomplete",seerr="unset",jellyfin="unset")
        assert a.post(health_url,json={"service":"radarr"}).get_json()["state"] == "incomplete"
        probe.assert_not_called()
        probe.return_value.status_code = 200
        probe.return_value.json.return_value = {"version":"5.0.0.3250"}
        row = a.post(health_url,json={"service":"sonarr"}).get_json()
        assert row["version"] == "5.0.0.3250" and row["state"] == "online" and row["ms"] >= 0
        assert probe.call_args.kwargs["allow_redirects"] is False
        probe.side_effect = RuntimeError("private-fixture")
        failed = a.post(health_url,json={"service":"sonarr"})
        assert failed.get_json()["state"] == "failed" and b"private-fixture" not in failed.data
    print("Passed admin integration health, saved settings, setup states, timing and redaction")
    storage_url = "/api/admin/storage-health"
    def storage(client, action):
        return client.post(storage_url, json=dict(action=action))
    assert storage(b,"check").status_code == 403
    assert storage(a,"other").status_code == 400
    assert a.post(storage_url,json=dict(action="check",path="/other")).status_code == 400
    overview = storage(a,"overview").get_json()
    assert overview["path"] == os.environ["DB_PATH"] and overview["free"] > 0
    assert overview["size"] > 0 and overview["uptime"] >= 0
    assert storage(a,"check").get_json() == dict(ok=True,clean=True)
    with app.app_context():
        fixture = get_db()
        fixture.execute("PRAGMA foreign_keys=OFF")
        fixture.execute("CREATE TABLE health_fixture (uid INTEGER REFERENCES users(id))")
        fixture.execute("INSERT INTO health_fixture VALUES (-10)")
        fixture.commit()
        assert storage(a,"check").get_json() == dict(ok=True,clean=False)
        fixture.execute("DROP TABLE health_fixture")
        fixture.commit()
        fixture.execute("PRAGMA foreign_keys=ON")
    assert storage(a,"check").get_json()["clean"]
    from app.routes_settings import _integrity_lock
    with _integrity_lock:
        assert storage(a,"check").status_code == 409
    with patch("app.routes_settings.get_user_admin_settings",return_value=dict(
            jellyfin_url="http://fixture.invalid",jellyfin_api_key="private",jellyfin_user="viewer",
            sonarr_url="http://fixture.invalid",sonarr_api_key="private")), patch("requests.get") as probe:
        probe.return_value.status_code = 200
        probe.return_value.json.side_effect = [[{"Name":"viewer"}],{"Version":"10.11.2"},
                                               [{"Name":"viewer"}], ValueError()]
        def health(name):
            return a.post(health_url,json=dict(service=name)).get_json()
        assert health("jellyfin")["version"] == "10.11.2"
        assert "headers" not in probe.call_args.kwargs
        assert health("jellyfin")["state"] == "online"
        probe.return_value.json.side_effect = None
        for mode,major,expected in [("auto","5","v5"),("auto","4","v3"),("v3","5","v3")]:
            probe.return_value.json.return_value = {"version":major+".0"}
            with patch.dict(os.environ,QD_SONARR_CALENDAR_API=mode):
                assert expected in health("sonarr")["calendar"]
    print("Passed storage overview, SQLite check, admin guard, Jellyfin fallback and calendar preference")
    from app.backups import Store
    import sqlite3
    from pathlib import Path
    import datetime as backup_time
    backup_url = '/api/admin/backups'
    def backup_call(action, **extra):
        return a.post(backup_url,json=dict(action=action,**extra))
    with patch.dict(os.environ, QD_BACKUP_DIR=folder+'/snapshots'):
        assert b.post(backup_url,json=dict(action='manual')).status_code == 403
        assert backup_call('manual',path='/other').status_code == 400
        store = Store()
        assert not store.run(daily=True) and not store.root.exists()
        cfg = backup_call('status').get_json()['config']
        assert cfg == dict(keep=14,enabled=False,zone='UTC',at='03:00')
        for bad in (dict(keep=0),dict(at='24:00'),dict(enabled=1),dict(zone='../tmp')):
            assert backup_call('save',config=cfg|bad).status_code == 400
        with store.lock():
            assert backup_call('manual').status_code == 409
        assert backup_call('manual').status_code == 503
        store.root.mkdir(mode=0o700)
        manual = backup_call('manual').get_json()['history'][0]
        copy = store.root/manual['name']
        assert copy.stat().st_mode & 0o777 == 0o600
        backup_db = sqlite3.connect(copy)
        assert backup_db.execute('SELECT count(*) FROM users').fetchone()[0] == 2
        assert backup_db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
        backup_db.close()
        other = store.root/'unrelated.sqlite'
        other.write_text('preserve')
        assert backup_call('save',config=cfg|dict(enabled=True,keep=1)).status_code == 200
        def day(d,h):
            return backup_time.datetime(2026,12,d,h,tzinfo=backup_time.timezone.utc)
        assert not store.run(True, day(1,2))
        assert store.run(True, day(1,3)) and not Store().run(True,day(1,4))
        first = store.root/store.status()['history'][0]['name']
        with patch.object(store,'snapshot',side_effect=OSError('fixture')):
            try:
                store.run(True,day(2,4))
            except OSError:
                pass
            else:
                raise AssertionError
        assert first.exists() and store.status()['failed']
        assert store.run(True,day(2,5)) and not first.exists()
        assert len(store.status()['history']) == 2 and copy.exists() and other.read_text()=='preserve'
        assert backup_call('save',config=cfg).status_code == 200
        from app.recovery import next_run, restore, worker_guard
        import shutil
        assert next_run(store.read()) is None
        dst_cfg = dict(config=cfg|dict(enabled=True,zone="America/Chicago",at="02:30"),last_day="")
        spring = backup_time.datetime(2026,3,8,7,tzinfo=backup_time.timezone.utc)
        assert next_run(dst_cfg,spring) == int(spring.timestamp())+3600
        assert backup_call("verify",name=copy.name).get_json()["ok"]
        for action in ("verify","delete","download"):
            assert b.post(backup_url,json=dict(action=action,name=copy.name)).status_code == 403
            assert backup_call(action,name="../other").status_code == 400
        downloaded = backup_call("download",name=copy.name)
        assert downloaded.data == copy.read_bytes() and 'no-store' in downloaded.headers["Cache-Control"]
        downloaded.close()
        assert backup_call("delete",name=copy.name).status_code == 400
        assert backup_call("delete",name=copy.name,confirm=copy.name).get_json()["ok"]
        assert not copy.exists() and other.exists()
        with tempfile.TemporaryDirectory() as stage, patch.dict(os.environ,DB_PATH=stage+"/test.sqlite",QD_BACKUP_DIR=stage):
            demo = Store()
            shutil.copyfile(store.root/store.status()['history'][0]['name'], demo.db)
            demo.run()
            target = demo.status()['history'][0]['name']
            con = sqlite3.connect(demo.db)
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("UPDATE users SET is_active=0 WHERE id=2")
            con.commit()
            con.close()
            with worker_guard(demo):
                try:
                    restore(demo,target,"first","temporary-only")
                    raise AssertionError
                except BlockingIOError:
                    pass
            try:
                restore(demo,target,"first","wrong")
                raise AssertionError
            except ValueError:
                pass
            assert len(demo.status()['history']) == 1
            safety = restore(demo,target,"first","temporary-only")
            assert demo.meta.with_suffix(".epoch").exists()
            for path,active in [(demo.db,1),(demo.root/safety,0)]:
                con = sqlite3.connect(path)
                assert con.execute("SELECT is_active FROM users WHERE id=2").fetchone()[0] == active
                con.close()
            (demo.root/target).write_bytes(b'bad')
            try:
                restore(demo,target,"first","temporary-only")
                raise AssertionError
            except sqlite3.DatabaseError:
                pass
            assert len(demo.status()['history']) == 2
    print("Passed backup management, download isolation, time change, offline WAL restore and safety copy")
    print("Passed admin-only backups, verified copy, lock, schedule, retention and failure recovery")
    # Fresh admins can open Home with no global settings or only a personal connection.
    from app import guidance
    from unittest.mock import Mock
    base_guide = "/api/discover/guidance/"
    assert app.test_client().get(base_guide+"tv/5").status_code == 302
    assert a.get(base_guide+"other/1").status_code == 400
    def reply(data):
        return Mock(status_code=200, json=lambda:data)
    with patch("app.routes_discover._tmdb_is_configured",return_value=True), patch("requests.get") as get, \
            patch.dict(os.environ,QD_DTDD_API_KEY=""):
        guidance._cache.clear()
        get.return_value = reply({"results":[{"iso_3166_1":"US","release_dates":[
            {"certification":"PG","descriptors":["language"]}]},{"iso_3166_1":"CA","release_dates":[{"certification":"G"}]}]})
        assert a.get(base_guide+"movie/55").get_json()["ratings"] == {"PG":["language"]}
        assert get.call_count == 1
        with patch.dict(os.environ,QD_DTDD_API_KEY="fixture-secret"):
            item = dict(id=1,tmdbId=55,itemTypeName="TV",itemTypeId=16)
            topic = dict(topicName="fixture", yesSum=3,noSum=1,severity=dict(levels=["Low","High"],counts=[1,2]))
            get.side_effect = [reply({"results":[dict(iso_3166_1="US",rating="TV-14")]}),
                               reply([item,dict(item,itemTypeName="Movie",id=2,itemTypeId=15)]),
                               reply(dict(item,topicItemStats=[topic],overview="not for display"))]
            guide = a.get(base_guide+"tv/55").get_json()
            assert guide["ratings"] == {"TV-14":[]} and guide["topics"][0]["votes"] == [["Low",1],["High",2]]
            assert "fixture-secret" not in str(guide) and "not for display" not in str(guide)
            assert a.get(base_guide+"tv/55").get_json() == guide and get.call_count == 4
            get.side_effect = [reply([item])]
            assert not a.get(base_guide+"movie/55").get_json()["topics"]
            with patch.dict(os.environ,QD_DTDD_API_KEY="changed"):
                get.side_effect = [reply({})]
                offline = a.get(base_guide+"tv/55").get_json()
                assert offline["community"] == "unavailable" and offline["ratings"] == {"TV-14":[]}
                get.side_effect = [Mock(status_code=429)]
                assert a.get(base_guide+"tv/55").json["community"] == "limited"
                get.side_effect = [reply([item]), reply(dict(item,topicItemStats=[
                    topic, None, dict(topic,severity="unknown",yesSum=1)]))]
                recovered = a.get(base_guide+"tv/55").json
                assert recovered["community"] == "ok" and len(recovered["topics"]) == 2
        guidance._cache.clear()
    print("Passed on-demand guidance, US ratings, exact media matching, vote counts, isolation and outage fallback")
    key_route = '/api/admin/guidance-key'
    with patch.dict(os.environ,QD_DTDD_API_KEY=""), patch("requests.get") as probe:
        existing = guidance.key_path()
        existing.write_text("fixture-original")
        def key_call(action, **kwargs):
            return a.post(key_route,json=dict(action=action,**kwargs))
        assert b.post(key_route,json=dict(action="status")).status_code == 403
        response = key_call("status")
        assert response.json["source"] == "file" and b"fixture-original" not in response.data
        assert key_call("save",key="").status_code == 400 and existing.read_text()=="fixture-original"
        probe.return_value = reply([dict(id=15,name="Movie")])
        assert key_call("test").json["check"] == "accepted"
        assert probe.call_args.kwargs["headers"]["X-API-KEY"] == "fixture-original"
        assert not probe.call_args.kwargs["allow_redirects"]
        probe.return_value.status_code=401
        assert key_call("test").json["check"] == "rejected"
        response = key_call("save",key="fixture-replacement")
        assert b"fixture-replacement" not in response.data and existing.read_text()=="fixture-replacement"
        assert existing.stat().st_mode & 0o777 == 0o600
        with patch.dict(os.environ,QD_DTDD_API_KEY="env"):
            assert key_call("remove",confirm=True).status_code == 409
        assert key_call("remove").status_code == 400
        assert key_call("remove",confirm=True).json["source"]=="none"
        assert not existing.exists()
    print("Passed guidance key detection, admin restriction, test, replacement, redaction and removal")
    with patch.dict(os.environ, QD_DTDD_API_KEY="fake-health-key"):
        status = a.post(health_url, json={"service":"summary"})
        assert status.json["guidance"] == "ready" and b"fake-health-key" not in status.data
    marker = b'id="qdGuide"'
    assert marker in a.get('/').data
    for enabled in ('', '1'):
        assert b.post('/settings/api', json=dict(show_guidance=enabled)).status_code == 200
        for page in ('/', '/discover', '/watchlist'):
            assert (marker in b.get(page).data) == bool(enabled), page
        assert marker in a.get('/').data
    print("Passed guidance visibility, viewer isolation and health key redaction")
    assert a.get('/').status_code == 200
    from app.models_settings import update_user_admin_settings
    with app.app_context():
        update_user_admin_settings(1, dict(sonarr_url="http://test.invalid", sonarr_api_key="fixture"))
    assert a.get('/').status_code == 200
    assert app.test_client().get('/').status_code == 302
    with app.app_context():
        db = get_db()
        db.execute("DELETE FROM user_admin_settings WHERE user_id=1")
        db.commit()
    print("Passed fresh admin Home, Sonarr-only Home and signed-out redirect")
    cases = [(1, '', False), (1, '?min_rating=9', False),
             (1, '?hide_owned_requested=1', True), (1, '?sort=for_you', False),
             (2, '', False)]
    keys = set()
    for marker, (uid, query, hide) in enumerate(cases):
        with app.test_request_context('/api/discover/items' + query):
            session['user_id'] = uid
            sql = []
            get_db().set_trace_callback(sql.append)
            args = ('aggregate', 'all', 1)
            keys.add(discover._discover_build_key(*args, hide_owned_requested=hide))
            discover._cache_set(*args, hide_owned_requested=hide, payload={'marker':marker})
            assert len(sql) == 1, sql
    assert len(keys) == len(cases)
    with patch.object(discover, '_tmdb_is_configured', return_value=True):
        for marker, (uid, query, _) in enumerate(cases):
            assert (a if uid == 1 else b).get('/api/discover/items'+query).json == {'marker':marker}
    with patch.dict(discover._DISCOVER_WARM_STATE, running=True):
        assert a.post('/api/discover/warm-start').json['started'] is False
    assert a.get('/healthz').status_code == 200
    assert a.get('/api/admin/system-usage').json['ok']
    def trending(media, page):
        return [dict(title=f'Page {page}', media_type='movie', tmdb_id=str(page),
                     vote_average=page, poster_url='/test')]
    with patch.multiple(discover, _tmdb_is_configured=lambda: True,
                        _get_tmdb_trending_cached=trending,
                        normalize_and_score_items=lambda rows, **kwargs: rows,
                        find_in_library_batch=lambda rows: {'row-0': {'in_library': rows[0]['tmdb_id']=='1'}},
                        find_requested_series_batch=lambda rows: {},
                        find_requested_movies_batch=lambda rows: {}):
        url = '/api/discover/items?source=tmdb_trending'
        assert a.get(url+'&min_rating=9').json['items'] == []
        page = a.get(url+'&hide_owned_requested=1').json
        assert [x['title'] for x in page['items']] == ['Page 2','Page 3','Page 4'], page
        one = a.get(url+'&hide_owned_requested=1&single_page=1').json
        assert one['items'] == [] and not one['source_exhausted'], one
        two = a.get(url+'&hide_owned_requested=1&single_page=1&page=2').json
        assert [x['title'] for x in two['items']] == ['Page 2'], two
    from app.downloads import summarize, progress
    from app import routes_dashboard
    from app.clients import sonarr
    assert b.get('/now-watching').status_code == 302
    assert a.get('/now-watching').status_code == 200
    assert b.get('/api/jellyfin/active-sessions?all=1').json['items'] == []
    fixture = dict(NowPlayingItem=dict(Id='episode',SeriesId='series',RunTimeTicks=600000000),
                   PlayState=dict(PositionTicks=150000000,IsPaused=True))
    with patch.object(routes_dashboard, '_cfg', return_value='mock'), patch.object(routes_dashboard, '_jf_get', return_value=[fixture]):
        session = a.get('/api/jellyfin/active-sessions?all=1').json['items'][0]
        assert session['poster_id']=='series' and session['remaining_seconds']==45
        del fixture['NowPlayingItem']['SeriesId']
        del fixture['NowPlayingItem']['RunTimeTicks']
        session = a.get('/api/jellyfin/active-sessions?all=1').json['items'][0]
        assert session['poster_id']=='episode' and session['remaining_seconds'] is None
    assert b.get('/downloads').status_code == 302
    assert b'queueBadge' not in b.get('/').data
    assert a.get('/downloads').status_code == 200
    pack = [dict(downloadId='transfer', series={'title':'Fixture'},
                 episode=dict(seasonNumber=n, episodeNumber=2), status='downloading',
                 size=200, sizeleft=75) for n in (1,2)]
    with patch.object(routes_dashboard, '_user_setting', return_value='1'), patch.object(
        sonarr, '_sonarr_get', side_effect=[
            dict(totalRecords=3,records=pack[:1]),
            dict(totalRecords=3,records=[pack[1],dict(downloadId='other',size=10,sizeLeft=0)])]) as api:
        path='/api/sonarr/queue-summary?all=1'
        assert b.get(path).json['items']==[] and not api.called
        data=a.get(path).json
        assert api.call_count==2 and data['count']==2 and not data['partial'],data
        assert data['items'][0]['display_code']=='2 seasons'
        assert [x['progress'] for x in data['items']]==[62.5,100]
        assert 'transfer' not in str(data)
    assert progress([dict(size=200,sizeleft=50),dict(size=100,sizeLeft=100)])==50
    assert progress([dict(size=10000,sizeleft=9999)])==0.1
    assert progress([dict(size=100)]) is None
    assert progress([dict(size=123,sizeleft=123)]*4) is None
    assert len(summarize([dict(downloadId='one'),dict(downloadId='one')],'radarr'))==1
    print('Passed admin queue, pagination, grouped seasons and progress checks')

    assert b.get('/api/admin/system-usage').status_code in (302,403)
    with app.app_context():
        get_db().execute('ALTER TABLE app_settings RENAME TO offline_fixture')
        get_db().commit()
    assert a.get('/healthz').status_code == 503
    print('Passed Discover variants, user isolation, SQL count, warm alias, usage and readiness')

    import unittest
    expected_logs = unittest.TestCase().assertLogs
    import contextlib
    import io
    import requests
    from app.clients import radarr
    buffer = io.StringIO()
    with expected_logs("queuedeck", level="WARNING") as tmdb_logs, contextlib.redirect_stdout(buffer), patch.object(radarr, '_tmdb_params', return_value={'api_key':'test-marker'}), patch('requests.get') as get:
        upstream = requests.Response()
        upstream.status_code = 404
        upstream.url = 'https://example.invalid/?api_key=test-marker'
        get.return_value = upstream
        for _ in range(2):
            assert radarr._tmdb_release_dates_for_movie('123') == {}
        assert get.call_count == 1
        assert a.get('/img/tmdb/example.jpg').status_code == 404
        get.side_effect = requests.ReadTimeout('test-marker')
        assert radarr._tmdb_release_dates_for_movie('456') == {}
        assert a.get('/img/tmdb/example.jpg').status_code == 503
        get.side_effect = None
        upstream.status_code = 200
        upstream._content = b'fixture'
        upstream.headers['Content-Type'] = 'image/jpeg'
        assert a.get('/img/tmdb/example.jpg').data == b'fixture'
    assert 'test-marker' not in buffer.getvalue() + str(tmdb_logs.output)
    assert any('watchlist-tmdb request failed' in line for line in tmdb_logs.output)
    print('Passed TMDb log redaction, cached 404, poster timeout and recovery')

    import logging
    from app import routes_admin, routes_seerr
    from app.diagnostics import public_error
    from app import create_app

    marker = 'test-marker'
    failure = requests.ConnectionError('https://example.invalid/?api_key=' + marker)
    assert marker not in public_error(failure)
    with patch('requests.get', side_effect=failure):
        result = routes_admin._admin_jellyfin_list_users("https://example.invalid", marker)
        assert not result['ok'] and marker not in str(result)
    with patch.multiple(routes_seerr, _seerr_configured=lambda: True, _seerr_base=lambda: "",
                        _user_setting=lambda key: "9", _radarr_movie_index=lambda: ({}, {}),
                        _sonarr_series_index=lambda: ({}, {}, {}, {}, {}),
                        _seerr_fetch_all_requests=lambda: [
                            dict(requestedBy=dict(id=7), media=dict(mediaType='movie', tmdbId=18))
                        ]):
        result = a.get('/api/seerr/watchlist').json
        assert result['ok'] and result['movies'] == [] and result['tv'] == [], result

    os.environ['DB_PATH'] = folder + '/errors.sqlite'
    fixture = create_app()
    @fixture.get('/timeout')
    def timeout_fixture():
        raise requests.Timeout(marker)
    @fixture.get('/unexpected')
    def unexpected_fixture():
        raise RuntimeError(marker)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logger = logging.getLogger('queuedeck')
    logger.addHandler(handler)
    try:
        for endpoint, status in [('/timeout', 504), ('/unexpected', 500)]:
            response = fixture.test_client().get(endpoint)
            assert response.status_code == status and marker.encode() not in response.data
        assert marker not in stream.getvalue() and 'RuntimeError' in stream.getvalue()
    finally:
        logger.removeHandler(handler)
    print('Passed provider and Flask error sanitization and empty Seerr Watchlist checks')

    os.environ["DB_PATH"] = folder + "/test.sqlite"
    from app import routes_rewind as rw
    from app.models_settings import update_user_admin_settings
    from datetime import date
    from unittest.mock import Mock
    c = dict(start=15, end=31)
    assert rw.season(c, date(2026,12,15)) == rw.season(c, date(2027,1,31)) == 2026
    assert not rw.season(c, date(2027,2,1))
    admin, guest = app.test_client(), app.test_client()
    for browser in (admin, guest):
        browser.environ_base["HTTP_ORIGIN"]="http://localhost"
    for client, name in [(admin,'first'),(guest,'second')]:
        assert client.post('/login', data=dict(username=name,password='temporary-only')).status_code == 302
    assert guest.get('/rewind').status_code == 404
    assert guest.get('/admin/rewind').status_code in (302,403)
    assert admin.get('/admin/rewind').status_code == 200
    with app.app_context():
        for uid,name in enumerate(['first','second'],1):
            update_user_admin_settings(uid,dict(jellyfin_url='https://example.invalid',
                jellyfin_user=name,jellyfin_api_key='test-only',anime_paths='/Anime'))
    def upstream(method,url,**kwargs):
        assert not kwargs['allow_redirects']
        if url.endswith('/Users'):
            obj = [dict(Name='first',Id='a'*32),dict(Name='second',Id='b'*32)]
        elif url.endswith('/Items'):
            obj = dict(Items=[dict(Id='c'*32,Path='/Anime/Series',SeriesId='f'*32)])
        else:
            sql = kwargs['json']['CustomQueryString']
            if 'COUNT' in sql:
                obj = dict(colums=['count'],results=[['4']])
            else:
                assert 'b'*32 in sql and 'a'*32 not in sql
                obj = dict(colums=list('abcde'),results=[
                    ['Episode','c'*32,'Series - s01e02 - Hello','1800','2026-03-12'],
                    ['Movie','e'*32,'<Film>','3600','2026-04-12'],
                    ['Movie','z','Other','600','2026-04-12'],
                    ['TvChannel','y','Channel','-2147483648','2026-04-15']])
        return Mock(status_code=200,json=lambda:obj)
    def configure(action):
        return admin.post('/admin/rewind',headers={'X-QueueDeck':'rewind'},json=dict(c,action=action))
    with patch.object(rw.requests,'request',side_effect=upstream), patch.object(rw,'season',return_value=2026):
        assert configure('enable').status_code == 200
        page = guest.get('/rewind?user_id=1')
        assert page.status_code == 200 and b'1h 40m' in page.data and b'Anime' in page.data
        assert b'&lt;Film&gt;' in page.data and b'Live TV' not in page.data and b'Music' not in page.data
        assert b'test-only' not in page.data
        assert b'Your year at a glance' in page.data
        assert b'/img/jellyfin/primary/'+b'f'*32 in page.data
        with patch.object(rw, 'viewer_id', side_effect=ValueError()):
            assert guest.get('/rewind').status_code == 503
        with patch.object(rw, 'records', side_effect=requests.Timeout('sensitive-test')):
            assert guest.get('/rewind').status_code == 200
            other = admin.get('/rewind')
            assert other.status_code == 503 and b'sensitive-test' not in other.data
            with app.app_context():
                update_user_admin_settings(2,dict(jellyfin_user='changed'))
            assert guest.get('/rewind').status_code == 503
        with app.app_context():
            update_user_admin_settings(2,dict(jellyfin_user='second'))
        with patch.object(rw.time, 'monotonic', return_value=10**12), patch.object(rw,'records', return_value=[]) as build:
            guest.get('/rewind')
            assert build.called
        assert configure('disable').status_code == 200 and guest.get('/rewind').status_code == 404
    print('Passed Rewind permissions, viewer binding, seasonal dates, playback filtering and categories')

    batch = [['Episode',i,'Series - s01e01 - Pilot',t,'2026-05-01']
             for i,t in [('a',310),('a',600),('b',300),('c',299)]]
    slides = rw.summarize(batch,set())
    assert any(s['headline']=='2 episodes' for s in slides)
    assert not rw.summarize([['Episode','x','bad',-2147483648,'2026-05-01']],set())
    print('Passed Rewind cache separation, expiry, outage, poster and binge checks')

    # A full first page of TV must not starve the independent anime shelf.
    def episode(sid, number=1, anime=True):
        return dict(Id=f'{sid}-{number}', SeriesId=sid, SeriesName=sid,
                    Path=('/Anime/' if anime else '/TV/') + sid, IndexNumber=number,
                    ParentIndexNumber=1, DateCreated='2026-01-01', UserData={})

    bulk = [episode('bulk', i, False) for i in range(500)]
    recent = bulk + [episode(k) for k in ('hidden','later','started','resumed','next','pack')]
    recent += [episode('pack',2)] + [episode(str(i)) for i in range(15)]
    calls = []
    def fake_library(url, params, **kwargs):
        offset = int(params['StartIndex'])
        calls.append((url, offset))
        if url.endswith('/Items'):
            batch = recent
        else:
            sid = url.split('/')[-2]
            batch = [episode(sid)]
            if sid in ('pack','started'):
                batch = [episode(sid,i) for i in range(510)]
            if sid == 'started':
                batch[-1]['UserData']['Played'] = True
            if sid == 'resumed':
                batch[0]['UserData']['PlaybackPositionTicks'] = 100
        return Mock(json=lambda:dict(Items=batch[offset:offset+500], TotalRecordCount=len(batch)))
    state = {k:dict(kind='remaining_series',item_id=k,hidden=k=='hidden',
                    snooze_until=9999999999 if k=='later' else 0) for k in ('hidden','later')}
    with patch.multiple(routes_dashboard, _cfg=lambda k,*args: '/Anime/' if k=='anime_paths' else 'fake',
                        find_user_id_by_name=lambda name:'viewer', _get_state_all=lambda uid:state,
                        _jellyfin_play_base=lambda:'https://example.invalid',
                        get_next_up=lambda **kw:dict(Items=[episode('next')])), patch('requests.get',side_effect=fake_library):
        split = guest.get('/api/jellyfin/latest-unwatched-split?tv_limit=1&anime_limit=10').json
        assert [r['series_id'] for r in split['anime_items']] == ['next','pack']+[str(i) for i in range(8)]
        assert split['anime_items'][1]['unwatched_count'] == 510
        assert split['tv_count'] == 1
        assert ('fake/Users/viewer/Items',500) in calls
        assert not any('/Shows/9/' in url for url,_ in calls)
        with patch.object(routes_dashboard,'_user_setting',return_value='3'):
            assert guest.get('/api/jellyfin/latest-unwatched-split?tv_limit=1').json['anime_count']==3
        assert guest.get('/api/jellyfin/latest-unwatched-split?anime_limit=30').json['anime_count']==17
    print('Passed Latest Unwatched paging, series counts, suppression and anime limits')

    def row_page(base,key,path,params,timeout):
        if params.get('Filters') == 'IsPlayed':
            assert path == '/Users/viewer/Items' and params['Limit'] == 1
            sid = params['ParentId']
            if sid == 'untouched':
                return dict(Items=[])
            return dict(Items=[dict(SeriesId=sid,UserData=dict(Played=sid!='resumed'))])
        if path.endswith('/Items'):
            batch = [dict(Id=s, Name=s, UserData=dict(PlayedPercentage=10,UnplayedItemCount=3))
                     for s in ('hidden','long','other','done')]
        else:
            sid = path.split('/')[-2]
            assert sid != 'hidden'
            batch = [dict(Id=str(i), ParentIndexNumber=1+i//10,IndexNumber=1+i%10,Name='Ep',
                          UserData=dict(Played=(i<10 or sid=='done') and sid not in ('untouched','resumed'),
                                        PlaybackPositionTicks=100 if sid=='resumed' else 0))
                     for i in range(510 if sid=='long' else 15)]
        i=params['StartIndex']
        return dict(Items=batch[i:i+500],TotalRecordCount=len(batch))
    pilots=[episode('untouched'),episode('resumed')]
    hints=pilots+[dict(Id='14',SeriesId='other',Path='/TV/a')]
    split_hints=pilots+[dict(Id='14',SeriesId='other',Path='/TV/a'),
           dict(Id='a',SeriesId='a',Path='/Anime/a'),dict(Id='b',SeriesId='b',Path='/Anime/b')]
    with patch.multiple(routes_dashboard,_cfg=lambda k,*a:'/Anime/' if k=='anime_paths' else 'fake',
                        _jf_get=row_page,find_user_id_by_name=lambda name:'viewer',_get_state_all=lambda uid:state,
                        _jellyfin_play_base=lambda:'https://example.invalid',
                        get_next_up=lambda **kw:dict(Items=hints)):
        data=guest.get('/api/jellyfin/series-remaining?limit=120').json
        assert not data['partial'] and data['count']==2, data
        first,second=data['items']
        assert first['remaining_episodes']==500 and first['series_total_episodes']==510
        assert first['remaining_pct']==98.04 and first['season_total_episodes']==10
        assert first['next_item_id']=='10' and second['next_item_id']=='14'
        assert guest.get('/api/jellyfin/series-remaining?limit=1').json['items']==[first]
        hints = split_hints
        split=guest.get('/api/jellyfin/nextup/split?tv_limit=2&anime_limit=1').json
        assert len(split['tv'])==len(split['anime'])==1
        assert split['anime'][0]['item_id']=='a' and not split['partial']
        print('Passed untouched and resumed pilot exclusions, eligible suggestions and limit backfill')
    from app.clients import jellyfin as jf_rows
    with patch.object(jf_rows,'_get',side_effect=lambda url,params,timeout:dict(
             Items=[dict(Id=str(i)) for i in range(int(params['StartIndex']),min(201,int(params['StartIndex'])+200))],
             TotalRecordCount=201)):
        assert len(jf_rows._nextup_raw('viewer'))==201
    print('Passed whole-series progress, fallback, season counts, suppression, sorting and Next Up paging')

    from app.clients.sonarr_calendar import calendar_rows
    from unittest.mock import Mock
    for mode, server, version in [('v3','5','v3'),('auto','4','v3'),('auto','5','v5'),('v5','5','v5')]:
        with patch.dict(os.environ, QD_SONARR_CALENDAR_API=mode), patch('requests.get') as fetch:
            for flag in ('true','false'):
                fetch.reset_mock()
                fetch.side_effect = ([Mock(status_code=200,json=lambda:dict(version=server+'.0'))]
                                     if mode=='auto' else []) + [Mock(status_code=200,json=lambda:[])]
                assert calendar_rows('http://test/base/',{},dict(unmonitored=flag)) == []
                assert fetch.call_args.args[0]=='http://test/base/api/'+version+'/calendar'
                assert fetch.call_args.kwargs['params']=={('unmonitored' if version=='v3' else 'includeUnmonitored'):flag}
    with patch.dict(os.environ, QD_SONARR_CALENDAR_API='v5'), patch('requests.get') as fetch:
        fetch.side_effect=[Mock(status_code=404),Mock(status_code=200,json=lambda:[{'id':7}])]
        assert calendar_rows('http://test',{},dict(unmonitored='true'))==[{'id':7}]
        assert fetch.call_args.kwargs['params']==dict(unmonitored='true')
    print('Passed Sonarr calendar v3, v5, auto detection, empty calendar and fallback')

    with patch.dict(os.environ, QD_SONARR_CALENDAR_API='auto'), patch('requests.get') as fetch:
        full = [{'id': i, 'series': {'title':'Show'}} for i in range(120)]
        for incomplete in ([{'id': i} for i in range(120)], full[:119]+[{'series':{}}], full):
            trace = []
            fetch.reset_mock()
            fetch.side_effect = [Mock(status_code=200,json=lambda:dict(version='5.0.0.3250')),
                                 Mock(status_code=200,json=lambda:incomplete),
                                 Mock(status_code=200,json=lambda:full)]
            params = dict(includeSeries='true',includeEpisodeFile='true',unmonitored='true',start='2026-12-01')
            assert calendar_rows('http://test',{},params,trace=trace)==full
            assert fetch.call_count == (2 if incomplete==full else 3)
            if incomplete!=full:
                assert fetch.call_args.args[0]=='http://test/api/v3/calendar'
                assert fetch.call_args.kwargs['params']==params
                assert trace[-1]==('v3',120,120)
    print('Passed v5 calendar full, partial and absent series metadata checks')

    from app.clients import sonarr_calendar as sc
    with patch.dict(os.environ, QD_SONARR_CALENDAR_API='v5'), patch('requests.get') as fetch:
        sc._catalogs.clear()
        raw = [dict(id=i,seriesId=i%2+1,seasonNumber=0,hasFile=False) for i in range(120)]
        def response(rows):
            return Mock(status_code=200,json=lambda:rows)
        catalog = [dict(id=i,title='Show '+str(i),titleSlug='slug',path='private') for i in (1,2)]
        def joined(base='http://test',key='one'):
            return calendar_rows(base,{'X-Api-Key':key},dict(includeSeries='true',unmonitored='true'))
        fetch.side_effect=[response(raw),response(catalog),response(raw)]
        assert joined()[0]['series']['slug']=='slug'
        warm=joined()
        assert len(warm)==120 and fetch.call_count==3 and 'series' not in raw[0]
        assert all(r['seriesId']==r['series']['id'] and 'path' not in r['series'] for r in warm)
        for base,key in [('http://test','two'),('http://other','two')]:
            fetch.side_effect=[response(raw),response(catalog)]
            joined(base,key)
            assert fetch.call_args.args[0]==base+'/api/v5/series'
        with patch.object(sc.time,'monotonic',return_value=10**12):
            fetch.side_effect=[response(raw),response(catalog)]
            joined('http://other','two')
            assert fetch.call_args.args[0].endswith('/series')
        fetch.side_effect=[response([dict(seriesId=3)]),response(catalog),response(full)]
        assert joined('http://other','two')==full
        assert fetch.call_args.args[0]=='http://other/api/v3/calendar'
        sc._catalogs.clear()
    print('Passed native v5 series join, cache reuse, expiry, connection isolation and missing ID fallback')

    from app import routes_rss as feed
    fixture_show = dict(id=88,title='Show')
    episodes = [dict(seriesId=88,series=fixture_show,id=n,seasonNumber=1,episodeNumber=n,
                     hasFile=False,airDate='2025-01-01') for n in (1,2,3)]
    multi = [dict(series=fixture_show,episode=episodes[0],episodes=episodes[:2],
                  size=400,sizeLeft=100,downloadId='group')]
    transfers=summarize(multi,'sonarr')
    assert len(transfers)==1 and transfers[0]['progress']==75 and transfers[0]['title']=='2 episodes'
    with patch.multiple(routes_dashboard,_cfg=lambda *a:'fixture',get_queue=lambda **k:multi,
                        get_calendar=lambda **k:[episodes[0]],get_series_slug_map=lambda:{},
                        _get_sonarr_finale_types=lambda sid:{}):
        missing=routes_dashboard._build_sonarr_missing_items()
        assert sorted(e['episode_id'] for e in missing)==[1,2]
    with patch.multiple(feed,_sonarr_cfg_for=lambda uid:('http://test','fake'),
                        calendar_rows=lambda *a,**k:episodes,_is_airing_tonight=lambda date:True), \
         patch('requests.get',return_value=Mock(json=lambda:dict(records=multi))):
        labels=[r['_rss_desc'] for r in feed._build_airing_tonight_missing_for_user(1,10)]
        assert ['In queue' in label for label in labels]==[True,True,False]
        assert 'Missing' in labels[2]
    print('Passed grouped queue, duplicate episode, transfer progress and RSS status checks')

    from requests import Request
    from urllib.parse import parse_qs, urlsplit
    with patch.dict(os.environ, QD_SONARR_CALENDAR_API='v5'), patch('requests.get') as fetch:
        direct = [dict(id=i, series=dict(title="Show")) for i in range(123)]
        fetch.return_value = Mock(status_code=200, json=lambda:direct)
        for files in (False, True):
            fetch.reset_mock()
            params = dict(includeSeries='true', includeEpisodeFile=files, unmonitored=True)
            original = params.copy()
            assert sc.calendar_rows('http://test', {}, params) == direct
            assert fetch.call_count == 1 and params == original
            query = fetch.call_args.kwargs['params']
            url = Request('GET', fetch.call_args.args[0], params=query).prepare().url
            assert parse_qs(urlsplit(url).query) == dict(includeUnmonitored=['true'],
                includeSubresources=['series','episodeFile'] if files else ['series'])
    print('Passed direct v5 calendar series and repeated subresource encoding')

    calendar_sample = [dict(episodes[0], id=n, episodeNumber=n, finaleType=f)
                       for n,f in enumerate((None,'season','series','midseason'),1)]
    excluded = [dict(episodes[0], id=9, episodeNumber=9, **kw) for kw in
                (dict(hasFile=True), dict(monitored=False), dict(airDate='2099-01-01'),
                 dict(series=dict(fixture_show,monitored=False)))]
    with patch.multiple(routes_dashboard,_cfg=lambda *a:'fixture',get_queue=lambda **k:[],
                        get_calendar=lambda **k:calendar_sample+excluded,
                        get_upcoming=lambda **k:calendar_sample,get_series_slug_map=lambda:{}), \
         patch.object(routes_dashboard,'_get_sonarr_finale_types') as details:
        upcoming=a.get('/api/sonarr/upcoming').get_json()['items']
        missing=routes_dashboard._build_sonarr_missing_items()
        for group in (upcoming,missing):
            assert {e['episode_id']:e['finale_type'] for e in group}=={1:'',2:'season',3:'series',4:'midseason'}
        details.assert_not_called()
        details.return_value={(1,2):'season'}
        with patch.object(routes_dashboard,'get_queue',return_value=multi), \
             patch.object(routes_dashboard,'get_calendar',return_value=[]):
            assert {e['episode_id']:e['finale_type'] for e in routes_dashboard._build_sonarr_missing_items()}=={1:'',2:'season'}
        details.assert_called_once_with(88)
    print('Passed calendar finale metadata, missing filters and queue-only fallback')

    from app.clients import jellyfin as extra_jf
    stick = dict(episode('stick',10,False),ParentIndexNumber=2,SeriesName='Stick')
    available = [dict(stick,Id='later-ep',IndexNumber=11),dict(stick,Id='played',IndexNumber=9,UserData={'Played':True}),
                 dict(stick,Id='missing',IndexNumber=8,IsMissing=True),stick]
    def extra_page(url,params,timeout):
        assert params['ParentId']=='mytv' and params['Filters']=='IsUnplayed'
        start=params['StartIndex']
        return dict(Items=available[start:start+2] if 'viewer' in url else [],
                    TotalRecordCount=len(available))
    def latest_extra(url,params,**kwargs):
        rows = [stick,episode('untouched',1,False)] if url.endswith('/Items') else [episode('untouched',1,False)]
        return Mock(json=lambda:dict(Items=rows,TotalRecordCount=len(rows)))
    with patch.multiple(extra_jf,_base=lambda:'http://example.invalid',_username=lambda:'test',
                        find_user_id_by_name=lambda name:'viewer',_mytv_view_id=lambda:'mytv',
                        _get=extra_page,_nextup_raw=lambda *a,**kw:[episode('untouched',1,False)]),          patch.multiple(routes_dashboard,_cfg=lambda k,*a:'/Anime/' if k=='anime_paths' else 'fake',
                        _jf_get=lambda *a,**kw:dict(Items=[]), find_user_id_by_name=lambda name:'viewer',
                        _get_state_all=lambda uid:{},_jellyfin_play_base=lambda:'https://example.invalid'),          patch('requests.get',side_effect=latest_extra):
        extra_jf.clear_nextup_cache()
        assert not extra_jf.additional_tv_episodes('another')
        for upstream in ([],[stick]):
            extra_jf.clear_nextup_cache()
            with patch.object(extra_jf,'_nextup_raw',return_value=upstream+[episode('untouched',1,False)]):
                split=guest.get('/api/jellyfin/nextup/split').json
                assert [e['item_id'] for e in split['tv']]==[stick['Id']] and not split['anime']
        latest=guest.get('/api/jellyfin/latest-unwatched-split?tv_limit=1&anime_limit=0').json
        assert [s['series_id'] for s in latest['tv_items']]==['untouched']
        with patch.object(extra_jf,'_mytv_view_id',return_value=''):
            assert not guest.get('/api/jellyfin/nextup/split').json['tv']
            assert not extra_jf.additional_tv_episodes('viewer')
        extra_jf.clear_nextup_cache()
    print('Passed watch-and-delete TV, paging, duplicate suggestions, viewer isolation and latest backfill')

    from app.clients import sonarr as sc22
    sc22._catalogs.clear()
    query22 = [dict(key='q', tvdb_id=101, media_type='tv')]
    with patch.object(sc22,'_sonarr_base',return_value='http://a') as server, \
         patch.object(sc22,'_sonarr_headers',return_value={'X-Api-Key':'secret-fixture'}) as auth22, \
         patch('requests.get') as fetch22:
        def catalog22(name, tvdb):
            return Mock(status_code=200,json=lambda:[dict(id=7,title=name,titleSlug=name,tvdbId=tvdb)])
        fetch22.side_effect=[catalog22('alpha',101),catalog22('beta',202),catalog22('other',303),
                             Mock(status_code=401),catalog22('renewed',404),catalog22('expired',505)]
        assert sc22.get_series_slug_map()=={7:'alpha'}
        assert sc22.find_requested_series_batch(query22)['q']['in_sonarr']
        server.return_value='http://b'
        assert not sc22.find_requested_series_batch(query22)['q']['in_sonarr']
        assert sc22.get_series_slug_map()=={7:'beta'}
        server.return_value='http://a'
        auth22.return_value={'X-Api-Key':'second-fixture'}
        assert sc22.get_series_slug_map()=={7:'other'}
        assert sc22.get_series_slug_map(force=True)=={}
        assert sc22.get_series_slug_map()=={7:'renewed'}
        auth22.return_value={'X-Api-Key':'secret-fixture'}
        assert sc22.get_series_slug_map()=={7:'alpha'}
        assert 'secret-fixture' not in repr(sc22._catalogs)
        with patch.object(sc22.time,'monotonic',return_value=10**12):
            assert sc22.get_series_slug_map()=={7:'expired'}
        assert fetch22.call_count==6
    sc22._catalogs.clear()
    with patch.multiple(routes_dashboard,_cfg=lambda *a:'fixture',get_queue=lambda **k:[],
                        get_calendar=lambda **k:[dict(episodes[0],series=dict(id=88,titleSlug='direct'))]), \
         patch.object(routes_dashboard,'get_series_slug_map') as lookup22:
        assert routes_dashboard._build_sonarr_missing_items()[0]['series_slug']=='direct'
        lookup22.assert_not_called()
    print('Passed Sonarr connection, API key, request matching, expiry, failure and embedded slug tests')

    from app import routes_watchlist as watch22
    from datetime import datetime as clock22, timezone as tz22, timedelta as delta22
    tomorrow22 = clock22.now(tz22.utc) + delta22(days=1)
    events22 = [dict(seriesId=7, series=dict(id=7, title='Example', titleSlug='example'),
                     seasonNumber=2, episodeNumber=num, title=label,
                     airDateUtc=(tomorrow22 + delta22(minutes=minutes)).isoformat())
                for num, label, minutes in [(4,'Fourth',1440),(2,'Second',0),(3,'Third',21)]]
    with patch.multiple(watch22, _cfg=lambda key,*args:'fixture' if key.startswith('sonarr') else '',
                        _has_user_connection=lambda *args:True, _user_setting=lambda *args:'',
                        _fetch_recent_tv_titles=lambda **kw:set(), _safe_sonarr_calendar=lambda *args:events22):
        watch_data = a.get('/api/watchlist').get_json()
        assert watch_data['ok'] and len(watch_data['tv']) == 1
        assert watch_data['tv'][0]['episode_tag'] == 'S02E02'
        assert [x['subtitle'] for x in watch_data['calendar']] == [
            'S02E02 • Second', 'S02E03 • Third', 'S02E04 • Fourth']
    print('Passed Watchlist next episode and distinct calendar entries across same-day and later airings')

    # Verify the shipped default without relying on a lab environment override.
    import requests as http22
    for status, expected in [(Mock(status_code=200,json=lambda:dict(version='4.0')), 'v3'),
                             (Mock(status_code=200,json=lambda:dict(version='5.0')), 'v5'),
                             (http22.Timeout(), 'v3'), (Mock(status_code=503), 'v3')]:
        with patch.dict(os.environ), patch('requests.get') as fetch:
            os.environ.pop('QD_SONARR_CALENDAR_API', None)
            fetch.side_effect = [status, Mock(status_code=200,json=lambda:[])]
            assert calendar_rows('http://fixture/base', {}, {}) == []
            assert [c.args[0] for c in fetch.call_args_list] == [
                'http://fixture/base/api/v3/system/status',
                'http://fixture/base/api/'+expected+'/calendar']
    print('Passed default Sonarr 4 and 5 calendar selection and unavailable status fallback')

    from app import routes_actions as hidden22
    def hidden_reply(obj, code=200):
        return Mock(status_code=code, json=lambda:obj)
    def hidden_titles(client):
        payload=client.get('/api/state/hidden?enrich=1').get_json()
        return {r['item_id']:r['title'] for r in payload['hidden']+payload['snoozed']}
    with patch.object(hidden22,'_sonarr_base_and_key',return_value=('http://sonarr','one')), patch('requests.get') as lookup:
        for client in (a,b):
            assert client.post('/api/state/hide',json=dict(kind='sonarr_episode',item_id='42663')).status_code==200
        ep22=dict(id=42663,seriesId=287,seasonNumber=2026,episodeNumber=19,title='Test episode')
        lookup.side_effect=[hidden_reply(ep22),hidden_reply({},503)]
        assert hidden_titles(a)['42663']=='S2026E19 • Test episode'
        lookup.side_effect=[hidden_reply(ep22),hidden_reply(dict(id=287,title='Fixture'))]
        assert hidden_titles(a)['42663']=='Fixture • S2026E19 • Test episode'
        hidden22._ENRICH_CACHE.clear()
        lookup.side_effect=None
        lookup.return_value=hidden_reply({},404)
        assert hidden_titles(a)['42663']=='Fixture • S2026E19 • Test episode'
        assert hidden_titles(b)['42663']=='Sonarr episode #42663'
        with patch.object(hidden22,'_sonarr_base_and_key',return_value=('http://other','two')):
            assert hidden_titles(a)['42663']=='Sonarr episode #42663'
        assert a.post('/api/state/snooze',json=dict(kind='sonarr_series',item_id='287',seconds=3600,display_title='Saved show')).status_code==200
        assert hidden_titles(a)['287']=='Saved show'
        assert a.post('/api/state/unhide',json=dict(kind='sonarr_episode',item_id='42663')).status_code==200
        assert '42663' not in hidden_titles(a)
    print('Passed hidden Sonarr partial metadata, retry, saved labels, isolation, snooze and unhide')

    with patch.object(hidden22,'_radarr_base_and_key',return_value=('http://movies','fixture')), \
         patch.object(discover,'_tmdb_is_configured',return_value=True), patch('requests.get') as movies22:
        for mid in ['138432','78239','644617']:
            assert a.post('/api/state/hide',json=dict(kind='radarr_movie',item_id=mid)).status_code==200
        def movie_lookup(url,**kw):
            if url=='http://movies/api/v3/movie':
                return hidden_reply([dict(id=138432,tmdbId=1,title='Wrong'),
                                     dict(id=7,tmdbId=138432,title='Right',year=2024)])
            if url.endswith('/78239'):
                return hidden_reply(dict(id=78239,title='Outside',release_date='1998-01-01'))
            return hidden_reply({},404)
        movies22.side_effect=movie_lookup
        titles22=hidden_titles(a)
        assert titles22['138432']=='Right (2024)' and titles22['78239']=='Outside (1998)'
        assert titles22['644617']=='Movie #644617'
        assert sum(c.args[0]=='http://movies/api/v3/movie' for c in movies22.call_args_list)==1
        hidden22._ENRICH_CACHE.clear()
        movies22.side_effect=http22.Timeout()
        assert hidden_titles(a)['78239']=='Outside (1998)'
        assert a.post('/api/state/snooze',json=dict(kind='radarr_movie',item_id='77',seconds=120,display_title='Saved Film')).status_code==200
        assert hidden_titles(a)['77']=='Saved Film'
    print('Passed Radarr and TMDb ID overlap, catalog reuse, title recovery, timeout and saved movie labels')

    def availability22(mid):
        rows = a.get('/api/state/hidden?enrich=1').get_json()
        return next(r for r in rows['hidden']+rows['snoozed'] if r['item_id']==mid)
    with patch.object(hidden22,'_radarr_base_and_key',return_value=('http://movies','fixture')), \
         patch.object(hidden22,'_sonarr_base_and_key',return_value=('http://sonarr','one')), \
         patch.object(discover,'_tmdb_is_configured',return_value=False), patch('requests.get') as provider:
        provider.return_value=hidden_reply([dict(id=9,tmdbId=78239,title='Outside',year=1998)])
        assert availability22('78239')['availability']=='present'
        provider.return_value=hidden_reply([])
        absent=availability22('78239')
        assert absent['availability']=='missing' and absent['title']=='Outside (1998)' and not absent['link']
        provider.return_value=hidden_reply(dict(id=287,title='Saved show'))
        assert availability22('287')['availability']=='present'
        provider.return_value=hidden_reply({},404)
        assert availability22('287')['availability']=='missing'
        assert availability22('78239')['availability']=='unknown'
        for status in (401,403,429,503,200):
            provider.return_value=hidden_reply({},status)
            assert availability22('287')['availability']=='unknown'
            assert availability22('78239')['availability']=='unknown'
        provider.side_effect=http22.Timeout()
        assert availability22('287')['availability']=='unknown'
        assert availability22('78239')['availability']=='unknown'
        provider.side_effect=None
        provider.return_value=hidden_reply(dict(id=287,title='Saved show'))
        assert availability22('287')['availability']=='present'
    print('Passed hidden library removal, saved names, outage protection and restored items')

    # Hold a real SQLite write lock on a second connection.
    import sqlite3
    from app import routes_watchlist as watch5
    payload5 = dict(media_kind='movie', media_key='tmdb:321', title='Fixture', rating=3)
    def rate5(value):
        return a.post('/api/watchlist/feedback', json=dict(payload5, rating=value))
    assert rate5(3).json['feedback']['rating'] == 3
    blocker5 = sqlite3.connect(os.environ['DB_PATH'])
    try:
        blocker5.execute('BEGIN IMMEDIATE')
        failed5 = rate5(5)
        assert failed5.status_code == 503 and failed5.json == dict(ok=False,error='feedback_busy')
        assert blocker5.execute("SELECT rating FROM user_media_feedback WHERE media_key='tmdb:321' AND user_id=1").fetchone()[0] == 3
    finally:
        blocker5.close()
    assert rate5(5).json['feedback']['rating'] == 5
    assert rate5(None).json['feedback']['rating'] is None
    print('Passed locked rating write, preservation of prior rating, recovery and undo')

    episodes5 = [dict(Type='Episode',SeriesId=sid,SeriesName=sid,DatePlayed=day)
                 for sid,day in [('old','2024-01-01'),('new','2025-02-01'),('new','2025-01-01')]]
    with patch.object(watch5,'_user_setting',return_value='fixture'), \
         patch.object(watch5,'_get_user_id',return_value='viewer'), \
         patch.object(watch5,'_fetch_recently_played',return_value=episodes5), \
         patch.object(watch5,'_seen_display_cap',return_value=1), \
         patch.object(watch5,'_jellyfin_series_tmdb_id',return_value='17') as lookup5:
        def seen5():
            return a.get('/api/watchlist?view=seen&seen_range=all').json['seen']['series']
        rows5 = seen5()
        assert len(rows5)==1 and rows5[0]['media_key']=='tmdb:17' and rows5[0]['episode_count']==2
        lookup5.assert_called_once_with('new')
        lookup5.reset_mock()
        lookup5.return_value=''
        assert seen5()[0]['media_key']=='jellyfin_series:new'
        lookup5.assert_called_once_with('new')
    print('Passed Watched grouping, limit before lookup, one lookup per displayed series and Jellyfin fallback')

    # Discover stores independent copies of provider rows. An empty list is
    # a valid cached page, not a dictionary or a cache miss.
    def discover_setting5(key, value):
        with app.app_context():
            db = get_db()
            db.execute("INSERT OR REPLACE INTO app_settings(key,value) VALUES (?,?)", (key,value))
            db.commit()
    discover_setting5("trakt_client_id", "samehead-old")
    with app.test_request_context('/api/discover/items'):
        statements5 = []
        get_db().set_trace_callback(statements5.append)
        assert discover._trakt_is_configured()
        source5 = ('tmdb_trending','movie',7)
        seed5 = [dict(provider_scores={'tmdb':1})]
        discover._source_cache_set(*source5,payload=seed5)
        seed5[0]['provider_scores']['trakt']=1
        discover._source_cache_get(*source5)[0]['provider_scores'].clear()
        assert discover._source_cache_get(*source5)==[dict(provider_scores={'tmdb':1})]
        discover._source_cache_set('anilist_popular','tv',7,payload=[])
        assert discover._source_cache_get('anilist_popular','tv',7)==[]
        discover._cache_set(*source5,payload={'marker':1})
        assert discover._cache_get(*source5)=={'marker':1}
        assert len(statements5)==1
    discover_setting5('trakt_client_id','samehead-new')
    with app.test_request_context('/api/discover/items'):
        assert discover._cache_get(*source5) is None and discover._source_cache_get(*source5) is None
    print('Passed Discover credential rotation, single settings query, empty pages and independent provider rows')

    discover_setting5('letterboxd_rss_urls','Example | https://letterboxd.com/example/rss/')
    discover_setting5('trakt_client_id','')
    url5='/api/discover/items?source=aggregate&single_page=1&media=movie'
    def film5(label):
        return dict(media_type='movie',tmdb_id=22,title='Film',poster_url='/fixture',source=label,provider_scores={label:1})
    with patch.multiple(discover, _tmdb_is_configured=lambda:True,
            _get_tmdb_trending_cached=lambda **kw:[film5('TMDb')],
            normalize_and_score_items=lambda rows,**kw:rows,
            _should_background_warm_next_page=lambda *args,**kw:False,
            find_in_library_batch=lambda rows:{},find_requested_series_batch=lambda rows:{},
            find_requested_movies_batch=lambda rows:{}), \
         patch.object(discover,'_get_trakt_trending_cached') as trakt5, \
         patch.object(discover,'get_letterboxd_popular_aggregate', side_effect=lambda **kw:[film5('Letterboxd')]) as lb5:
        assert b'value="trakt_trending"' not in a.get('/discover').data
        page5=a.get(url5).json
        assert page5['ok'] and len(page5['items'])==1 and 'Letterboxd' in page5['items'][0]['source'],page5
        assert 'Trakt' not in page5['items'][0]['source']
        trakt5.assert_not_called()
        lb5.assert_called_once()
        discover_setting5('trakt_client_id','test-configured')
        assert b'value="trakt_trending"' in a.get('/discover').data
        trakt5.side_effect=TimeoutError()
        with expected_logs("queuedeck", level="WARNING") as events5:
            page5=a.get(url5).json
        assert any('discover-trakt unavailable' in line for line in events5.output)
        assert page5['ok'] and page5['items'] and page5['unavailable']==['Trakt'],page5
        trakt5.side_effect=None
        trakt5.return_value=[film5('Trakt')]
        page5=a.get(url5).json
        assert 'unavailable' not in page5 and len(page5['items'])==1 and 'Trakt' in page5['items'][0]['source'],page5
        assert trakt5.call_count==2
    print('Passed Discover Letterboxd without Trakt, source visibility, optional outage and recovery')

    from app.clients import letterboxd as feeds5
    with app.test_request_context('/api/discover/items'):
        down5 = []
        with patch.object(feeds5,'_is_safe_letterboxd_rss_url',return_value=True), \
             patch.object(feeds5.requests,'get',side_effect=TimeoutError()):
            with expected_logs("queuedeck", level="WARNING") as events5:
                assert feeds5.get_letterboxd_popular_aggregate(unavailable=down5)==[]
            assert any('letterboxd request failed' in line for line in events5.output)
            assert down5==['Letterboxd']
    with patch.object(discover,'_SOURCE_LIMIT',2),patch.dict(discover._DISCOVER_SOURCE_CACHE,{},clear=True):
        with app.test_request_context('/api/discover/items'):
            for n5 in range(3):
                discover._source_cache_set('tmdb_trending','movie',n5,payload=[n5])
            assert len(discover._DISCOVER_SOURCE_CACHE)==2
            assert discover._source_cache_get('tmdb_trending','movie',0) is None
    print('Passed Letterboxd outage reporting and bounded Discover source cache')

    from app.db import ensure_schema
    legacy5 = sqlite3.connect(':memory:')
    try:
        legacy5.execute("""CREATE TABLE user_direct_recommendations(
            id INTEGER PRIMARY KEY, from_user_id INTEGER, to_user_id INTEGER,
            media_kind TEXT, media_key TEXT, source TEXT, title TEXT, poster_url TEXT,
            note TEXT, created_at TEXT, updated_at TEXT,
            UNIQUE(from_user_id,to_user_id,media_kind,media_key))""")
        legacy5.execute("""INSERT INTO user_direct_recommendations
            (id,from_user_id,to_user_id,media_kind,media_key,title,note)
            VALUES (1,1,2,'movie','tmdb:5','Example','Keep me')""")
        legacy5.commit()
        ensure_schema(legacy5)
        assert legacy5.execute("SELECT title,note,seen FROM user_direct_recommendations").fetchall()==[('Example','Keep me',0)]
        legacy5.execute('UPDATE user_direct_recommendations SET seen=1')
        legacy5.commit()
        ensure_schema(legacy5)
        assert legacy5.execute("SELECT seen FROM user_direct_recommendations").fetchall()==[(1,)]
        assert legacy5.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
    finally:
        legacy5.close()
    print('Passed legacy recommendation upgrade, preserved notes and read status across repeated startup')

    with patch.multiple(watch5, _cfg=lambda key,*args:'fixture' if key.startswith('sonarr') else '',
                        _has_user_connection=lambda *args:True, _user_setting=lambda *args:'fixture',
                        _safe_sonarr_calendar=lambda *args:events22, _get_user_id=lambda *args:'viewer',
                        _seerr_watchlist_payload=lambda: {}), \
         patch.object(watch5,'_fetch_recent_tv_titles',return_value=set()) as titles5, \
         patch.object(watch5,'_fetch_recently_played',return_value=[dict(Type='Movie',Id='one',Name='Example')]) as plays5:
        queue5 = a.get('/api/watchlist?view=queue').json
        assert queue5['ok'] and len(queue5['calendar'])==3 and not queue5['seen']['movies']
        plays5.assert_not_called()
        titles5.assert_not_called()
        combined5 = a.get('/api/watchlist').json
        assert combined5['calendar']==queue5['calendar'] and combined5['seen']['movies'][0]['title']=='Example'
        assert plays5.call_count==1
    print('Passed Watchlist history skip, personal Sonarr lookup skip and combined API compatibility')
