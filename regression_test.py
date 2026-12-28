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
    for uid, client in enumerate((a, b), 1):
        assert client.post('/login', data=dict(username=('first','second')[uid-1],
                                              password='temporary-only')).status_code == 302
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

    import contextlib
    import io
    import requests
    from app.clients import radarr
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer), patch.object(radarr, '_tmdb_params', return_value={'api_key':'test-marker'}), patch('requests.get') as get:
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
    assert 'test-marker' not in buffer.getvalue()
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
