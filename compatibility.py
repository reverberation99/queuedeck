"""Run with an optional extracted v1.4.5 project path to compare against it."""
from pathlib import Path
import os, sys, sqlite3, tempfile, secrets, subprocess, json
with tempfile.TemporaryDirectory() as folder:
    os.environ.update(DB_PATH=folder+'/test.sqlite',SECRET_KEY=secrets.token_hex())
    from app.app import app
    def routes():
        return sorted([r.rule,sorted(r.methods),r.endpoint] for r in app.url_map.iter_rules())
    if len(sys.argv)>1:
        script = """
from app.app import app
from app.blueprints.auth import _create_user
import json
with app.app_context():
    _create_user("sender","test123456",True)
    _create_user("viewer","test123456")
c=app.test_client()
assert c.post('/login',data=dict(username='viewer',password='test123456')).status_code==302
assert c.post('/settings/api',json=dict(limit_continue_watching=17)).json['ok']
print(json.dumps(sorted([r.rule,sorted(r.methods),r.endpoint] for r in app.url_map.iter_rules())))
"""
        old=json.loads(subprocess.check_output([sys.executable,'-c',script],cwd=Path(sys.argv[1])))
        assert old==[r for r in routes() if r[0] not in ("/downloads","/now-watching")]
        assert len(routes()) == len(old)+2
        print(len(old),'existing routes match plus Downloads and Now Watching')
    else:
        from app.blueprints.auth import _create_user
        with app.app_context():
            _create_user("sender","test123456",True)
            _create_user("viewer","test123456")
    a,b=app.test_client(),app.test_client()
    for browser in (a,b):
        browser.environ_base["HTTP_ORIGIN"]="http://localhost"
    assert a.get('/').status_code==302
    for c,user in [(a,'sender'),(b,'viewer')]:
        assert c.post('/login',data=dict(username=user,password='test123456')).status_code==302
        assert c.get('/settings/api').is_json
    assert b.get('/admin/settings').status_code in (302,403)
    assert b'/admin/users' not in b.get('/').data
    if len(sys.argv)>1:assert int(b.get('/settings/api').json['limit_continue_watching'])==17
    assert a.post('/api/watchlist/recommend/direct',json=dict(media_kind='movie',media_key='tmdb:12',title='Test movie',to_username='viewer')).json['ok']
    path='/api/watchlist/notifications'
    assert b.get(path).json['count']==1 and a.get(path).json['count']==0
    assert b.post(path+'/mark-seen',json={}).json['ok']
    assert b.get(path).json['count']==0
    assert b.post('/logout').status_code==302 and b.get('/').status_code==302
    with sqlite3.connect(os.environ['DB_PATH']) as db:
        assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
    print('Passed authentication, admin restriction, recommendations, mark seen, logout and integrity checks')
