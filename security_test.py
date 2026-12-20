import tempfile,os,secrets
with tempfile.TemporaryDirectory() as tmp:
    os.environ.update(DB_PATH=tmp+'/test.sqlite',SECRET_KEY=secrets.token_hex(),SESSION_COOKIE_SECURE='1')
    from app.app import app
    from app.blueprints.auth import _create_user
    from app.db import get_db
    with app.app_context():
        user=_create_user('viewer','temporary-only')
        db=get_db()
        for name in ('jellyfin','radarr','sonarr','seerr'):
            db.execute("INSERT INTO user_admin_settings (user_id,key,value) VALUES (?,?,?)",(user['id'],name+'_api_key','test-marker'))
        db.commit()
    c=app.test_client()
    base='https://localhost'
    login=c.post('/login',base_url=base,data=dict(username='viewer',password='temporary-only'))
    assert all(k in login.headers['Set-Cookie'] for k in ['Secure','HttpOnly','SameSite=Lax'])
    for path in ['/','/settings/api','/health','/static/v2/deck.css','/404-test']:
        r=c.get(path,base_url=base)
        assert 'no-store' in r.headers['Cache-Control']
        if path=='/settings/api':
            assert b'test-marker' not in r.data and all(r.json[n+'_configured_key'] for n in ['jellyfin','radarr','sonarr','seerr'])
    print('Cookie, cache policy and integration key checks passed')
