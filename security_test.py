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

    def update_account(**fields):
        with app.app_context():
            db = get_db()
            for field, value in fields.items():
                assert field in ('is_active','is_admin','password_hash')
                db.execute(f'UPDATE users SET {field}=? WHERE id=?',(value,user['id']))
            db.commit()

    def sign_in():
        response = c.post('/login',base_url=base,data=dict(username='viewer',password='temporary-only'))
        assert response.status_code == 302
        assert c.get('/settings/api',base_url=base).status_code == 200

    update_account(is_active=0)
    assert c.get('/settings/api',base_url=base).status_code == 302
    update_account(is_active=1,is_admin=1)
    sign_in()
    assert c.get('/admin/rewind',base_url=base).status_code == 200
    update_account(is_admin=0)
    assert c.get('/admin/rewind',base_url=base).status_code == 302
    sign_in()
    from werkzeug.security import generate_password_hash
    update_account(password_hash=generate_password_hash(secrets.token_hex()))
    assert c.get('/settings/api',base_url=base).status_code == 302
    print('Passed disabled account, role change and password reset session checks')
