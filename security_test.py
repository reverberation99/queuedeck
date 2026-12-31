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
    c.environ_base['HTTP_ORIGIN']=base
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

    from unittest.mock import patch, Mock
    from app import routes_settings
    import re
    with app.app_context():
        _create_user('operator','temporary-only',True)
        _create_user('reader','temporary-only')
    client = app.test_client()
    data = dict(username="reader",password="temporary-only")
    for headers in ({},{"Origin":"null"},{"Origin":"https://other.invalid"},
                    {"Origin":base,"Sec-Fetch-Site":"cross-site"}):
        assert client.post('/login',base_url=base,data=data,headers=headers).status_code == 403
    html = client.get('/login',base_url=base).text
    token = re.search('name="_form_token" value="([^"]+)"', html)[1]
    assert client.post('/login',base_url=base,data=dict(data,_form_token=token),
                       headers={"Origin":"null"}).status_code == 302
    assert client.get('/logout',base_url=base).status_code == 405
    assert client.post('/logout',base_url=base,data={'_form_token':token}).status_code == 403
    paths = ['/settings/test','/settings/jellyfin/users','/api/discover/clear-cache']
    client.environ_base['HTTP_ORIGIN']=base
    with patch('requests.get') as fetch:
        for path in paths:
            assert client.post(path,base_url=base,json={}).status_code == 403
        fetch.assert_not_called()
    assert client.post('/logout',base_url=base).status_code == 302
    assert client.post('/login',base_url=base,data=dict(data,username='operator')).status_code == 302
    assert client.post(paths[2],base_url=base).status_code == 200
    with patch.object(routes_settings,'get_user_admin_settings',return_value={
            'jellyfin_url':'https://saved.invalid','jellyfin_api_key':'fixture'}), \
         patch.object(routes_settings,'_jellyfin_list_users',return_value=dict(ok=True)) as lookup:
        assert client.post(paths[1],base_url=base,json=dict(jellyfin_url='https://unsaved.invalid')).status_code==200
        lookup.assert_called_once_with('https://saved.invalid','fixture')
    with patch('requests.get',return_value=Mock(status_code=302)) as fetch:
        assert not routes_settings._test_sonarr('https://saved.invalid','fixture')['ok']
        assert fetch.call_count==1 and fetch.call_args.kwargs['allow_redirects'] is False
    with app.test_client() as proxy:
        login=proxy.post('/login',base_url='http://localhost',data=data,headers={'Origin':base})
        assert login.status_code==302
    print('Passed write guard, form token rotation, admin-only actions, saved destinations, redirects and proxy login')
