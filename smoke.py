"""Run locally with playwright and Chromium. Uses only a temporary DB."""
import os,tempfile,threading,logging,shutil,secrets
from werkzeug.serving import make_server
from playwright.sync_api import sync_playwright
from urllib.parse import urlsplit, parse_qs
logging.getLogger('werkzeug').setLevel(logging.ERROR)
with tempfile.TemporaryDirectory() as tmp, sync_playwright() as pw:
 os.environ.update(DB_PATH=tmp+'/test.sqlite',SECRET_KEY=secrets.token_hex())
 from app.app import app
 server=make_server("127.0.0.1",0,app,threaded=True)
 threading.Thread(target=server.serve_forever,daemon=True).start()
 url='http://127.0.0.1:'+str(server.server_port)
 browser=pw.chromium.launch(executable_path=os.getenv("CHROMIUM") or shutil.which("chromium"))
 p=browser.new_page(viewport=dict(width=390,height=844),has_touch=True)
 p.set_default_timeout(3500)
 errors=[]
 observed=[]
 def check_response(r):
  path=urlsplit(r.url).path
  if r.status>=500 and (path,r.status)!=('/api/jellyfin/nextup/split',503):
   errors.append((path,r.status))
 p.on("response",check_response)
 p.on("response",lambda r: print(r.status,r.url) if r.status>=400 else None)
 p.on('pageerror',lambda e:errors.append(str(e)))
 p.on('console',lambda m:print(m.text[:130]) if m.type=='error' else None)
 p.goto(url+'/setup')
 for k,v in dict(username='tester',password='TestPassword12',confirm_password='TestPassword12').items():p.fill('#'+k,v)
 p.locator('form button').first.click()
 import sqlite3
 with sqlite3.connect(os.environ["DB_PATH"]) as db: db.execute("INSERT OR REPLACE INTO app_settings(key,value) VALUES ('smoke','1')")
 print(p.url,len(list(app.url_map.iter_rules())))
 for path in ['/','/downloads','/settings','/admin/users','/admin/settings','/hidden','/watchlist','/mobile','/stats','/discover','/admin/users/1/connections']:
  r=p.goto(url+path)
  p.wait_for_timeout(200)
  print(path,r.status,p.evaluate('document.documentElement.scrollWidth'),errors)
  if p.evaluate("document.documentElement.scrollWidth>innerWidth"): print(p.evaluate("[...document.querySelectorAll('body *')].filter(x=>x.getBoundingClientRect().right>innerWidth).slice(0,10).map(x=>x.className)"))
  assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
  assert r.ok and p.locator('#deck').count()
 items=[dict(title='Series '+str(i),poster_url='/static/icons/icon-512.png',item_id=str(i),id=i,status='Pending',type='tv',progress_percent=27) for i in range(1,10)]
 sessions=[dict(user='Viewer',title='Long title '*12,state='Paused',subtitle='Show • S01E06',progress_pct=32,poster_id="testposter",remaining_seconds=3672),dict(user='Viewer 2',title='Movie',state='Playing',progress_pct=49)]
 active_queue=[True]
 def mock(route):
  path=urlsplit(route.request.url).path
  observed.append(path)
  if path=='/img/jellyfin/primary/testposter':
   return route.fulfill(content_type='image/svg+xml',body='<svg xmlns="http://www.w3.org/2000/svg" width="20" height="30"/>')
  if path=='/api/jellyfin/nextup/split':
   return route.fulfill(status=503,json={'ok':False})
  if path=='/settings/api':data=dict(show_sec_rem='0') | dict.fromkeys(['sonarr_url','sonarr_configured_key','jellyfin_url','jellyfin_configured_key','jellyfin_user','seerr_url','seerr_configured_key'],'test')
  elif path=='/api/jellyfin/active-sessions':data=dict(ok=True,items=sessions)
  elif path=='/api/sonarr/missing':
   data=dict(items=[dict(series='Animal Control',title='Coyotes and Chicken Bones',episode_title='Coyotes and Chicken Bones',season_number=5,episode_number=12,finale_type='season',air_date_utc='2026-12-27'),dict(series='Other',episode_number=2,season_number=3)])
  elif path.endswith('/queue-summary'):
   tv='sonarr' in path
   row=dict(kind='tv' if tv else 'movie',series='Animal Control' if tv else 'A Very Long Movie Title With Lots of Words',year=2026,title='24 episodes' if tv else '',display_code='2 seasons',status='downloading',progress=62.5 if tv else None)
   data=dict(items=[row] if active_queue[0] else [],configured=True)
  elif path in ['/api/jellyfin/continue-watching' ,'/api/seerr/my-requests']:data=dict(items=items)
  elif path=='/api/seerr/search':data=dict(results=[dict(title='Series 1',media_type='tv',year=2026,tmdb_id=10)])
  elif path=='/api/discover/items':data=dict(ok=True,items=[dict(i,media_type='tv',tmdb_id=i['id']) for i in items])
  elif path.startswith('/api/'):data=dict(items=[],ok=True)
  else:return route.continue_()
  route.fulfill(json=data)
 p.route('**/*',mock)
 p.goto(url)
 p.wait_for_timeout(600)
 print(p.locator('body').inner_text()[:400],errors)
 p.screenshot(path=tmp+'/home.png')
 if os.getenv('QD_SCREEN'):shutil.copy(tmp+'/home.png',os.getenv('QD_SCREEN'))
 assert not p.locator('#downloadStrip').count()
 final=p.locator('#sec-sonarr .missing.eventFinale')
 assert final.locator('.eventBadge').inner_text()=='Season Finale'
 assert final.evaluate("e=>getComputedStyle(e).borderColor")==p.locator('#sec-sonarr .missing:not(.eventFinale)').evaluate("e=>getComputedStyle(e).borderColor")
 assert '239, 68, 68' in final.evaluate("e=>getComputedStyle(e).borderColor")
 p.click('#steps button:last-child')
 assert 'Series 2' in p.inner_text('#headline')
 p.click('#toggleRail')
 p.wait_for_selector('#rail')
 p.click('#veil',position={'x':330,'y':300})
 for w in [390,1280,320,768]:
  p.set_viewport_size(dict(width=w,height=840))
  for mode in ['grid','list','rows']:
   p.click('[data-layout='+mode+']')
   assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
   assert p.locator('#sec-cw .card').first.is_visible()
   print(w,mode,p.evaluate('document.documentElement.scrollWidth'),p.locator('#sec-cw .card').first.bounding_box())
 p.fill('#findTitle','Ser')
 p.click('#hits button')
 p.wait_for_selector('#qdSeerrSearchModal')
 p.click('#qdCloseSeerrSearch')
 p.click('#deckProfile')
 p.wait_for_selector('#deck form[action="/logout"] button')
 p.keyboard.press("Escape")
 p.click('#bell summary')
 p.click('#markRead')
 assert p.locator('#unread').is_hidden()
 p.keyboard.press("Escape")
 p.locator('#scale').fill('208')
 p.reload()
 p.wait_for_selector('#sec-cw .card')
 assert p.locator('#scale').input_value()=='208'
 assert p.locator('#sec-cw .card').first.bounding_box()['width']==208
 p.set_viewport_size(dict(width=1280,height=800))
 p.click('#toggleRail')
 assert p.locator('#rail').bounding_box()['width']==76
 p.set_viewport_size(dict(width=390,height=844))
 p.goto(url+'/discover')
 p.wait_for_selector('#discoverGrid .discoverItem',timeout=6500)
 p.click("#filterDrawer summary")
 assert p.locator("#discoverSource").is_visible()
 p.click("#filterDrawer summary")
 for mode in ['list','grid']:
  p.click('[data-layout='+mode+']')
  assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
  print('Discover',mode,p.locator('.discoverItem').first.bounding_box())
  if os.getenv('QD_SCREEN'):p.screenshot(path=os.getenv('QD_SCREEN')+mode+'.png')
 # Exercise real Load More clicks with overlaps, an empty filtered page and overflow.
 def pages(route):
  query=parse_qs(urlsplit(route.request.url).query)
  page=int(query['page'][0])
  hidden=query.get('hide_owned_requested')==['1']
  ids={1:range(1,35),2:range(30,38),3:[],4:range(38,62),5:range(62,73)}.get(page,[])
  if hidden: ids=[n+100 for n in ids]
  route.fulfill(json=dict(ok=True,items=[dict(title='Test '+str(n),tmdb_id=n,media_type='movie',year=2025) for n in ids],source_exhausted=page>5))
 def library(route):
  rows=route.request.post_data_json['items']
  route.fulfill(json=dict(ok=True,items={x['key']:dict(in_library=str(x.get('tmdb_id'))=='101') for x in rows}))
 p.route('**/api/discover/items?*',pages)
 p.route('**/api/discover/library-state',library)
 p.evaluate("localStorage.setItem('qd_hide_owned_requested','0')")
 p.reload()
 def check_count(n):
  p.wait_for_function("n => document.querySelectorAll('#discoverGrid [data-discover-key]').length===n",arg=n,timeout=8000)
  ids=p.locator('#discoverGrid [data-discover-key]').evaluate_all("cs=>cs.map(c=>Number(c.dataset.tmdbId))")
  assert len(set(ids))==n
  return set(ids)
 check_count(24)
 p.click('#discoverLoadMoreBtn')
 check_count(48)
 p.click('#discoverLoadMoreBtn')
 assert check_count(72)==set(range(1,73))
 p.locator('#hideOwnedRequestedToggle').evaluate('el=>{el.checked=true;el.dispatchEvent(new Event("change"))}')
 assert min(check_count(24))>=102
 p.click('#discoverLoadMoreBtn')
 check_count(48)
 p.click('#discoverLoadMoreBtn')
 assert check_count(71)==set(range(102,173))
 print('Discover Load More passed both modes, overflow, deduplication and final partial batch')
 p.fill('#findTitle','Ser')
 p.click('#hits button')
 p.wait_for_selector('#qdSeerrSearchModal')
 assert '/api/jellyfin/nextup/split' in observed
 assert '/api/jellyfin/series-remaining' not in observed
 p.goto(url+'/downloads')
 p.wait_for_selector('.transfer')
 assert p.locator('.transfer').count()==2
 assert '62.5%' in p.inner_text('#queueList') and 'Waiting for progress' in p.inner_text('#queueList')
 for width in (320,390,1280):
  p.set_viewport_size(dict(width=width,height=844))
  assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
  if width<901:p.click('#toggleRail')
  assert p.locator('#queueBadge').is_visible() and p.inner_text('#queueBadge')=='2'
  if width<901:p.click('#veil',position={'x':width-12,'y':300})
 p.evaluate("document.body.classList.add('fold')")
 p.wait_for_timeout(350)
 for badge in ['#watchBadge','#queueBadge']:
  assert p.locator(badge).evaluate("b=>{const a=b.closest('a').getBoundingClientRect(),r=b.getBoundingClientRect();return r.width>0 && r.top>=a.top-1 && r.bottom<=a.bottom+1}")
 p.click('[data-kind=tv]')
 assert p.locator('.transfer').count()==1
 p.click('[data-kind=all]')
 if os.getenv("QD_QUEUE_SCREEN"):p.screenshot(path=os.getenv("QD_QUEUE_SCREEN"))
 active_queue[0]=False
 p.click('#queueRefresh')
 p.wait_for_selector('#queueEmpty')
 assert p.locator('#queueBadge').is_hidden() and p.locator('#rail a[href="/downloads"]').is_visible()
 print("Passed missing finale, mobile and collapsed queue badge, filters and empty state")
 p.goto(url+'/now-watching')
 p.wait_for_selector('.session.paused')
 assert p.inner_text('#watchBadge.paused')=='2'
 assert '1h 2 min left' in p.inner_text('.session.paused')
 assert '%' not in p.inner_text('#sessions')
 p.wait_for_function("document.querySelector('.sessionPoster img')?.naturalWidth>0")
 for w in (1280,320,390):
  p.set_viewport_size(dict(width=w,height=844))
  assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
 sessions.pop(0)
 p.click('#watchRefresh')
 p.wait_for_selector('#watchBadge:not(.paused)',state='attached')
 assert p.inner_text('#watchBadge')=='1'
 sessions.clear()
 p.click('#watchRefresh')
 p.wait_for_selector('#watchBadge[hidden]',state='attached')
 assert 'Nobody' in p.inner_text('#watchInfo')
 print('Now Watching passed')
 print('errors',errors)
 assert not errors
 browser.close()
 server.shutdown()
