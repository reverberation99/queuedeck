#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
dc=(sudo docker compose -p queuedeck2dev -f compose.yaml)
web=queuedeck2dev-web-1
mount=$(sudo docker inspect "$web" --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}')
[[ $mount == queuedeck2dev_devdata ]] || { echo 'Unexpected development volume';exit 1; }
old=$(sudo docker inspect "$web" --format '{{.Image}}')
version=$(cat app/VERSION)
"${dc[@]}" config --quiet
"${dc[@]}" build web
for test in compatibility.py security_test.py; do
  sudo docker run --rm --network none -i queuedeck-local:dev python - < "$test"
done
mkdir -p "$HOME/docker/backups/queuedeck"
dir=$(mktemp -d "$HOME/docker/backups/queuedeck/dev-XXXXXXXX")
echo "Backup: $dir"
sudo docker exec -i "$web" python - > "$dir/queuedb.sqlite" <<'PY'
import sqlite3,sys,tempfile,shutil
with tempfile.TemporaryDirectory() as d:
    path=d+'/copy.sqlite'
    src=sqlite3.connect('file:/data/queuedb.sqlite?mode=ro',uri=True)
    dst=sqlite3.connect(path)
    src.backup(dst)
    if dst.execute('pragma integrity_check').fetchone()!=('ok',):raise RuntimeError('Snapshot failed')
    dst.close()
    with open(path,'rb') as f:shutil.copyfileobj(f,sys.stdout.buffer)
PY
test -s "$dir/queuedb.sqlite"
sudo docker tag "$old" "queuedeck-local:rollback-${dir##*/}"
printf '%s\n' "$old" > "$dir/previous-image"
recover() {
  echo 'Restoring previous development image'
  sudo docker tag "$old" queuedeck-local:dev
  "${dc[@]}" up -d --no-build --force-recreate web
  exit 1
}
"${dc[@]}" up -d --no-build web || recover
for try in {1..25};do
  if curl -fsS --max-time 3 http://127.0.0.1:7078/health 2>/dev/null | python3 -c 'import json,sys; j=json.load(sys.stdin);sys.exit(0 if j.get("ok") and j.get("version")==sys.argv[1] else 1)' "$version" 2>/dev/null; then
    echo "Healthy: $version on 7078"
    "${dc[@]}" ps
    exit 0
  fi
  sleep 2
done
recover
