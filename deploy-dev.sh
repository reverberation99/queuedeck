#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
dc=(sudo docker compose -p queuedeck2dev -f compose.yaml)
web=queuedeck2dev-web-1
mount=$(sudo docker inspect "$web" --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}')
[[ $mount == queuedeck2dev_rc4data ]] || { echo 'Unexpected development volume';exit 1; }
old=$(sudo docker inspect "$web" --format '{{.Image}}')
version=$(cat app/VERSION)
"${dc[@]}" config --quiet
umask 077
mkdir -p "$HOME/docker/backups/queuedeck"
dir=$(mktemp -d "$HOME/docker/backups/queuedeck/dev-XXXXXXXX")
echo "Backup: $dir"
rollback="queuedeck-local:rollback-${dir##*/}"
running=$(sudo docker exec "$web" cat /app/app/VERSION)
image_version() {
  sudo docker run --rm --network none --entrypoint cat "$1" /app/app/VERSION
}
# Preserve a named reference before Compose moves the dev tag.
if ! sudo docker tag "$old" "$rollback" 2>/dev/null; then
  echo "Running image ID unavailable. Checking local tag for $running."
  if [[ $(image_version queuedeck-local:dev 2>/dev/null || true) == "$running" ]]; then
    sudo docker tag queuedeck-local:dev "$rollback"
  elif [[ $(git show HEAD:app/VERSION) == "$running" ]]; then
    echo "Rebuilding rollback image from HEAD."
    git archive HEAD Dockerfile app requirements.txt .dockerignore | sudo docker build -t "$rollback" -
  else
    echo "No matching rollback version. Container unchanged."
    exit 1
  fi
fi
[[ $(image_version "$rollback") == "$running" ]] || { echo "Rollback version mismatch"; exit 1; }
echo "Protected $running as $rollback"
printf '%s\n' "$rollback" > "$dir/previous-image"
"${dc[@]}" build web
tests=(compatibility.py security_test.py)
if [[ $version != 2.0.0-rc.1 ]]; then tests+=(regression_test.py); fi
for test in "${tests[@]}"; do
  sudo docker run --rm --network none --user 10001:10001 -i queuedeck-local:dev python - < "$test"
done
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
recover() {
  echo 'Restoring previous development image'
  sudo docker tag "$rollback" queuedeck-local:dev
  "${dc[@]}" up -d --no-build --force-recreate web
  exit 1
}
"${dc[@]}" up -d --no-build --force-recreate web || recover
for try in {1..25};do
  if curl -fsS --max-time 3 http://127.0.0.1:7078/healthz >/dev/null 2>&1 && curl -fsS --max-time 3 http://127.0.0.1:7078/health 2>/dev/null | python3 -c 'import json,sys; j=json.load(sys.stdin);sys.exit(0 if j.get("ok") and j.get("version")==sys.argv[1] else 1)' "$version" 2>/dev/null; then
    echo "Healthy: $version on 7078"
    "${dc[@]}" ps
    exit 0
  fi
  sleep 2
done
recover
