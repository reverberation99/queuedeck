#!/usr/bin/env bash
set -eu
for port in 7071 7078 7079; do
  printf '\nPort %s\n' "$port"
  curl -fsS --max-time 5 "http://127.0.0.1:$port/health" || true
  echo
  for id in $(sudo docker ps -q --filter "publish=$port"); do
    sudo docker inspect --format '{{.Name}} image={{.Config.Image}} project={{index .Config.Labels "com.docker.compose.project"}} directory={{index .Config.Labels "com.docker.compose.project.working_dir"}} {{range .Mounts}}{{if eq .Destination "/data"}}data={{.Source}} volume={{.Name}}{{end}}{{end}}' "$id"
  done
done
for folder in "$HOME/docker/queuedeck" "$HOME/docker/queuedeck-dev" "$HOME/docker/queuedeck-2-dev" "$HOME/docker/queuedeck2"; do
  if [ -d "$folder/.git" ]; then
    echo "$folder"
    git -C "$folder" status --short --branch |head -15
    git -C "$folder" remote
  fi
done
