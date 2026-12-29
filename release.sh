#!/usr/bin/env bash
# Build and test a committed version. Publishing is always explicit.
set -euo pipefail
cd "$(dirname "$0")"
action=${1:-check}
repo=reverberation99/queuedeck
branch=$(git branch --show-current)
version=$(cat app/VERSION)
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[a-z]+\.[0-9]+)?$ ]] || { echo 'Unexpected version';exit 1; }
[[ -z $(git status --porcelain) ]] || { echo 'Review and commit your changes before releasing.';exit 1; }
[[ $(git remote get-url --push origin) == https://github.com/reverberation99/queuedeck.git ]] || exit 1
case "$action" in
check) ;;
publish-dev) [[ $branch == dev && $version == *-* ]] || exit 1 ;;
publish-stable) [[ $branch == main && $version != *-* ]] || exit 1 ;;
*) echo 'Use check, publish-dev or publish-stable';exit 1;;
esac
rev=$(git rev-parse HEAD)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git archive HEAD |tar xf - -C "$tmp"
cd "$tmp"
if find . -type f |grep -Ei '/(data/|backups/|\.env|\.key|\.devkey)|\.(sqlite|db|pem|key|bak)(\.|$)';then exit 1;fi
if grep -rIlE -- '-----BEGIN .*PRIVATE KEY-----|gh[pousr]_[[:alnum:]]{30,}|cfut_[[:alnum:]_-]{32,}' app;then echo 'Possible credential';exit 1;fi
docker build --label "org.opencontainers.image.revision=$rev" -t "$repo:$version" .
for test in compatibility.py security_test.py regression_test.py;do docker run --rm --network none --user 10001:10001 -i "$repo:$version" python - < "$test";done
cd - >/dev/null
[[ $action != check ]] || { echo 'Local build and checks passed. Nothing pushed.';exit 0; }
[[ $(git rev-parse HEAD) == "$rev" ]] || exit 1
echo "Publish $rev to GitHub $branch and Docker Hub $repo:$version?"
read -r -p "Type $action to confirm: " confirm
[[ $confirm == "$action" ]] || exit 1
if [[ $action == publish-dev ]];then
  git push origin "$rev:refs/heads/dev"
  git branch --set-upstream-to=origin/dev dev
  docker push "$repo:$version"
  docker tag "$repo:$version" "$repo:dev"
  docker push "$repo:dev"
else
  git tag -a "v$version" "$rev" -m "QueueDeck $version"
  git push --atomic origin "$rev:refs/heads/main" "refs/tags/v$version"
  docker push "$repo:$version"
  read -r -p 'Type latest to also update latest: ' promote
  if [[ $promote == latest ]];then docker tag "$repo:$version" "$repo:latest";docker push "$repo:latest";fi
fi
