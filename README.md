# QueueDeck 2.0.0-rc.1

Release candidate built from the supplied 2.0.0-beta.1. Compare with the running source before rollout. This package contains application code and test fixtures only.

## Deployment

Run bash preflight.sh on homedocker to check project names, directories and /data mounts. Verify 7078 belongs to queuedeck2dev and its data volume is queuedeck2dev_devdata. Keep the original dev directory intact for rollback. Use bash deploy-dev.sh from this directory to replace only the 7078 web container. This uses the existing external development volume. Never direct that project to the 7079 database. Validate login, admin, permissions, settings, artwork, RSS and actual integrations. Restoring the previous dev build uses docker compose up -d --build in the original development directory.

The production example retains the existing queuedeck2beta project name to avoid parallel writers. Use only after verifying the project name and backing up the live data directory including .key and SQLite while the beta is stopped. Set QD_DATA to the existing absolute 7079 data directory and QD_IMAGE to the verified image with an explicit version. The example defaults to secure cookies for HTTPS. Test sign-in via Caddy. A new cookie name requires a fresh login. Keep 7079 for FreshRSS. Verify the feed token over the trusted internal route without putting it in shell history or logs. Do not rerun the beta importer. To roll back, stop the candidate and start the saved beta Compose project with its original image and data. Keep an offline backup before switching.

## Publishing

Review the staged branch before committing. Run python compatibility.py and python security_test.py with application dependencies installed. The optional smoke.py needs Playwright and Chromium. Build the image from this source with docker build -t reverberation99/queuedeck:2.0.0-rc.1 . and test the exact image before pushing its versioned tag. Confirm the destination and verify existing latest consumers have compatible data mounts and signing keys before promoting a separately versioned 2.0.0 build. Keep latest unchanged during RC testing.

## Web configuration

Set a Cloudflare cache bypass rule scoped to the exact QueueDeck hostname. Verify the public login and authenticated responses have Cache-Control private, no-store and do not show a cache hit. For a proxied HTTPS origin verify certificate coverage and trust before enabling Full (strict). For Tunnel review the connector's service URL, TLS validation and hostname separately. Keep origin keys outside source, images and build contexts. Check the access policy against FreshRSS before introducing an interactive login challenge.

## Local release workflow

Run bash deploy-dev.sh to check the named volume, build and test the dev image, capture a private SQLite backup and restart only 7078. On failed startup the helper attempts to restore the previous image. It never restores a database automatically.

Inspect git diff --cached and all staged paths before committing. Check for secrets manually, including existing Git history and workflows. Update app/VERSION and CHANGELOG.md in the reviewed commit for each new version. Run ./release.sh check on a clean tree to build from the committed files and run both Python checks inside the image. Use a Docker account with access to the repository.

./release.sh publish-dev requires dev and a prerelease version. It updates GitHub dev and the Docker version and dev tags after confirmation. ./release.sh publish-stable requires main and a stable version. It creates an annotated v-prefixed Git tag, pushes main and the tag together, then pushes the Docker version. Updating latest requires a second confirmation. Git and Docker publication are separate operations. Check both destinations if interrupted. Never reuse a published version.
