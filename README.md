# <img src="app/static/icons/favicon.svg" width="40" alt=""> QueueDeck

A self-hosted dashboard for Jellyfin, Sonarr, Radarr and Seerr. Pick up the next episode, see what airs tonight, and request a movie from the same screen.

[Docker Hub](https://hub.docker.com/r/reverberation99/queuedeck) · [Stable branch](https://github.com/reverberation99/queuedeck/tree/main) · [Changelog](CHANGELOG.md) · [Report an issue](https://github.com/reverberation99/queuedeck/issues)

> [!IMPORTANT]
> **QueueDeck 2.2.0** · Back up your database, signing key and Compose file before upgrading. Keep your current data mount and signing key. Users upgrading from 2.0 will need to sign in again.

## New in 2.2

- **Shared settings** stay intact when admins save personal preferences. If a release candidate previously cleared Discover credentials or feeds, restore those values from a backup or re-enter them in Admin Settings.

- **Watchlist** lets you switch between a calendar and a list of upcoming airings.
- **Review / Rate** opens directly. Rate a title to move to the next unrated item. You can still recommend the title you just rated.
- **Discover** hides Trakt when no key is configured. Letterboxd works independently.
- **Hidden items** keeps saved names when a movie or show leaves your library. Older entries may still show an ID if no title was saved and the provider can no longer identify it.
- **Preferences** groups personal options together. Admins can manage shared services in **Admin Settings** and individual connections in **Users**.

### Sonarr compatibility

QueueDeck automatically selects the Sonarr calendar API. Keep Sonarr 4 installed or test the Sonarr 5 beta. Sonarr 4 uses API v3. Sonarr 5 uses API v5 for calendar data, with v3 compatibility for other requests. If version detection fails, the calendar uses v3. To override detection, set `QD_SONARR_CALENDAR_API` to `v3` or `v5` in the container environment. Remove the override to restore `auto`.

Watchlist shows each airing’s episode number and title. Dashboard rows flag failed requests and offer **Try again**. Visible dashboards retry within the regular one-minute refresh cycle. Live calendar testing covered Sonarr 4.0.20.3014 and 5.0.0.3250. Active transfers on Sonarr 5 have only been tested with simulated data.

## New in 2.1

**Rewind** turns your Jellyfin playback history into a personal year in review. Browse your most played shows, movies, anime, music and live TV channels. Find your busiest month and biggest binge day, then see your year on one card. Only categories with activity appear.

<table>
<tr><th>Movie rankings</th><th>Year in review</th></tr>
<tr>
<td width="74%" valign="top"><a href="screenshots/rewind-movies.png"><img src="screenshots/rewind-movies.png" width="100%" alt="Rewind ranks five movies by playback time"></a></td>
<td width="26%" valign="top"><a href="screenshots/rewind-mobile.png"><img src="screenshots/rewind-mobile.png" width="100%" alt="Mobile recap with active days, favorite titles and category totals"></a></td>
</tr>
</table>

*Screenshots use fictional viewing history.*

**Latest Unwatched** looks beyond the first 500 unplayed episodes for distinct shows you haven’t started. Adjust the TV and anime limits independently in Preferences. Anime defaults to 10 shows. Hidden or snoozed shows, library size and request timeouts can reduce the count.

### Enable Rewind

Rewind is optional and off by default. It needs the Jellyfin **Playback Reporting** plugin and history recorded by that plugin. QueueDeck reads reports through Jellyfin’s API. No database mount or Jellystat installation is required.

1. In **Admin Settings → User Management**, assign the admin and each viewer their own Jellyfin username on the same server URL. Check the mapping carefully because it determines whose history appears. Set **Anime Path(s)** for separate anime rankings.
2. Go to **Admin Settings → Rewind** and select **Test connection**. The enabling admin’s Jellyfin connection must have permission to query Playback Reporting.
3. Choose the December start and January end dates, then select **Enable and save**. Use **View my Rewind** to preview your own recap.

The default window runs from December 15 through January 31, inclusive, in UTC. January shows the previous year. Admins can preview their own Rewind year-round. Opening or dismissing the mobile banner hides it in that browser for that viewer and year. The sidebar link remains available during the window.

Rewind counts sessions from one second through six hours by their recorded start date. Longer sessions, including long live TV streams, are excluded. Rankings combine matching titles and include resumed playback. Binge days count distinct episodes with at least one five-minute session that day. Results may take ten minutes to refresh.

## Screenshots

<table>
<tr><th>Desktop</th><th>Mobile</th></tr>
<tr>
<td width="76%" valign="top"><a href="screenshots/dashboard.png"><img src="screenshots/dashboard.png" width="100%" alt="QueueDeck Home with the sidebar, featured episode, poster size controls and Continue Watching row"></a></td>
<td width="24%" valign="top"><a href="screenshots/dashboard-mobile.png"><img src="screenshots/dashboard-mobile.png" width="100%" alt="Mobile Home with the same episode, compact navigation and view controls"></a></td>
</tr>
</table>

<details>
<summary><strong>Discover</strong> · Filter by genre, service and media type</summary>

![Discover showing filters and a grid of movie posters with source and rating details](screenshots/discover.png)

</details>

<details>
<summary><strong>Watchlist</strong> · See upcoming episodes and air dates</summary>

![TV watchlist with episode air times and links to Sonarr](screenshots/watchlist.png)

</details>

<details>
<summary><strong>Statistics</strong> · Review watch totals and series progress</summary>

![Personal viewing statistics with TV, anime and movie totals, completed series and queue counts](screenshots/statistics.png)

</details>

<details>
<summary><strong>Now Watching</strong> · Admin view of live Jellyfin sessions</summary>

![One active Jellyfin session with a series poster, episode title, playback status and time remaining](screenshots/now-watching.png)

</details>

## Dashboard features

The dashboard puts your own viewing queue first. On a phone, swipe through poster rows or switch to a list. On a larger screen, adjust the poster size, switch to a grid, or collapse the sidebar to make room.

- **Home** brings together Continue Watching, Next Up, unwatched movies and upcoming episodes. Missing episodes keep their red border even when they have a gold finale badge.
- **Discover** lets you browse movies, TV and anime, hide titles already in your library or requested, and choose how many results to load at a time.
- **Search** suggests titles as you type. Check library availability and send requests through Seerr.
- **Watchlist and Review / Rate** let you save titles for later, recommend something to another user and check notifications.
- **Preferences and statistics** give each account its own dashboard sections, item limits and viewing statistics.

### Admin-only activity

Two sidebar pages replace the activity panels on Home. Both pages and their activity data are restricted to administrators.

| Page | What you can see |
| --- | --- |
| **Now Watching** | Live Jellyfin sessions with viewer names, posters, episode details, progress bars and time remaining. The count turns red when any session is paused. |
| **Downloads** | Sonarr and Radarr transfers, with TV and movie filters. Episode rows that share a download ID count as one transfer. |

The badges disappear when their counts reach zero. The pages stay available. If Jellyfin omits a runtime or a download client provides incomplete progress data, QueueDeck may show an unavailable time or a waiting message.

## Quick start with Docker Compose

For a **fresh install** on Linux AMD64, use Docker Compose v2, OpenSSL and an unused port 7071. The example starts a separate installation on localhost. If you already run QueueDeck, see [Upgrading](#upgrading) first.

The repository's `compose.yaml` expects an existing development volume. Create a separate directory for this example.

```bash
mkdir queuedeck-install && cd queuedeck-install
```

In that new directory, create a private data directory and a persistent session signing key. Run this step once.

```bash
sudo install -d -m 700 -o 10001 -g 10001 data
(umask 077 && set -C && key=$(openssl rand -hex 32) && printf 'SECRET_KEY=%s\n' "$key" > .env)
```

Save the following as `compose.yaml` in that directory or copy [compose.production.yaml](compose.production.yaml) there as `compose.yaml`. Keep it separate from the development checkout.

```yaml
services:
  queuedeck:
    image: reverberation99/queuedeck:2.2.0
    user: "10001:10001"
    restart: unless-stopped
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    ports:
      - "127.0.0.1:7071:7071"
    volumes:
      - ./data:/data
    environment:
      DB_PATH: /data/queuedb.sqlite
      SECRET_KEY: "${SECRET_KEY:?Set SECRET_KEY in .env}"
      SESSION_COOKIE_SECURE: "0"
    command: ["gunicorn", "--no-control-socket", "-w", "1", "-k", "gthread", "--threads", "8", "--timeout", "300", "-b", "0.0.0.0:7071", "app.app:app"]
```

Start QueueDeck and check the running version.

```bash
docker compose up -d --wait
curl -fsS http://127.0.0.1:7071/health
```

Open [first-time setup](http://127.0.0.1:7071/setup) on the Docker host and create the first administrator before allowing other people to connect. On a headless server, use an SSH tunnel from your computer, replacing `user@server` with your SSH destination.

```bash
ssh -L 7071:127.0.0.1:7071 user@server
```

Keep the tunnel open while using the same setup link on your computer. QueueDeck stores its SQLite database under `./data`. Keep that directory and `.env` together when moving the installation. The example requires no Docker socket mount.

## Connect your services

Start with **Users → Connections** for your account. Use service addresses reachable from the QueueDeck container. Inside the container, `localhost` refers to QueueDeck itself.

| Service | What it provides |
| --- | --- |
| Jellyfin | Library and playback information, Continue Watching, Next Up and active sessions |
| Sonarr | Upcoming and missing TV episodes, plus TV download activity |
| Radarr | Movie releases and movie download activity |
| Seerr | Search, library availability and media requests |
| TMDb | Movie and TV metadata, artwork and Discover results |
| Trakt | Additional discovery sources |
| Letterboxd | Curated lists from RSS feeds |

Configure Discover sources in **Admin settings**. Start with a TMDb API key, then add Trakt or Letterboxd feeds if you use them. Create additional accounts under **Users** and review each account's connections.

> [!WARNING]
> Depending on your Seerr API key and permissions, requests made through QueueDeck may be approved automatically. Test a request from a regular QueueDeck account and check its status in Seerr before inviting other users.

### Personal RSS feeds

Open **Preferences → RSS Feeds** and copy the URLs into FreshRSS or another feed reader. Available feeds include Next Up TV, Next Up Anime, Airing Tonight and Latest Unwatched Movies.

Feed URLs contain a personal token. Keep them out of screenshots, logs and public issues. If a URL is exposed, select **Regenerate Feed Token** and update your subscriptions.

If a manual refresh works but new items rarely appear, check the reader's refresh interval for each subscription. For a reader running in another container, use an address it can reach.

## HTTPS and reverse proxies

For Caddy running directly on the same host as Docker, replace the example hostname with your own.

```caddyfile
queuedeck.example.com {
    reverse_proxy 127.0.0.1:7071
    encode zstd gzip
}
```

Once HTTPS works, set `SESSION_COOKIE_SECURE` to `"1"` in Compose, run `docker compose up -d` and sign in through HTTPS. The local HTTP example uses `"0"` for initial setup. Keep authenticated pages, APIs and private feeds out of shared caches.

If the proxy runs elsewhere, the example's loopback port will be unreachable. Use a private address accessible to the proxy and restrict access to that port. Keep signing keys, API credentials, databases and backups out of Git.

## Upgrading

The sample Compose file is for a new installation. Keep your working Compose project, port, signing key and data mount when upgrading. For an existing 2.x installation, change only the image reference. Replacing the container briefly interrupts access.

The sample sets `user: "10001:10001"`. The image itself has no default non-root user. Pulling a new tag alone does not change ownership or apply the example's security settings. If moving from a root-run 1.x installation, test permissions on a private copy of your data first. Remove any obsolete Docker socket mount.

With `SESSION_COOKIE_SECURE=1`, sign in over HTTPS. Direct HTTP on a LAN address may return you to the login page. Personal RSS tokens are independent of the login cookie. Preserve the feed path and token when changing the base address for the same installation.

1. Record the running image and the host directory or volume mounted at `/data`. Keep your current Compose configuration and signing key.
2. Make a consistent SQLite backup using the SQLite backup API, or stop QueueDeck before copying the whole data directory. Verify the backup before proceeding.
3. Test the upgrade with a separate copy of the database on another port. Never run two instances against the same live SQLite file. Test accounts can still change real playback and request data.
4. For the non-root configuration above, UID and GID `10001` need write access to the database **and its directory**. Check this on the copy first, especially when upgrading from a root-run 1.x installation.
5. Check `/health` for the version and `/healthz` for database readiness. Verify sign-in, preferences, integrations and RSS before switching users over. Retain the previous image and backup until you have verified the upgrade.

## Troubleshooting

- **Discover is slow after restart.** Initial requests may wait for external services while caches warm. Letterboxd lists appear after a successful fetch.
- **Load More returns fewer titles than expected.** Filtering and duplicate removal can exhaust the available results. QueueDeck checks up to four source pages per batch.
- **A title appears despite a library filter.** Different providers sometimes identify the same title differently, especially for anime.
- **The activity pages are missing.** Check that you signed in as an administrator.

When reporting a problem, include the version, browser, affected integration and steps to reproduce it. Redact private URLs, tokens, user details and credentials.

## Development

Run `bash release.sh check` from a clean, committed checkout to build the image and run compatibility, security and regression checks locally. The separate `smoke.py` browser suite uses Playwright and Chromium.

QueueDeck is developed with AI assistance for coding, testing and documentation.
