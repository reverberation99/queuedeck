# Changelog

## 2.2.0

### Highlights since 2.0

- QueueDeck selects the calendar API automatically for Sonarr 4 and 5. Calendar entries show the correct episode for each airing, including multiple episodes on the same day. Dashboard rows offer a retry when a provider is unavailable.
- Switch between calendar and list views on Watchlist. Review / Rate opens directly and lets you recommend a title after rating it.
- Discover works with Letterboxd independently of Trakt. The source selector hides Trakt when no key is configured. Personal preference saves preserve shared Discover credentials, feeds and ranking settings.
- Hidden items keep saved titles when a provider removes a title. Preferences, Admin Settings and Users separate personal choices from shared settings and individual connections.
- Enable Rewind for personal year-end recaps with Jellyfin Playback Reporting. Rewind starts disabled on new installations.
- QueueDeck checks account and role changes during active sessions, checks write requests and validates redirect destinations.

### Upgrading

Back up your SQLite database, signing key and Compose configuration. Keep the existing data mount and signing key when changing the image to `reverberation99/queuedeck:2.2.0`. Users upgrading from 2.0 will need to sign in again.

If an earlier release candidate cleared shared Discover settings, verify TMDb and Letterboxd in Admin Settings. This release prevents future resets. Previously cleared values must be re-entered or recovered from a backup.

Live calendar checks covered Sonarr 4.0.20.3014 and 5.0.0.3250. Active transfers on Sonarr 5 were tested with simulated data.

## 2.2.0-rc.6

- Preserve omitted settings on partial saves. Allow admins to clear a selected field explicitly. Add regression coverage for personal and shared settings.

## 2.2.0-rc.5

- Check write requests and rotate form tokens. Restrict administrative actions and validate redirect destinations.
- Preserve the previous rating if a save fails. Keep recommendation notes and read status across database upgrades.
- Group watched episodes by series before looking up artwork. Skip history and Sonarr requests when the selected view does not need them.
- Refresh Discover results when credentials change. Limit the source cache and keep available rows visible during an optional provider outage.

### Upgrade testing

An offline rehearsal used a copy of a 2.2.0-rc.3 database. Two RC5 startups preserved every original row and value. SQLite integrity checks passed before and after testing. Back up your own database, signing key and Compose configuration before upgrading.

## 2.2.0-rc.4

- Open Review / Rate directly and keep the most recently rated title available to recommend as you move through unrated items.
- Switch between calendar and list views for upcoming airings.
- Hide Trakt in Discover when no key is configured. Keep Letterboxd available independently.

## 2.2.0-rc.3

- Reorganize Preferences, Admin Settings, Users and Connections around common tasks.
- Distinguish items removed from a library from temporary provider outages.

## 2.2.0-rc.2

- Save hidden Sonarr and Radarr titles per user. Recover missing movie names from TMDb when possible.

## 2.2.0-rc.1

- Detect Sonarr 4 and 5 for calendar requests. Request series metadata directly and isolate cached metadata by connection.
- Improve grouped download progress, missing episode handling and finale badges. Avoid premiere badges for specials.
- Keep the next episode on each Watchlist card and show the correct episode for each calendar date.
- Show provider errors and retry controls on desktop and mobile dashboards. Allow fresh installations and Sonarr-only accounts to open Home.
- Preserve watch-and-delete TV suggestions in Next Up.

Back up SQLite and the signing key before upgrading. Test with a separate database. Sonarr 5 remains experimental.

## 2.1.0-rc.1

### Rewind

- Admins can enable personal year-end recaps with Jellyfin Playback Reporting. Each viewer sees their assigned account’s playback history.
- Browse top titles, biggest binge day, busiest month and category totals. Empty categories stay hidden. A seasonal sidebar link and dismissible mobile banner open the recap.

### Dashboard and accounts

- Latest Unwatched now looks past the first 500 episodes to fill TV and anime rows. Mobile uses the same anime selection as desktop.
- Prism replaces the previous icon. Mobile search ignores stale responses and displays provider text safely.
- QueueDeck checks account status, roles and password changes on signed-in requests. Existing users should expect to sign in again once.

### Testing the candidate

Back up SQLite and your signing key. Use a separate copy of your data for testing. Keep the stable instance and its data separate. Rewind starts disabled on new installations.

## 2.0.0

QueueDeck 2.0 brings a responsive dashboard, a collapsible sidebar and separate admin activity pages to Jellyfin, Sonarr, Radarr and Seerr users.

### Highlights

- Browse poster rows, grids and lists on desktop and mobile. Adjust poster sizes, search as you type and follow recommendations through notifications.
- Filter Discover results, load more titles with fewer duplicates and keep the red missing indicator on finale cards.
- Open **Downloads** to see grouped transfers and progress, or **Now Watching** for Jellyfin posters, paused sessions and remaining time. Both pages are admin-only.
- Keep integration keys out of the personal settings response. Improve provider error handling, poster timeout recovery and Discover caching.

### Installation and upgrades

Use `reverberation99/queuedeck:2.0.0` for a pinned deployment. The published build targets Linux AMD64. Follow the [installation guide](https://github.com/reverberation99/queuedeck/blob/v2.0.0/README.md#quick-start-with-docker-compose).

Back up SQLite and preserve your signing key before upgrading. Keep your existing data mount, port and proxy settings. The example Compose file uses UID/GID 10001 and binds to localhost. Check write access on a copy before changing users. Existing Compose files retain their own runtime settings. The Docker socket is unnecessary.

Use HTTPS for browser sign-in when secure cookies are enabled. Keep personal RSS URLs private. Verify Seerr approval behavior with a regular account.

## 2.0.0-rc.1

- Mobile dashboard, responsive navigation, search suggestions and notifications.
- Keep provider keys server-side in /settings/api and disable response caching.

## v1.4.5 - 2026-05-04

**Series Premier Bug Fix**

- #Fixed Issue where Series Premier being marked as Series Finale

## v1.4.4 - 2026-04-30

**Added Premier and Finale Badges**

- #Premier and Finale Badges added to Upcoming Missing section

## v1.4.3 - 2026-04-13

**Fixed seen page not loading ratings on first load**

- #fixed issue with lazy load not loading ratings on seen page on first load

## v1.4.2 - 2026-03-31

**Watchlist Bug Fixes**

- #Fixed load times on watchlist

## v1.4.1 - 2026-03-31

**Bug Fixes For watchlist**

- Removed Community Ratings from Seen

## v1.4 - 2026-03-27

**Added a Community Rating system for Seen**

- Now users can review tv and movies they've seen and share them with other users

## v1.3.1 - 2026-03-26

**Bug Fixes for 1.3**

- Fixed Posters for Seen
- Fixed non-sonarr and radarr users watch history
- Fixed auto load issue with dashboard
- Added automatic recommendation table creation for upgrades
- Unified user dropdown menu across all major pages
- Improved watchlist help tooltip for mixed data-source behavior

## v1.3.0 - 2026-03-26

**Recommendations and personalized watchlist**

- Added direct user recommendations
- Added Recommended to You tab
- Added dashboard recommendation banner
- Added Jellyfin-based TV fallback for users without Sonarr
- Added Seerr-based movie fallback for users without Radarr
- Unified user dropdown menu across pages
