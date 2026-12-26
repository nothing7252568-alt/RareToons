## Unreleased — poster and Pentagon playback fixes

- Pentagon seek requests are now proxied (real 206 + Content-Range) instead of
  relying on redirect Range preservation; initial opens still redirect fast.
- Pentagon probe now requires the server to honor byte ranges (206), so only
  seek-capable servers are selected.
- Proxy responses send `Vary: Range` to defeat hosting cache mis-hits.

- Poster URLs are no longer rewritten to the current site host, so posters
  load from their original image hosts instead of redirecting.
- Pentagon streams now redirect with HTTP 302, matching HubCloud, for more
  reliable seeking in players.
- Pentagon direct-URL cache clearing also clears in-flight waiters, avoiding
  long stalls after a failed resolve.

## Unreleased — faster Multi Audio open and expired-URL healing

- Pentagon Multi Audio rows now warm their resolved direct URL in the
  background (prefetch), so playback opens faster.
- Expired direct-URL negative caches and failed-link retry windows are
  shorter, so dead links are re-probed and healed sooner instead of
  staying expired.
- Healing timeouts on playback are shorter (2s) while healing continues
  in the background, so expired links are replaced without long waits.

## Unreleased — fix Multi Audio playback stalls

- Multi Audio / Dual Audio cards now use the addon proxy routes (`/hc/`,
  `/dlb/`, `/mf/`, new `/pg/`) instead of redirecting the player straight to
  slow CDN hosts. HubCloud keeps its warmed prefix, so playback starts faster.
- Addon proxy streams reconnect at the next byte when an upstream host stalls
  or drops the connection, instead of ending playback after a few seconds.

## Unreleased — fix Pentagon seeking restarting at 0 seconds

- Pentagon streams (both `/go/pg/` and the legacy `/pg/` route) now
  redirect to the signed CDN URL with HTTP 307, which preserves the
  player's Range header on the redirect. Seeks no longer restart from
  byte 0.
- The BeamUp nginx cache in front of the addon can answer repeated range
  requests for a cached proxy URL with the full 200 body; redirecting
  avoids that path.
- Pentagon direct-URL cache now lasts 30 minutes (signed URLs are valid
  for about 2 hours).

## Unreleased — Multi Audio cards use fast direct routes

- Multi Audio / Dual Audio cards for HubCloud, Pentagon, DLBeta and
  MediaFire now use the same fast direct-first routes (`/go/hc/`,
  `/go/pg/`, `/go/dlb/`, `/go/mf/`) as normal rows. The addon proxy
  stays as the fallback.

## Unreleased — Pentagon download server order: Pentagon first

- Pentagon direct links now try Pentagon first, then Magnum (`gofile`),
  then PixelDrain, then Phantom (`buzzheavier`). Telegram and VikingFile
  are still skipped.

## Unreleased — add Pentagon streams (4 download servers)

- Hub pages now index `animetoonhindi.com/pentagon/?url=...` links as a new
  `pg` (Pentagon) provider; ZIP/batch “ZIP – PENTA” links are skipped.
- Pentagon links resolve through only four servers in this order: PixelDrain,
  Pentagon, Magnum (`gofile`), Phantom (`buzzheavier`). Telegram and VikingFile
  are never used. A dead/HTML server is skipped and the next one is tried.
- Added `/go/pg/<token>.mkv`: it probes and 302s to the working direct file,
  with the addon proxy as fallback. Parser version is now 10.
- Pentagon rate-limit healing: API calls are paced, HTTP 429 / "Too many
  download requests" answers wait and retry instead of marking the link dead,
  and rate-limited failures are not negative-cached.
- Live-link healing and the 30-minute link healer now cover `pg` links; a
  failed `/go/pg` play re-reads the hub page and retries the fresh Pentagon
  link. Auto-refresh writes new Pentagon streams for new/changed hubs.

## Unreleased — fix wrong Rurouni Kenshin S1 mapping

- The old `/hindi/rurouni-kenshin-season-1...` alias now redirects to the
  Frieren page. Refresh now always fetches the canonical root-level permalink,
  including during full link-heal crawls, so the alias cannot replace a show
  with another title again.
- Repaired `episodes_index.jsonl` with the 24 real Rurouni Kenshin Season 1
  episodes and fixed the wrong seed/state title mapping. Season 1 now appears
  in the catalog with its poster and streams.

## Unreleased — prevent host 502 on slow/dead streams

- Fixed `/go/dlb` (and `/hc`, `/mf`) requests closing the connection with no
  response, which hosts show as a Cloudflare/Beamup `502 Host Error`. Provider
  fetch errors (including `curl_cffi` connection/TLS resets) are now caught,
  and the HTTP handler always replies with JSON instead of crashing its thread.
- Added bounded budgets for direct resolution, proxy fallback and live-link
  healing (`GO_TOTAL_BUDGET=20`, `GO_FALLBACK_BUDGET=12`,
  `HC_RESOLVE_BUDGET=18`, `HC_SERVE_BUDGET=15`). A dead/expired link now fails
  fast with the app's own JSON error instead of waiting past the host proxy
  timeout.
- Added a short negative cache for failed provider resolutions and closed
  provider sessions after each resolve to prevent resource leaks.

## Unreleased — title and season mapping fixes

- `remake` editions map to the clean external title. `Dragon Ball Super:
  Beerus` now finds the site's `Dragon Ball Super: Beerus (REMAKE)` rows, and
  `Doraemon Nobita's Little Star Wars` maps to the remake-labelled movie.
- Series requests whose external title is only the base show name (for example
  `Dragon Ball Super` season 1..5) now map to the matching site saga/season
  bucket. The original run is preferred over a remake edition.
- Title matching now handles possessive/apostrophe spacing (`Dexter's` vs
  `Dexters`), joined spellings (`Aoashi` vs `Ao Ashi`, `KochiKame`), plural
  differences, and long official subtitles. Season ranking considers
  season-split keys before shortening the list, fixing external seasons for
  Pokemon (`Season 18`, etc.), JoJo arcs, Bleach TYBW and Beyblade.
- Added explicit aliases for localized official titles that spelling rules
  cannot infer (Ben 10 Classic, Beyblade sagas, Digimon Fusion, Ejen Ali,
  Agent Ali, Ghost Stories, Trigun Stampede, Shin-chan/Doraemon movies and
  Detective Conan / Case Closed).
- Existing catalog keys and IDs are unchanged, so saved Stremio cards keep
  resolving.

## Unreleased — all-provider links and 30-minute healing

- Index refresh now keeps and writes rows for every stream provider
  (`mq`, `hc`, `dlb`, `mg`, `mf`). Earlier it kept only `mq`/`hc`, so rows
  that only had DLBeta, Mega or MediaFire links disappeared after a refresh.
- Next-episode prefetch now also pre-verifies HubCloud, DLBeta and MediaFire
  direct `/go` links, not only candidate URLs.
- Added a background link healer (`LINK_HEAL_ENABLED`, default on) that
  re-crawls all stored hub pages every 30 minutes (`LINK_HEAL_INTERVAL=1800`,
  6 workers). The same cycle discovers newly published hubs, refreshes
  posters, and replaces changed or expired provider links in
  `episodes_index.jsonl`; the runtime index is reloaded and stream caches are
  cleared, so listings and playback use the fresh links automatically.
- The regular 8-minute auto-refresh still adds new hubs, new rows for every
  provider, and new posters continuously.
- `/health` now reports `link_heal` state, progress and the last result.

## Unreleased — MovieLinkBD-style direct stream cards

- HubCloud, DLBeta and MediaFire cards use a stable `/go/<route>/<token>.mkv`
  play URL in the MovieLinkBD card format (`notWebReady: true`, `isBingeable`,
  `bingeGroup`, `proxyHeaders` with the browser User-Agent, `filename`).
- On each play `/go/` resolves and 206-verifies a fresh signed CDN URL and
  returns a `302` redirect to it, so a cached Stremio card never holds an
  expired direct URL. Cached URLs older than `DIRECT_URL_MAX_AGE` (120 s) are
  re-probed.
- If the direct URL is not verified (expired link, connection reset, or
  `GO_BUDGET` expiry), `/go/` immediately falls back to the existing addon
  proxy stream (`/hc`, `/dlb`, `/mf`), without another direct resolve retry.
  That proxy path refreshes candidates and heals dead zippers while streaming.
- Mega stays on `/mg` because its files are AES-CTR encrypted and need the
  addon to decrypt them on the fly; its card carries the same `isBingeable`,
  `bingeGroup` and `filename` fields.
- MultiQuality (`mq`) cards, routes and ordering are unchanged.

## Unreleased — add HubCloud direct-file streams

- Index HubCloud (`hc`) zipper links from hub pages next to WatchMultQuality
  (`mq`). The parser classifies `HubCloud` labels and store pages as `hc` and
  keeps ZIP/download/WatchNow links excluded.
- List a HubCloud stream card after the MultiQuality card with the same naming
  style (`Hindi – [HubCloud]`) and ordering (MultiQuality first, HubCloud next).
- Serve HubCloud files through `/hc/{token}.mkv`: resolve the zipper step pages
  and HubCloud download page, then proxy the direct R2/media file same-origin
  with CORS, byte-range seeking and the correct video Content-Type.
- Parse all HubCloud download-page server options: FSL/R2 direct URL, the
  real PixelServer pixeldrain id (set by inline JS, not the dead placeholder
  link), and Watch Online (play4u wrapper decoded to its direct file URL).
- Remove the MultiQuality HLS fallback from `/hc`; HubCloud stays a direct
  file stream.
- Register HubCloud links with live-link healing and keep them through index
  refresh.
- Populate `episodes_index.jsonl` from all 2,049 hub pages: 14,476 rows now
  carry a HubCloud link across 654 hubs (index grows from 32,137 to 40,151
  rows).

## Unreleased — remove WatchNow streams completely

- Delete the WatchNow stream provider from the project instead of disabling it.
  The parser drops WatchNow links and WatchNow store pages, and the crawler,
  index refresh, live-link healing, and addon no longer read or write `wn`.
- Remove the WatchNow-only player code from addon.py: StreamBeta source
  resolution, `/watch` and `/proxy` routes, media warm-up, server-shape hints,
  and the `WATCHNOW_*` / `NATIVE_PROXY_STREAMS` settings.
- Clean episodes_index.jsonl: strip the `wn` field from every row and remove
  rows that had only a WatchNow link (43,741 -> 32,137 rows). Clear
  live_links.json alias cache.
- Update regression tests to check that WatchNow links and rows are ignored.

## Unreleased — fix WatchNow seeking restarting at the beginning

- Route WatchNow streams through the same-origin byte-range proxy by default so
  seek requests are handled by the add-on instead of relying on the CDN's Range
  support; `NATIVE_PROXY_STREAMS=0` remains an opt-out to direct `/watch` mode.
- When a direct CDN ignores a non-zero Range request and no worker-wrapped URL
  is available, keep the response and synthesize a correct `206` byte slice
  rather than discarding it and retrying from the start.
- Add regression tests for the default WatchNow proxy route and ignored-Range
  CDN behavior.

## Unreleased — Cinemeta matches subbed season hubs

- Treat `Subbed` / `Subbed Episodes` as release labels rather than part of the
  series title, allowing a Cinemeta base title such as `Tokyo Revengers` to
  resolve indexed Seasons 2–4 and preserve strict same-series season matching.
- Add offline coverage for Tokyo Revengers Seasons 2, 3, and 4 through the
  Cinemeta title format.

## Unreleased — restore verified WatchNow playback by default

- Return WatchNow cards to the repairable `/watch` route, which probes sources,
  fails over to a working server, and refreshes signed links before redirecting.
  This addresses playback errors observed with direct signed-URL cards.
- Keep `WATCHNOW_FAST_DIRECT=1` as an explicit speed opt-in; it is now disabled
  by default. `NATIVE_PROXY_STREAMS=1` remains the seek-compatible proxy option.
- Add regression coverage that fresh WatchNow cards use `/watch` by default.

## Unreleased — keep WatchNow direct-only by default

- List every WatchNow stream as a fast `/watch` redirect and remove the
  additional Range Proxy cards. `NATIVE_PROXY_STREAMS=1` remains an explicit
  slower operator override; direct playback may fail on sources without Range.

## Unreleased — scope Range Proxy alternatives to reported titles

- Keep the slower byte-range proxy option only on Jujutsu Kaisen 0 and
  Fullmetal Alchemist: Brotherhood Season 1 WatchNow rows; all other rows stay
  on the faster direct `/watch` card without a duplicate.

## Unreleased — keep WatchNow fast and offer a seek-compatible alternative

- Restore `/watch` as the default WatchNow card so normal playback avoids the
  extra proxy hop and add-on bandwidth.
- Expose a clearly labeled `/proxy` Range Proxy alternative for Nuvio and other
  players that need seek support; `NATIVE_PROXY_STREAMS=1` makes it primary.

## Unreleased — default WatchNow to seek-compatible proxy playback

- Route WatchNow cards through `/proxy` by default so players such as Nuvio get
  byte-range seeking, including when an upstream ignores Range requests.
- Keep `NATIVE_PROXY_STREAMS=0` as an opt-out for deployments that prefer direct
  `/watch` redirects and lower add-on bandwidth use.

## Unreleased — repair stale WatchNow playback links

- When playback probes reject every embedded WatchNow URL, fetch the current
  page-issued CSRF token and request fresh `player_sources` from StreamBeta's
  `ajax_repair` endpoint. This adds no work to stream listing.
- Route every WatchNow card through `/watch`, including cards with fresh
  listing metadata, so a direct signed CDN URL cannot bypass this playback
  verification and repair path.
- If a signed Flashzipper worker's unwrapped Google CDN URL is dead, probe the
  original worker URL before falling back. Do not cache a dead, unverified URL.

## Unreleased — fail over dead WatchNow playback sources

- Probe available media sources in parallel when a lazy `/watch` card is opened
  and redirect to a source that responds, instead of blindly selecting the
  first (possibly expired or unavailable) signed link. `PLAYBACK_VERIFY=0`
  remains available to disable the extra playback-time check.

## Unreleased — correct WatchNow dub labels and card ordering

- Ignore WatchNow/Flashzipper provider metadata when choosing a dub studio, and
  preserve the source's audio labels such as “Tamil DUB”. Treat language-plus-
  DUB labels as audio, not studio names, so they remain visible without changing
  the intended studio/language order.

## Unreleased — restore WatchNow sources from current StreamBeta pages

- Decode the provider's current `playerSourcesB64` page config; its former
  CSRF-less player API POST now returns 403, leaving WatchNow playback with
  only a link back to the zipper page.
- Use the current AnimetoonHindi origin as the zipper/player-page Referer and
  add regressions for the new config payload and end-to-end resolver path.

## Unreleased — enforce current zipper host during migration backfill

- Accept only current `animetoonhindi.com/zipper` links when crawling or parsing
  hubs and store pages; retain legacy-host validation only for older external
  deployment snapshots during rollout.
- Preserve the actual provider player-page Referer when requesting the Argon
  HLS signature; the old zipper Referer produced a master URL that the CDN
  rejected. Bump the parser version to 6 and progressively requeue every stale
  stored hub across the bounded refresh cycles.
- Rebuild the catalog from 2,284 stored hubs: 43,840 episode rows and 50,419
  MQ/WN links now point to `animetoonhindi.com`. Where source pages could not be
  fetched or had no fresh rows, migrate only the old host while preserving the
  opaque token, path, and query. Sample MQ and WN tokens redirect to their
  expected player pages on the current host.
- Keep the existing MQ and WN playback/resolution flow unchanged.
- Accept the current host in WatchNow `/watch`, `/proxy`, and HLS-prefetch paths;
  route StreamBeta requests and their `Origin` header to the provider host.
- Remove retired-host defaults and probes from runtime Referer fallbacks and
  diagnostics; normal API calls use the current provider origin.
- Add regression coverage for fresh MQ/WatchNow link parsing, MQ Referers, and
  host validation, WatchNow API origins, and crawler discovery.

## Unreleased — restore MQ/WatchNow playback defaults from 090a514

- Restore the 2-second WatchNow listing budget, the baseline resolver Referers,
  and configured-public-URL-first stream link generation.
- Add regression tests for the baseline public-base selection; all unrelated
  catalog, parser, index, and deployment behavior remains unchanged.

## Unreleased — faster bounded catalog refresh

- Raise the default `INDEX_REFRESH_MAX_HUBS` from 8 to 32 and configure the
  same Render setting, keeping the existing 8-minute refresh/cache interval.

## Unreleased — Naruto Season 18 episode numbering

- Parse headings such as `Episode 01 (373) – ...` so season-local episode
  numbers are not collapsed into episode 1.
- Bump the hub parser version and requeue stale-parser pages found in the
  bounded WordPress scan, so the live index receives the corrected episode IDs.
- The live Naruto Shippuden Season 18 page now parses to 21 distinct episodes.

## Unreleased — RareAnimes .foo migration

- Make `www.rareanimes.foo` the canonical source host and keep old RareAnimes
  domains as aliases for persisted hub and poster URLs.
- Accept `.foo` WordPress post links and featured-image URLs during refresh, and
  recognize `.foo` pages when discovering linked hubs.
- Use the current site as the HTTP referer for stream healing and HLS resolution.
- Bump the addon version to 2.34.1; add offline regression tests for migration.

## Unreleased — prevent BeamUp from buffering or caching MQ HLS responses

- MQ media playlists now register segment order and asynchronously prefetch the
  next two segments after playback starts. A bounded 64 MiB / 10-minute cache
  serves warmed segments locally; oversized or incomplete segments are skipped.
- Byte-range prefetch is accepted only when the CDN returns HTTP 206 for the
  exact requested slice. If it ignores Range, the warm request is closed without
  reading the full combined video. `MQ_PREFETCH=0` disables read-ahead.
- MQ proxy streaming now forwards 64 KiB chunks instead of 256 KiB chunks to
  reduce the delay before the player receives data.
- Restored Chrome TLS impersonation for `curl_cffi` MQ requests. A module-level
  assignment had reset the impersonation options, causing CDN requests to lose
  the browser fingerprint and potentially fail with 403 responses.
- The plain `requests` fallback still uses no impersonation options when
  `curl_cffi` is unavailable.
- BeamUp's generated Nginx config enables `proxy_buffering` and a 2-hour cache
  for addon responses. MQ HLS manifests and segments now send
  `X-Accel-Buffering: no` and `X-Accel-Expires: 0`, which disables those
  behaviors for the HLS chain while leaving other hosting providers unchanged.
- Applied to cached and freshly fetched playlists, buffered segments, byte-range
  segment responses, and the direct first-segment streaming path.
- Verified Python syntax and tested the response headers locally; live playback
  still needs a BeamUp deployment to compare first-byte timing end to end.

## v2.34.0 — dedicated Doraemon & Shin-chan movie catalog

- Added a separate catalog for the 60 Doraemon and Shin-chan movie entries
  supplied by the user. It uses the existing catalog records, posters and
  stream rows rather than duplicating source URLs.
- Fixed title-key collisions that merged *Nobita’s Dinosaur* with *Nobita’s
  New Dinosaur*, and *Stand by Me Doraemon* with its sequel.
- Verified that all 60 selected keys have indexed movie rows and poster
  mappings in the repository snapshot.

## Unreleased — every store page is followed (provider probe), posters filled

Follow-up to the store-page work below: the store host also keeps player
links on pages whose HUB link is labeled `Hindi – Download` / `Tamil –
Download` (and inside pages whose title names no player at all). Those were
still skipped, so movies such as *Doraemon Movie 31* and series such as
*Chip n Dales Rescue Rangers* stayed missing.

- A store link is opened unless its label names a file host or ZIP batch
  (`HubCloud`, `Mega`, `DLBeta`, `WatchBeta`, `zip`); those answer 200 with a
  download page instead of a player.
- Every streaming link on a store page is classified on its own: the label
  (`WatchMultiQuality` -> `mq`, `WatchNow` -> `wn`), else the page title, else
  one redirect probe of the page's first player link. The probe decides
  between `/multiquality/` (`mq`), `/streambeta/` (`wn`) and "no player" (page
  dropped). A page that cannot be classified is never guessed.
- Single-file store pages (movies, `Part 1`/`Part 2`) carry no episode number
  in the label; their streaming links are numbered in order, skipping numbers
  the same page already names.
- Site utility posts (`/dead-link-report/`, policies) are skipped so they
  cannot become a catalog card (it had produced a "Dead Link Report Season 1"
  entry with 12 bogus rows).
- `posters.json` is filled from the WordPress featured image of every post:
  **2,031 entries** (+616). Catalog artwork coverage: 1,214 of 1,215 season
  cards and 614 of 614 movies; `_poster_match` now falls back to the show's
  poster for the extra seasons of a multi-season post ("Season 1-6").
- Index rebuilt from every one of the 462 store-linked posts with the final
  parser: **33,027 rows / 1,843 hub posts / 1,351 catalog shows / 1,215 season
  cards / 614 movies** (25,360 MultiQuality + 12,147 WatchNow rows). 453 of the
  462 hubs now produce rows; the remaining 9 link only `Mega`/`HubCloud`
  pages whose player link answers 200 with a download page (no stream), which
  is why they stay out.
- Verified against the running addon: catalog cards with posters for the
  reported titles, `/stream` cards for repaired series and movies, and
  playback through `/hls` (master + variant + segment 206) and `/proxy`
  (206).

## Unreleased — shows that keep their episodes on store pages are indexed

Some hub posts carry no player link of their own: they only link out to the
site's "Linker" pages (`store.animetoonhindi.com/archives/<id>`), one per
provider/language/season range, and THOSE pages hold the
`codedew.com/zipper` links. The parser only looked for links inside the hub
page, so those hubs parsed to **zero rows**: no catalog card, no streams, no
healing. The two store URLs in the report belong to such hubs
(`/archives/3608` = Ninja Hattori Returns S1 MultiQuality,
`/archives/20267497` = Boruto 93-127 WatchNow).

- `parse_hubs.parse_html(html, hub, title, season, fetch=...)` now follows the
  hub's store pages when a `fetch(url) -> html|None` callable is passed
  (`parse_hubs.store_pages` / `parse_store_html` / `store_rows`). It reads the
  provider from the link label (`WatchMultiQuality` -> `mq`, `WatchNow` ->
  `wn`) and **skips** `HubCloud` / ZIP / download pages, which are per-episode
  downloads, not streams. At most 12 store pages are read per hub.
- Episode numbers come from the store-page label (`S01E01`, `Episode 01`,
  `E93 [RareToonsIndia].mp4 [92.08 MB]`), the language from the label prefix
  (`[Tamil] – Luckyman S01E01`), the page title, then the hub title.
- `refresh_index` passes the crawler's fetcher, so newly published hubs of this
  shape are indexed automatically; the addon's live link healing uses the same
  path (`_live_parse_rows`), so a dead link of one of these shows re-reads the
  store page instead of giving up.
- Index rebuilt from these pages: **420 hubs / 14,083 episode rows** added in
  the first pass (catalog hubs 1,395 -> 1,815; rows 18.8k -> 32.9k).
  Verification: 14 of 14 sampled repaired shows return a card, MultiQuality
  `/hls` master+variant+segment and WatchNow `/proxy` 206 both play, including
  `/archives/3608` and `/archives/20267497`, plus the download-labeled store
  pages above.
- Two lookup bugs surfaced by these titles and fixed:
  * A season card id (`raretoons:<key>__season_N`) was fuzzy-matched as a
    substring, so `boruto_naruto_next_generations_subbed` became **`naruto`**
    and served another show's streams. The season suffix is stripped and keys
    match exactly (longest token-boundary match as fallback); the resolver now
    returns the catalog key instead of a display title that normalizes to a
    different key (e.g. `... Crunchyroll`, `... Jio Cinema` posts).
  * A Season 1 request never looked at the season-0 bucket, where hubs without
    any season number are stored (they are published as a Season 1 card), so
    it fell through to the next candidate show. `gather_episodes` now falls
    back to `(key, 0)` for season 1, same key only.

## Unreleased — TMDB limited to logos / backdrops / text, default key built in

- TMDB is no longer used for posters anywhere (catalog, search, meta, legacy
  `/assets/poster/...` route). Posters come from `posters.json` / Cinemeta /
  the RareToons fallback image. Poster URLs from `image.tmdb.org` that were
  stored in an older `tmdb_cache.json` are ignored.
- Episode thumbnails are no longer fetched from TMDB either.
- TMDB is still used for title logos, backdrops and text metadata.
- The TMDB key now defaults to the built-in `DEFAULT_TMDB_KEY`; `TMDB_API_KEY`
  / `TMDB_KEY` env vars and `/{key}/` or `?tmdbApiKey=` still override it.

## Unreleased — the first click is served from the warm-up

The listing no longer just resolves links in the background: it now opens the
actual playback chain while it waits, so the click that follows pays almost
nothing. Measured on a cold cache, click 2.5 s after the cards appear
(same machine, five fresh titles):

| Start path | before | after |
|---|---|---|
| WatchMultQuality (`/hls/...m3u8`) master + variant | 2.2-3.4 s each | **0.00-0.02 s** (cache hit) |
| WatchMultQuality total to first video byte | 4.0-5.7 s | **1.3-1.5 s** typical, 3.5-4.5 s worst |
| WatchNow (`/proxy/...`) first click | 1.8-10.2 s | **1.1-2.3 s** typical |

- **The MultiQuality warm-up starts with the listing**, not after it. The
  master and every variant playlist are fetched inside the listing's own
  budget, so the player reads them from memory.
- **The warm-up and the player share one fetch.** When the player asks for a
  playlist the background warm-up is already fetching, it waits for that
  fetch (`HLS_JOIN_BUDGET`, 4 s) instead of paying for a second upstream
  round trip.
- **The top WatchNow file is opened during the listing and kept open.** Only
  the headers are read while warming - that is where the 1.5-3 s wait was -
  so the click is served straight from the already-open connection and the
  synthesised `206`/`Content-Range` path is unchanged. Idle entries are
  dropped after `MEDIA_WARM_TTL` (60 s, max `MEDIA_WARM_MAX` = 6 live);
  `MEDIA_WARM=0` turns the whole thing off.
- Warm-up fan-out raised to 4 HLS / 3 media workers so several episodes
  requested in a row (Stremio pre-fetches) do not queue behind each other.
- A link that has to be HEALED from the website is still the slow case
  (~5-10 s the first time): the page fetch cannot start before the stored
  link is known dead. The healed link is remembered (`live_links.json`), so
  it only ever happens once per expired link.

## v2.33.0 — fast start: 2 s listings, ~1.5 s HLS, ~2.5 s native proxy

Measured on a cold cache against the live site (same episode, same machine):
`/stream` 2.0 s, `/hls/<token>.m3u8` 1.6 s cold / 3 ms warm, `/proxy/<token>`
0.3-2.6 s. Previously the HLS start took 7-35 s and the proxy start 16 s.

Re-verified side by side against the v2.31 build (`RareToons-main-fixed7`)
on 21 Oct 2026, same machine, same episodes:

| Path | v2.31 (`fixed7`) | this build |
|---|---|---|
| `/stream` listing (10 titles) | 2.0 s | 2.0 s (0.13 s when warm) |
| `/hls/<token>.m3u8` start | 11.7 s | 0.7-0.9 s cold / ~4 ms warm |
| `/proxy/<token>` first 32 KB | 9.0 s | 2.5-3.1 s cold / 1.9-2.5 s warm |

The stream list itself is unchanged: every tested title returns the exact
same cards (and therefore the same servers) as v2.31 - Attack on Titan S1
E1-E4, One Piece S22E1, Naruto Shippuden S15E1, FMA Brotherhood S1E1,
Kamen Rider Gavv S1E2, Jujutsu Kaisen 0, Tangled, The Bad Guys 2. On the
`/proxy` cards the remaining time is upstream: the CDN takes ~2.0-2.4 s to
answer its first byte from this network, and the addon adds ~0.2-0.5 s.

- **Codedew resolves are ~3x faster.** The zipper is read with a redirect-only
  GET (no full streambeta page download), the player URL is cached for an
  hour, and the POST API is called ONCE (the old code POSTed twice on every
  resolve). Player HTML is fetched only when the API answers nothing, and
  MultiQuality/argon pages return immediately instead of being downloaded
  again.
- **`/hls` resolves the MultiQuality chain directly.** The old path resolved
  codedew first (1-4 s) only to find no direct sources, then scraped the MQ
  player. It now resolves the HLS master first and caches it.
- **The stream listing warms the top HLS cards.** The first two `/hls` cards
  of a listing get their master + variants fetched in the background, so the
  click is a cache read (3 ms in the measurement above) instead of a fresh
  upstream chain.
- **`/proxy` no longer probes before streaming.** The upstream GET is the
  probe; the other servers are tried in order. This removes up to 8 s of
  duplicate work per playback start. Signed URLs are re-resolved once when
  every candidate refuses.
- **flashzipper first-byte.** For the initial (offset 0) request the CDN URL
  wrapped in the worker's signed payload is used directly, with a synthesised
  `206`/`Content-Range` for the player. The worker adds ~2 s per first byte;
  non-zero seek ranges still use the worker (the CDN ignores Range).
  `PREFER_DIRECT_CDN=0` disables this.
- **Chrome-impersonated sessions are pooled and use DNS-over-HTTPS.**
  libcurl's resolver could stall for 10+ s (observed as a 30-60 s HLS start);
  DoH resolves in <1 s. `CURL_DOH_URL=""` disables it, and a failed DoH
  request falls back to the system resolver for 10 minutes.
- **HLS fetches are bounded.** A dead CDN now degrades in seconds: the whole
  referer/impersonation ladder shares an `HLS_FETCH_BUDGET` (8 s), and the
  heal retry is skipped once the request is already slow.
- **Catalog reloads are 3.5x faster.** Title/language/hub normalization is
  memoized, so the 8-minute refresh rebuilds the 19k-row index in ~1.3 s
  instead of ~4.6 s (it used to freeze `/stream` while holding the GIL).
- The `/stream` executor no longer waits for over-budget resolvers
  (`shutdown(wait=False)`), and duplicate-numbering rows share the request
  deadline instead of spending a full budget per variant.
- `/watch` probes use a 6 s timeout (the old 8 s curl-first probe could stall
  on every direct-file server); direct probes are plain `requests` only.
- The manifest version now comes from `ADDON_VERSION` (was hardcoded 2.30.0).

## v2.32.0 — dead stream links heal themselves from the website

- A stored player link can expire ("No file found"). When a link resolves to
  nothing, the addon now re-reads that episode's hub page on the website with
  the normal hub parser, picks the same show / season / episode / language /
  dub, and plays its CURRENT link. The new `live_links.py` does the matching;
  `dead -> fresh` is remembered (`live_links.json`, persisted like the other
  state files) so listings, `/hls/…` and `/watch/…` use the working link from
  then on, including after a restart and for tokens an app cached earlier.
- Works for every series and movie: all 23k indexed links can find their page
  (freshest hub first, up to `LIVE_MAX_HUBS`).
- One page fetch heals every episode of that page (`LIVE_HUB_TTL`, 10 min), a
  failing site is not hammered (`LIVE_FAIL_TTL`, 5 min), working links never
  touch the website. `LIVE_LINK_REFRESH=0` disables it.
- Fixed a dead `/hls/` master answering `502` and then ALSO writing the browser
  fallback `302` on the same connection: the master route now fails silently
  so it can heal the link (or degrade cleanly).
- If the site's current page offers only the Uncut link, it is used for a dead
  cut link (and vice-versa) rather than playing nothing.

## v2.31.1 — stale duplicate hub rows no longer shadow fresh stream links

- Fixed wrong/dead `/hls/<token>.m3u8` (and WatchNow) links, e.g. Black Clover
  Season 1 Episodes 1-10. The site moved hubs from `/hindi/<slug>/` to
  `/<slug>/`; refreshes kept the old rows, and because the runtime uses the
  first row per episode/language the oldest (expired) player link became the
  primary stream.
- New `hub_dedupe.py`: ranks copies of the same post (root-level permalink >
  legacy `/hindi/` permalink > `comment-page` / `?replytocom` copies) and keeps
  only the freshest copy of each episode/language. Episodes that exist only on
  an older copy are kept. In-page duplicate blocks still reach variant election.
- `load_index()` applies it at startup, so previously persisted or seeded
  indexes are healed without a re-crawl.
- `refresh_index.retained_index_rows()` now also drops older copies of a post
  that was just re-crawled (only when the re-crawl produced replacement rows).
- Cleaned the bundled index: 24,894 -> 19,267 rows (5,628 stale duplicates
  removed; all 18,689 episode/language entries preserved). Pinned the confirmed
  MultiQuality link for Black Clover S1 E10.
- "Hindi Uncut" is now kept as its own language label instead of being merged
  into plain "Hindi" (only "Censored" is folded away), so both releases are
  listed. Black Clover S1 E10 lists the confirmed cut link and the Uncut link.
- Stale-copy matching is now sturdier: slugs ignore punctuation / encoded
  brackets (e.g. old `%e3%80%90oshi-no-ko%e3%80%91...` vs new `oshi-no-ko-...`),
  copies are matched per show + season + episode + language (as the addon
  groups them), slug-less `?p=<id>` junk hubs lose to any real hub, and fresh
  dub-labelled rows supersede old unlabeled rows. Two different posts of equal
  freshness are never dropped against each other. Final bundled index:
  18,784 rows (no show/season/episode/language entry lost).
- Added offline regression tests (`tests/test_stale_hub_rows.py`).

## v2.31.0 — durable catalog refresh storage

- Added optional S3-compatible persistence for refreshed episode links, poster
  mappings, refresh checkpoints, and stream hints, restoring them before the
  in-memory catalog loads.
- The first configured startup seeds an empty bucket from the packaged data;
  refresh checkpoints and updated snapshots are uploaded as they change.
- Documented ephemeral container storage, Fly autostop behavior, and the
  required environment variables. Local-only installs retain their previous
  behavior.
- Refreshed the bundled index from 200 changed/new hub pages with no crawl
  failures: 24,894 episode rows, 1,415 poster mappings (124 refreshed), and a
  `2026-10-17 12:34:24 UTC` refresh baseline.

## v2.30.0 — Cinemeta IMDb support and catalog poster refresh

- Stremio requests using IMDb IDs (`tt...`) now resolve metadata through
  Cinemeta when TMDB is not configured, allowing streams to match cards from
  Stremio's standard catalogs without requiring a TMDB key.
- WordPress refreshes now collect featured-image URLs and atomically merge them
  into `posters.json`, retaining existing poster mappings when the source has
  no replacement.
- The background refresh runs once on startup, then repeats on the configured
  interval (8 minutes by default); it avoids overlapping long-running scans.
- Removed partial TMDB-key previews from the addon's public status and manifest.
- Added offline regression tests for Cinemeta IMDb resolution, poster refresh,
  catalog reloads, and refresh cadence.

## v2.28.0 — searchable season-level catalogs

- Series catalog results are now split into one card per indexed season, with
  local fuzzy matching so misspelled title searches can still return every
  matching season.
- Catalog names and episode titles come from refreshed source-site index rows;
  `posters.json` supplies poster URLs only. The scheduled refresh reparses
  changed pages and replaces their episode rows before reloading the catalog.
- Updated the full crawler's accepted host to `www.rareanimes.mov` so `.mov`
  links discovered by the crawler are not filtered as off-site.
- Season metadata contains only that season's episodes, labeled
  `Episode 01 – Title`. Stream resolution and the existing stream data files
  are unchanged.
- Added offline regression coverage for fuzzy season search, season-specific
  metadata, episode labels, and poster mapping.

## v2.27.0 — scheduled discovery and refresh diagnostics

- Auto-refresh now scans a configurable WordPress REST window (10 pages / 1,000
  posts by default), alongside RSS, home, and current/previous month archives.
- New hubs are discovered automatically; unchanged RSS entries no longer cause
  every-interval recrawls. A generated-index timestamp baseline prevents a
  one-time full-catalog recrawl when existing pages lack WordPress timestamps.
- `/health` reports refresh enabled/running state, last result and timestamps,
  plus any recent failure. Runtime indexes reload after every completed scan.
- Movie and series catalog labels remain separate when their normalized keys
  overlap.
- Added offline regression tests for deeper REST pagination, baseline target
  selection, and movie/series title collisions.

## v2.26.1 — REST-backed auto-refresh

- Auto-refresh now uses WordPress's public posts API ordered by modification
  time to discover new hubs and re-crawl changed existing hubs.
- RSS request failures and non-200 responses no longer abort discovery; the
  REST API, home page, and dynamically selected current/previous month
  archives remain available as sources.
- Persists each crawled hub's `modified_gmt` timestamp, avoiding repeat
  crawls when the WordPress page has not changed.
- Added regression checks for RSS failure fallback and timestamp-based target
  selection.

## v2.26.0 — Hindi provider priority

- Version bumped to `2.26.0`.
- Stream ordering now prioritizes Hindi WatchMultiQuality, followed by Hindi
  WatchNow, before other supported language/provider combinations.
- WatchNow cards now show their upstream server labels (`Server V1`, `Server
  V2`, etc.) and single-variant rows skip redundant pre-resolution for faster
  stream listing.

## v1.15.0 — WatchNow server cards

- Added `[WatchNow]` parsing to `parse_hubs.py` and `crawler.py`.
- Runtime rows now retain both `mq` and `wn` provider zippers and merge them
  across duplicate episode/language rows.
- WatchNow direct servers are emitted as native `/proxy` cards with lazy
  resolution, cached server shapes, playback verification, failover and
  next-episode prefetch.
- `refresh_index.py` keeps both providers during boot and periodic refresh;
  HubCloud, DLBeta, downloads and browser-only WatchNow fallbacks remain
  excluded.

## v1.13.0 - anti-sleep keep-alive

- New `/health` endpoint (aliases `/healthz`, `/ping`; GET and HEAD, `no-store`):
  independent of TMDB, the resolver and the session pool.
- New daemon thread pings the addon's own **public** URL every 240 s so free
  hosts (Render free web services, 15 min idle limit) never spin it down.
  Public URL = `PUBLIC_URL` / `RARE_PUBLIC_URL` / Render's automatic
  `RENDER_EXTERNAL_URL` / first public Host header (in that order).
- Pings use a standalone `requests.get` (not the resolver session pool) and are
  verified to have reached this addon; failures are logged once and never raise.
  Ping requests are kept out of the access log.
- `KEEPALIVE=0` disables it, `KEEPALIVE_INTERVAL` tunes it (clamped 60-600).
- No change to `/stream`, `/watch`, `/proxy`, `/hls`, catalogs or the resolver.

## v1.12.0 — Nuvio MultiQuality playback and source labels

- MultiQuality in-app HLS is enabled by default, so Nuvio TV and Nuvio Mobile
  receive a playable `/hls/*.m3u8` stream instead of an external browser card.
- Fixed HLS segment responses that omitted `Content-Length`: headers are now
  always terminated before streaming the body, removing the TV buffering
  spinner on chunked/fMP4/TS CDN responses.
- Stream names and descriptions now include the audio language, studio/provider,
  and resolved server label where the upstream exposes them.
- `MQ_INAPP_HLS=0` remains available as an explicit browser-fallback override.

## v1.9.5 — plain source server labels

- Stream names now use simple source labels such as
  `AnimeTimes – [WatchMultQuality]`, `Zee Cafe – [StreamBeta]`, `Tamil –
  [StreamBeta]`, and `Telugu – [StreamBeta]`.
- Removed the decorative emoji/card prefixes and the automatic `AUTO` quality
  label from the displayed server names.
- MultiQuality is shown as a browser-player fallback even when StreamBeta
  servers are also available.

## v1.9.4 — periodic index refresh

- The addon now refreshes the RareToons feed immediately at startup and every
  30 minutes afterward by default.
- Added `INDEX_REFRESH_INTERVAL` and `INDEX_REFRESH_FEED_PAGES` environment
  controls; `INDEX_AUTO_REFRESH=0` still disables the feature.
- Catalog files are atomically swapped after a successful refresh, preventing
  partial JSON/JSONL files from being served after an interrupted crawl.

## v1.9.0 — zero media bytes through the addon

- **Web+Cast `/proxy` cards removed by default** (`EXPOSE_PROXY_STREAMS` now
  defaults to False): the Server v1/v2/v3 cards already play via `/watch`
  302 -> CDN direct (verified: plain client gets 206 with no Referer).
- **In-app MultiQuality HLS off by default** (new `MQ_INAPP_HLS`, default
  False): the juicy.codes CDN IP-locks its signed segment/master URLs to the
  resolving IP, so the `/hls` chain could only ever be proxied through the
  addon = full video bandwidth on every MQ playback. Even a Chrome-impersonated
  fetch from another IP gets 403, so no direct-segment rewrite is possible.
- MQ-only episodes (no Server v1/v2/v3) now fall back to the site's browser
  player card instead of a proxied stream.
- Routes `/proxy` and `/hls` remain available for manual use; no card points
  at them anymore. Result: the addon serves JSON/302s only — free-plan safe.

# RareToons Addon v1.9.3 Changes

## Summary
Cut the **MultiQuality (HLS) start latency** on desktop players: the visible
symptom was "click MultiQuality -> a long loading spinner before playback
starts, almost every time" on Stremio Desktop (Windows), while Android was
fine. Measured cold start through the addon was ~6s of sequential upstream
round trips before the first segment; it is now ~1.2s warm (0.0s on replays
and seeks), and a dead master degrades to the site's browser player instead
of a dead 502.

## Why desktop was slow
Every playback start paid, one after another:
1. resolve (cached warm from the listing prefetch - fine),
2. a **probe round trip** on the HLS master that the very next step
   repeated anyway,
3. the **master fetch itself**,
4. **3 variant-playlist fetches** - desktop players (libmpv/ffmpeg) fetch
   EVERY variant playlist before starting, mobile players fetch one,
   which is why Android barely noticed.

## What changed (addon.py)
1. **`/hls` no longer probes the master** - `playback_target(...,
   verify_hls=False)`: the route fetches (and thereby validates) the master
   itself, so the pre-probe was a wasted round trip on every start. `/watch`
   still verifies exactly as before, and unverified picks are never cached,
   so `/watch` never trusts them.
2. **Dead master degrades instead of 502** - if the master fetch fails
   entirely (expired upstream signatures), the route 302s to the site's
   browser player, the same last resort `/watch` uses.
3. **Rewritten playlists are cached 5 minutes** (bounded at 64 entries):
   VOD playlists are static text, and players refetch master + variants at
   every start/seek/reconnect - those now serve from memory (0ms). Segments
   and keys are never cached.
4. **The master warms its variants in the background**: right after serving
   the master, a daemon thread pre-fetches + rewrites + caches each variant
   playlist (Chrome-impersonated fetch with the plain-session referer
   fallback), so the player's own variant requests are instant.
5. `_fetch_hls_child()` helper shared by the warmer: impersonated first
   (the juicy CDN fingerprints TLS), then plain requests with the player
   referers - the same ladder the request handler uses.

## Verified live (Windows-desktop simulation via ffmpeg/libmpv)
- master 0.45s + variants 0.00/0.00/0.77s = **1.22s start** (was ~6.1s cold)
- master replay 0.00s; 60s decode at 11-13x, seek to 12:00 and 24:00 clean
- `/watch` 302, `/proxy` 206 byte-range, movie listing - all unchanged
- Tests: `test_episode_election.py` 39/39 (new T13/T14), `test_403_fix.py`
  108/108.

# RareToons Addon v1.9.2 Changes

## Summary
Fixed the **missing-episode leak**: clicking an episode the site does not have
(e.g. Black Clover E52 - the site only carries S1 E1-E51) listed **other
episodes' streams** (E1..E12, capped by MAX_ROWS) under that episode. The
listing must simply be empty when the episode does not exist.

## Root cause
`gather_episodes()` kept the pre-filter rows when the requested episode had no
exact match in the bucket (`if exact: rows = exact` falls through to the whole
season on a miss). Stremio requests such episodes whenever the meta grid comes
from Cinemeta/TMDB (their grid has more episodes than the site).

## What changed (addon.py)
- Strict episode match: when `episode` is requested, the bucket is filtered to
  that episode **even when empty** - the candidate loop then looks in the next
  show candidate, and if nobody has it, `/stream` returns an empty list.
- Whole-season requests (`episode=None`) and specials (season 0) unchanged.

## Tests
- `test_episode_election.py` T12: Black Clover S1E52 -> 0 rows; S1E51 -> exactly
  episode 51; whole-season request unchanged; specials unchanged. 30/30.
- `test_403_fix.py`: 108/108 still green.

# RareToons Addon v1.9.1 Changes

## Summary
Fixed the **wrong-episode bug**: on some shows, clicking an episode listed (and
sometimes played) a *different season's* video under the right label - e.g.
SWAT Kats S1E1's MultiQuality entry actually streamed **S02E01**, and pages
with two numbering schemes could list another season's files as S1 episodes.

## Root cause
Hub pages occasionally carry **two numbering schemes** for the same
(season, episode): an old block whose "Episode 4" video is really a *season 2*
file, plus a re-upload ("NEw!") with the correct season/episode files.
`parse_hubs.py` trusts the page text, so both land in the same S1 bucket, and
the addon's row merge kept **the first row's sb and the first row that had an
mq** - which on conflicting pages mixes the two schemes (verified against
ground truth: the public pixeldrain file names behind the mirrors, e.g.
`SWAT Kats ... S02E01 [RareToonsIndia].mkv` served as S1E1's MultiQuality).

## What changed (addon.py)
1. **Variants kept per (episode, lang)** - `_merge_rows()` (was the closure
   `merge()` inside `load_index()`) now records every distinct
   `(sb, mq, ep_title)` source-row on the merged row (`variants`), and
   `gather_episodes()` carries them through. 570 rows across the index are
   affected; all other rows behave exactly as before.
2. **Episode-content election at listing time** - new
   `_elect_episode_variant()` (used by `resolve_one()`): when a row has 2+
   StreamBeta variants, each candidate's resolved mirrors are checked against
   the *public pixeldrain file name* (`_pd_file_id()` / `_pd_file_name()`,
   cached for a month). The **first variant whose file is really the requested
   season+episode** is elected; its `sb`, its `mq` and its title are served.
3. **MultiQuality is never borrowed across numbering schemes** - the MQ entry
   now comes from the elected (or another verified) variant of the SAME
   episode. On a conflicting row that cannot be verified, the merged mq is
   suppressed (a missing MQ entry is better than a different episode's video)
   and the candidates are prefetched so the next listing elects correctly.
4. **Conservative by construction** - a lone variant is never resolved or
   verified (zero added latency for normal shows, MQ untouched), and a file
   whose numbers merely *disagree* (e.g. absolute numbering "S01E220" for
   season 2 episode 20) is never rejected - only an exact match can win.
   Conflicting rows get +1.8s of extra resolve grace so a cold listing can
   still elect.

## Tests
- `test_episode_election.py` (new): 26 tests - election, MQ attribution,
  absolute-numbering safety, single-variant zero-overhead, variant merge,
  prefetch warmup, pixeldrain id parsing.
- `test_403_fix.py`: 108/108 still green.

## Verified live
- SWAT Kats S1E1 (cold + warm): wrong MultiQuality entry gone; entries come
  from the verified `S01E01 [RareToonsIndia].mkv` variant; `/watch` serves the
  same variant's mirrors.
- Attack on Titan S1E1 (normal show): 10 streams incl. MultiQuality -
  completely unchanged.

# RareToons Addon v1.8.0 Changes

## Summary
MultiQuality streams are listed **again, as real in-app HLS streams** that play
in Stremio (desktop / web / Chromecast / Android / TV) instead of falling back
to a browser tab. The HLS child URIs now keep their container extension, and
segment Content-Type is inferred from it, so players pick the right demuxer.

## Why MultiQuality did not play in Stremio

1. **v1.7 only emitted `MultiQuality` as a browser-tab external link** — Stremio
   never received an actual `.m3u8`/HLS URL, so on Android/TV/web there was
   nothing to play in-app.
2. The `/hls/{token}.m3u8` chain (master -> variants -> segments/AES keys) that
   the addon proxies and rewrites produced **extension-less child URIs**
   (`/hls/{token}/u/<base64url>`). Strict players (ExoPlayer / VLC / hls.js)
   rely on the URL suffix to pick the TS vs fMP4 vs playlist demuxer, and the
   generic `application/octet-stream` Content-Type did not help.

## What changed

### 1. MultiQuality -> in-app adaptive HLS stream
- `resolve_one()` now emits `RareToons • MultiQuality • {lang}` pointing at
  `/hls/{token}.m3u8` for any row that carries an `mq` zipper (when a public
  host is known). The URL resolves lazily at click time; `/hls/` proxies +
  rewrites the whole chain same-origin with CORS + the player-page Referer, so
  the adaptive multi-quality stream plays in-app.
- When there is no `/hls/` endpoint (localhost/dev), MultiQuality still
  degrades to the browser-only player (external) as a fallback.
- `build_streams()`/prefetch now warms `mq` zippers too.

### 2. HLS child URIs keep their container extension
- New `_hls_child_ext()` derives the real extension (`.ts`, `.m3u8`, `.bin`,
  `.m4s`, `.mp4`, ...) of a rewritten child and appends it:
  `/hls/{token}/u/<b64>.ts`, `.../u/<b64>.m3u8`, `.../u/<b64>.bin`.
- `_HLS_RESOURCE_RE` accepts the optional extension; the base64 token is
  decoded without it.

### 3. Segment Content-Type inferred from the URL
- `_stream_hls_manifest()` now maps the child's extension to a real content
  type (`.ts` -> `video/mp2t`, `.m4s`/`.mp4` -> `video/mp4`) when the CDN sends
  a generic `application/octet-stream` or `text/*`.
- Added `.m4s`, `.aac`, `.mp3`, `.fmp4`, `.bin` to `VIDEO_EXT` and
  `CONTENT_TYPES`, so fMP4 segments (`*.m4s`) are served as `video/mp4` instead
  of the generic `application/octet-stream`.

### 4. `/hls/{token}.m3u8` degrades like `/watch`
- If the MultiQuality zipper has no HLS master (or resolves to a direct file),
  `/hls/` 302s to the resolved URL (browser player / direct file) instead of
  serving a non-HLS body as a playlist.

### 5. Stremio SDK stream-spec compliance
- **Removed `proxyHeaders` from the MultiQuality stream entry.** Per the official
  Stremio SDK spec, `behaviorHints.proxyHeaders` only applies to `url` streams
  and **must** be paired with `behaviorHints.notWebReady: true`. Our `/hls/`
  endpoint injects the Referer internally and is web-ready, so `notWebReady`
  stays `false` and `proxyHeaders` is no longer sent.
- **The exact player-page Referer is threaded through the HLS chain.** The
  MultiQuality player page (e.g. `argon.razorshell.space/...`) is the exact
  thing strict CDNs check. `_resolve_mq_hls()` now records the page URL per HLS
  master (`_hls_referers`), `_stream_hls_manifest()` replays it (via
  `_hls_chain_referer`, set once a referer works) for every child in the chain,
  and `_probe_media()` uses the remembered Referer when probing an HLS URL.

### 6. Housekeeping
- Version bumped to `1.8.0` in manifest, root info, `server_version`.
- Manifest description updated to mention the in-app MultiQuality HLS stream.

## Test Results
- ✅ **106 tests passed, 0 failed** (full suite `test_403_fix.py`)
- The v1.8 MultiQuality assertions cover: the in-app `/hls/` stream is listed,
  it is web-ready, the `.ts`/`.m3u8`/`.bin` extensions survive rewriting and
  round-trip through the addon, and the segment is served as `video/mp2t`.

<br/>

---

# RareToons Addon v1.7.0 Changes

## Summary
Simplified stream listing to only show **direct file streams from Server v1, v2, v3** with **Web+Cast** support for Stremio web/Chromecast playback.

## Changes Made

### 1. Server Cap (v1, v2, v3 only)
- Added `MAX_SERVERS = 3` configuration (env: `MAX_SERVERS`)
- Only the first 3 direct-file servers from StreamBeta payload are listed
- Servers v4, v5, etc. are no longer advertised
- Placeholder sources also capped at 3 servers

### 2. Removed MultiQuality Support
- Removed `_handle(row.get("mq"), ...)` call from `resolve_one()`
- No more MultiQuality stream entries
- No HLS (.m3u8) streams listed
- `/hls/` endpoint still exists (backward compat) but isn't advertised in listings
- Direct file streams only (.mkv/.mp4)

### 3. Renamed "Proxy" to "Web+Cast"
- Stream entry renamed from `"Proxy (Web/Cast)"` to `"Web+Cast"`
- `bingeGroup` changed from `|proxy` to `|webcast`
- Removed HLS (Web/Cast) proxy entry entirely
- Only direct file proxy entries are created

### 4. Updated Manifest & Endpoints
- Version bumped to `1.7.0`
- Manifest description updated to reflect v1/v2/v3 servers and Web+Cast
- Root endpoint shows new `stream_config`

### 5. Stream Ranking Updated
- `_stream_rank()` now checks for `"web+cast"` or `"webcast"` instead of `"proxy"`

## Bugs Found & Fixed During Review

### Bug 1: HLS filtered AFTER capping → lost valid servers
**Problem:** Sources were capped at 3 first, then HLS filtered inside the loop. If source[0] was HLS, we'd cap to `[HLS, v1, v2]`, skip HLS, and only emit v1+v2 — missing v3.
**Fix:** Filter HLS sources BEFORE capping: `direct = [(i, s) for i, s in enumerate(sources) if not _is_hls_url(...)]` then `capped = direct[:MAX_SERVERS]`.

### Bug 2: Web+Cast used `capped[0]` which could be HLS
**Problem:** The Web+Cast proxy entry used `first = capped[0]` which might be the HLS source that was skipped.
**Fix:** Track `first_emitted_source` during the emit loop — the first source that actually produced a stream entry.

### Bug 3: `_handle` always returned after `_emit_sources` even if 0 emitted
**Problem:** If all sources were HLS (filtered out), `_emit_sources` returned 0 but `_handle` still `return`ed — no fallback to external/placeholder.
**Fix:** Check the return value: `if emitted: return` — fall through to fallback logic when 0.

### Bug 4: Server labels wrong after HLS filtering
**Problem:** `index` from `enumerate(capped)` counted HLS sources too, so the first non-HLS server was mislabeled "Server v2" instead of "Server v1".
**Fix:** Use `emit_idx` (position among emitted sources) for server labels, separate from `orig_idx` (position in the full source list for watch tokens).

### Bug 5: `sources.index(source)` broken for identical placeholder dicts
**Problem:** Placeholder sources are identical dicts (`{"url": "", "server": "", ...}`), so `list.index()` always returns 0 — all tokens used index 0, and the `seen` set deduplicated them to a single entry.
**Fix:** Track original indices during filtering: `direct = [(i, s) for i, s in enumerate(sources) if ...]` — no `list.index()` call needed.

### Bug 6: Wasted mq prefetch calls
**Problem:** `build_streams` and `prefetch_next_episodes` still prefetched `row.get("mq")` zippers — wasted upstream requests since mq is no longer used.
**Fix:** Removed all `prefetch(r.get("mq"))` calls.

## Stream Entry Comparison

**Before (v1.6):** ~7 entries per episode
```
• RareToons • Hindi • Server v1 • 1080p
• RareToons • Hindi • Server v2 • 720p
• RareToons • Hindi • Server v3
• RareToons • Hindi • Server v4
• RareToons • Hindi • Proxy (Web/Cast)
• RareToons • MultiQuality • Hindi • Server v1
• RareToons • MultiQuality • Hindi • HLS (Web/Cast)
```

**After (v1.7):** ~4 entries per episode
```
• RareToons • Hindi • Server v1 • 1080p
• RareToons • Hindi • Server v2 • 720p
• RareToons • Hindi • Server v3
• RareToons • Hindi • Web+Cast
```

## Test Results
- ✅ **101 tests passed, 0 failed** (full test suite `test_403_fix.py`)
- ✅ 7 inline unit tests for HLS filtering + capping logic
- ✅ Addon loads (1237 shows indexed)
- ✅ Manifest returns v1.7.0
- ✅ Stream endpoint returns simplified entries
- ✅ Server cap working (max 3 servers per episode)
- ✅ Placeholder sources produce unique tokens (Bug 5 fix verified)
- ✅ Web+Cast entry uses correct first non-HLS source (Bug 2 fix verified)
- ✅ Fallback works when all sources are HLS (Bug 3 fix verified)

## v1.8.1 — index refresh: newly uploaded shows finally have episodes (2026-09-02)

The addon serves from the pre-crawled index, so every show uploaded to
rareanimes.mov after the last crawl was invisible: Stremio showed the show
(from TMDB) but the RareToons meta matched nothing -> **empty episode list**.
New since the last crawl: Code Geass S2, SAO S1, Mob Psycho 100 S3,
Iruma-kun S3, Mushoku Tensei S3, Grand Blue S3, Gundam Hathaway movie,
Justice League S2, Recess, BoBoiBoy Galaxy Sori S2, Sparks of Tomorrow,
Cinderella Chef S2, Clevatess S2, Slime S4, Tamon's B-Side, ...

* **parse_hubs.py**: the site's new one-line episode layout
  (`Episode 01 – Title Hindi – [ WatchMultQuality ] [ StreamBeta ] …` in a
  single `<p>`) parsed to zero rows — the header regex consumed the element
  and never collected its anchors. Now the header falls through to anchor
  collection, the episode title is cut at the first bracket block, and a
  trailing language token (`… Boy Hindi`) is lifted into `lang`.
* **episodes_index.jsonl / streams.json**: refreshed from the RSS feed
  window + every /hindi/ link on /home/ (100 hub pages re-crawled, ~150 new
  episode rows, store pages merged).
* **refresh_index.py** (new): one-command incremental refresh for the next
  time the site adds shows (`python3 refresh_index.py`, then commit+push).
* Verified locally: meta + /stream for Iruma-kun S3E1, Mushoku S3E1,
  Code Geass S2E1, Sparks S1E1, Grand Blue S3E1 all list streams again
  (Server v1-v3 + MultiQuality + Web+Cast).

## v1.8.2 — boot-time index auto-refresh (2026-09-02)

The index only changed when someone ran the crawler, so shows newly
uploaded to rareanimes.mov stayed invisible until then. Now every boot
(and therefore every deploy / spin-up) starts a daemon thread that scans
the site feed + home/month listings, crawls hub pages not yet in
streams.json, merges them into episodes_index.jsonl + streams.json and
swaps the in-memory index. Any failure keeps the current index serving
(INDEX_AUTO_REFRESH=0 disables it). This boot's refresh also picked up
47 older hub pages that had never been indexed (Doraemon S2-S6, DBS
S2-S5, ...) — +48 hubs, +1293 episode rows.

- AOT dual-dub repair: restored Muse India and Anime Times identity for legacy S1/S2 duplicate Hindi rows; future refreshes preserve DUB headings.

## Auto-refresh every 8 minutes
- New `AUTO_REFRESH_SECONDS` (default 480) drives the catalog/index refresh, stream-link caches (`SB_TTL`, `PICK_TTL`, live-link alias/hub TTLs) and poster lookups (TMDB search TTL, poster redirect `max-age`).
- After every cycle `_expire_runtime_caches()` expires stream, HLS, live-link, TMDB poster and Cinemeta caches (stale streams still answer instantly while re-resolving in the background).
- The scheduler thread now survives any error and always runs the cache expiry.
- Old `INDEX_REFRESH_INTERVAL` env var is no longer read; remove it from your host and use `AUTO_REFRESH_SECONDS` if you want a different value.

## Fly.io: stay running
- Added `fly.toml` (`auto_stop_machines = "off"`, `min_machines_running = 1`, `PUBLIC_URL`) so the machine is no longer autostopped when idle.
- SIGINT/SIGTERM now shut the server down cleanly (no KeyboardInterrupt traceback).

## Render: native playback
- `curl_cffi` moved into `requirements.txt` (it was only in `requirements-optional.txt`, so Render's default build skipped it and MultiQuality HLS fell back to opening a browser tab).
- Startup log and `/health` (`chrome_impersonation`) now report whether it is installed.
- Added `render.yaml` (pinned Python, `/health` check).

## Render fix: native playback blocked by upstream
- Only the HLS segment fetches used the Chrome-impersonated client. The first resolve steps (codedew zipper page, StreamBeta API POST), the non-HLS probe and the `/proxy` file stream used plain `requests`, which Cloudflare rejects (403/429/503) from datacenter IPs such as Render's, so resolution failed and playback degraded to the browser player. All of them now retry as Chrome (curl_cffi) when the plain client is blocked.
- `_public_base()` falls back to `PUBLIC_URL` / `RENDER_EXTERNAL_URL` (and honours `X-Forwarded-Host`) so native `/proxy` and `/hls` URLs are still emitted when a request arrives with an internal Host.
- New `/diag` endpoint: shows plain vs Chrome status for rareanimes / codedew / the player and the host's egress IP. Open `https://<your-app>.onrender.com/diag`.
- Added `.python-version` (3.12.7) so dashboard-created Render services match `render.yaml`.
