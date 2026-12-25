# RareToons Stremio Addon — Cinemeta + optional TMDB

## Native Python deployment

This package intentionally has no root `Dockerfile`, so AntiDeploy can detect
the Python runtime from `requirements.txt`. The included `Procfile` declares
`python3 -u addon.py` as the web start command. AntiDeploy still builds and runs
an OCI container; removing the Dockerfile does not disable its idle scale-to-zero
behavior or make local files persistent. Use the durable-storage settings below
to keep refreshed catalog data across restarts.

Indexes **WatchMultQuality and HubCloud streams** scraped from RareToonsIndia
(`www.rareanimes.foo` and `store.animetoonhindi.com`). New zipper links are
accepted only from `animetoonhindi.com`. The MultiQuality pipeline retains
normalization for stale Codedew URLs. Streams are served through the standard
[Stremio addon protocol](https://github.com/Stremio/stremio-addon-sdk).

Stremio IMDb IDs resolve through **Cinemeta** without a TMDB key; optional
TMDB enrichment is available when you configure a key.

## Unreleased — HubCloud direct-file streams added

* HubCloud (`hc`) links on the website are now indexed next to the
  MultiQuality (`mq`) link. Each row with a HubCloud link gets a second card,
  `Hindi – [HubCloud]`, listed after the MultiQuality card.
* `/hc/{token}.mkv` resolves the HubCloud zipper (step pages -> HubCloud page
  -> download page) and proxies the direct file through the addon with CORS and
  byte-range support. It tries all server options on the page: FSL/R2 direct
  URL, PixelServer (the real pixeldrain id from the inline script) and Watch
  Online (play4u direct-file wrapper).

## Unreleased — WatchNow streams removed

* WatchNow streams are removed from the project, not disabled. The parser
drops WatchNow links and WatchNow store pages, so new rows carry only the
`mq` (WatchMultQuality) link.
* Existing index rows that had only a WatchNow link were removed, and the `wn`
field was stripped from every remaining row.
* The WatchNow player in the addon (StreamBeta source resolver, `/watch` and
`/proxy` routes, media warm-up, server-shape hints, and all WatchNow settings)
was deleted. Remaining cards are WatchMultQuality HLS streams.
* Old entries in this file and in `CHANGES.md` that describe WatchNow are
historical and no longer apply.

## Unreleased — HLS seek / buffering fixes

* BeamUp's generated Nginx config buffers responses and enables a 2-hour
  response cache. MQ HLS manifests and segments now opt out with
  `X-Accel-Buffering: no` and `X-Accel-Expires: 0`, allowing segment bytes to
  reach Stremio as they arrive and preventing stale edge-cached HLS resources.
* One retry on a flaky upstream connect.
* MQ listing warm-up now shares the playlist single-flight cache with playback
  and warms the first media resources for each of the selected HLS variants;
  a cold `/hls` miss no longer waits through a second generic resolver pass.
* **MultiQuality (`/hls` and `/mq`) stays HLS-only**: cold whole-segment responses are
  streamed to the player as bytes arrive while filling the segment cache;
  prefetched segments are still fetched whole with retries. After a seek, the
  requested segment takes priority over stale prefetch work, and it waits at
  most `HLS_SEG_JOIN_WAIT` (0.5 s) for a background fetch before starting its
  own upstream request. The first startup segment joins a warm fetch for at
  most `HLS_START_SEG_JOIN_WAIT` (0.5 s), then starts its own request instead
  of waiting on a slow warm. The first media segment (plus an fMP4 init map)
  is warmed; `HLS_PREFETCH` (3) controls sequential segments fetched ahead. The cache is
  bounded by `HLS_SEG_CACHE_MB` (256) and retains segments for 15 minutes;
  `HLS_PREFETCH=0` disables ahead-fetching.

## Unreleased — hubs that keep their episodes on store pages

Some posts do not embed the player links: they only link out to the site's
"Linker" pages (`store.animetoonhindi.com/archives/<id>`), one per
provider/language/season range, and those pages hold the current
`animetoonhindi.com/zipper` links. New ingestion rejects the retired
`codedew.com` host; the current catalog snapshot has been migrated to the new
host. Those hubs used to parse to zero rows, so the
show never got a catalog card and `/stream` always answered empty (e.g.
`/archives/3608` = Ninja Hattori Returns Season 1 MultiQuality).

* The parser now follows a hub's store pages, up to 12 per hub. Every
  streaming link is classified on its own: only `WatchMultiQuality` -> `mq`
  is kept, from its label, then the page title, then one redirect probe of the
  page's first player link. WatchNow links and pages, file-host labels
  (`HubCloud`, `Mega`, `DLBeta`, `WatchBeta`, ZIP batches) are skipped, and a
  page that cannot be classified is never guessed. Episodes come from the label (`S01E01`,
  `Episode 01`, `E93 [RareToonsIndia].mp4 [92.08 MB]`); single-file pages
  (movies, `Part 1`/`Part 2`) are numbered in order; the language comes from
  the label prefix, page title, then hub title.
* Both the scheduled refresh and the live link healing use the same path, so
  new hubs of this shape appear automatically and dead links recover.
* Season-card ids are now resolved exactly: the `__season_N` suffix no longer
  makes `boruto_naruto_next_generations` resolve to `naruto`, and a Season 1
  request also reads the rows of a hub that has no season number (stored in
  the season-0 bucket and shown as Season 1).
* `posters.json` carries the WordPress featured image of every post (2,031
  entries): 1,214 of 1,215 season cards and all 614 movies have artwork.
* Catalog rebuilt from the live site with this parser: **462 store-linked
  posts -> 33,027 rows, 1,843 hub posts, 1,351 catalog shows, 1,215 season
  cards, 614 movies** (25,360 MultiQuality + 12,147 WatchNow). The 9 remaining
  store-linked hubs link only `Mega`/`HubCloud` pages whose player answers 200
  with a download page, so they carry no stream.
* Verified against the running addon: catalog cards with posters for the
  reported titles, `/stream` cards for repaired series and movies, and
  playback through `/hls` (master + variant + segment `206`) and `/proxy`
  (`206`), including `/archives/3608` and `/archives/20267497`.

## v2.34.0 — dedicated Doraemon & Shin-chan movie catalog

* Adds a separate `Doraemon & Shin-chan Movies` catalog containing the 60
  titles in the supplied list. It reuses the existing movie rows and poster
  mappings, so no stream or artwork URLs are duplicated.
* Keeps Doraemon’s *Nobita’s Dinosaur* and *Nobita’s New Dinosaur* separate,
  and keeps *Stand by Me Doraemon* separate from *Stand by Me Doraemon 2*.
* Catalog entries still support local search and Stremio `skip` pagination.

## v2.33.0 — fast start

Latency work only: every stream, server and catalog entry is kept. Measured
cold against the live site on one machine (v2.31 = the `fixed7` build, run
side by side with this version against the same episode):

| Path | Before | After |
|---|---|---|
| `/stream` listing | 2 s + occasional 5-7 s refresh stalls | ~2 s, ~0.13 s warm |
| `/hls/<token>.m3u8` (native HLS start) | 7-35 s (11.7 s in the A/B) | **1.3-1.5 s** to first video byte (master + variant served from the listing's warm-up) |
Those timings describe the earlier v2.33 proxy/HLS implementation.

How:

* Provider resolving reads only the redirect (not the whole player page),
  caches the player URL for an hour, and POSTs the source API once. MQ pages
  are handed straight to the HLS scraper instead of being downloaded twice.
* `/hls` resolves the MultiQuality master directly; the stream listing warms
  the first two HLS master + variant playlists in the background, so clicking
  them is a cache read.
* The warm-up and the player share one upstream fetch per playlist for up to
  `HLS_JOIN_BUDGET` (3 s). If a warm is still slow after that, playback starts
  its own playlist request rather than waiting longer; this can duplicate one
  small playlist fetch but avoids a long cold-start pause.
* Chrome-impersonated HLS sessions are pooled and use DNS-over-HTTPS
  (`CURL_DOH_URL`), fixing the 10+ s libcurl DNS stalls. Every HLS fetch
  shares an `HLS_FETCH_BUDGET` (8 s) so a dead CDN degrades quickly.
* Title/language/hub normalization is memoized: the 8-minute index reload now
  takes ~1.3 s instead of ~4.6 s, so it no longer freezes `/stream` while the
  catalog is rebuilt.

## v2.30.0 — Cinemeta IMDb support and refreshed catalog posters

When Stremio requests streams or metadata with a Cinemeta IMDb ID (`tt...`),
the addon resolves the title through Cinemeta directly; TMDB remains optional.
The 8-minute refresh also reads WordPress featured images into `posters.json`,
keeps existing mappings, and reloads the in-memory catalog when poster data
changes.

## v2.28.0 — per-season catalog search

The series catalog now lists each indexed season as its own card, ranks
searches against refreshed source titles (including common misspellings), and
uses `posters.json` for poster URLs only. Website titles and episode names
remain authoritative. Opening a season shows only that season's episodes,
labeled `Episode 01 – Title`. The scheduled index refresh reloads these season
cards as the source site changes.

## What it serves

| Stream type | How it works |
|---|---|
| `RareToons • … • WatchMultQuality` `/mq/{token}.m3u8` | The MultiQuality player is an **HLS** player (1080p/720p/480p… are HLS variants). The addon serves the **full rewritten + proxied chain** through `/mq/{token}.m3u8` (and the legacy `/hls/{token}.m3u8`); the adaptive stream plays **in-app** instead of opening a browser tab. |
| `RareToons • … • HubCloud` `/hc/{token}.mkv` | HubCloud direct file (R2/media), proxied same-origin with byte-range support for in-app playback. |
| Whole-season ZIP packs (Mega/GoFile/Cloud), downloads | **Not** exposed as streams — streaming files only, by policy (both in the resolver and in the crawlers). |

Coverage at build time: **2,049 hub posts**, 40,151 per-episode/per-language
stream link rows (**32.5k WatchMultQuality**, **14.5k HubCloud**).
(If a show/season/episode returns nothing, the site simply doesn't carry it.)

## v2.27.0 — scheduled discovery and refresh status

* Every 8 minutes by default, the background refresh checks RSS, the latest
  200 WordPress posts ordered by modification time, `/home/`, and the current
  and previous month archives. Each run is capped at 8 changed/new hubs to
  avoid a CPU-heavy crawl. Tune the REST scan with
  `INDEX_REFRESH_REST_PAGES` (100 posts per page) and the cadence with
  `INDEX_REFRESH_INTERVAL` (seconds).
* The first scan runs at startup; subsequent scans are scheduled at the
  configured interval (8 minutes by default), without overlapping refreshes.
* New hubs are indexed automatically; known hubs are re-crawled when their
  WordPress modified timestamp changes. Unchanged RSS items no longer trigger
  repeat crawls. Each scan also refreshes featured-image URLs in `posters.json`
  and never performs a full-catalog parser backfill automatically.
* `/health` reports whether refresh is enabled/running, its last result,
  timestamps, and any recent error. A completed refresh reloads the runtime
  index even when it only removed or corrected data.
* Movie titles are tracked separately from series titles when both normalize
  to the same catalog key.

## v2.26.1 — REST-backed index refresh

* Auto-refresh now scans recent WordPress posts ordered by modification time,
  so new posts and edits to existing series/movie hubs are discovered even when
  the site's RSS feed is unavailable.
* Tracks each crawled hub's WordPress modified timestamp to avoid repeatedly
  crawling unchanged pages.
* RSS remains supported as an additional recent-post signal; current and
  previous month archive discovery is calculated dynamically.

## v2.26.0 — Hindi provider priority

* WatchNow links are parsed and indexed alongside WatchMultiQuality links.
* Every content row with a WatchNow zipper exposes only its streaming sources;
  download mirrors, HubCloud, DLBeta and browser cards remain hidden.
* WatchNow uses the shared resolver, server-shape hints, stale-while-revalidate
  cache and next-episode prefetch. Cards resolve through `/watch` at playback;
  proxy mode remains available for clients that need its CORS/Range bridge.
* Stream order is Hindi WatchMultiQuality first, Hindi WatchNow second, then
  the remaining supported languages/providers.
* The boot-time and periodic index refresh preserve and add both supported
  providers, so new WatchNow links appear without restarting the addon.

## v1.14 — native playback, WatchMultiQuality priority, and full Demon Slayer seasons

* WatchMultiQuality is ranked before WatchNow and is emitted for every row
  that has a MultiQuality zipper.
* Historical defaults (superseded): WatchNow cards previously used either
  native same-origin proxy URLs or direct signed CDN URLs; current cards use
  the repairable `/watch` route.
* Store-only pages now inherit their language so their links merge with the
  matching episode row. Demon Slayer seasons 1–4 are normalized into one
  catalog entry, including the previously separate Season 2 store feed.
* Failed resolutions keep a lazy native playback card instead of advertising
  an explicit browser link; the browser player remains only as a final
  upstream fallback when no media URL can be recovered.

## v1.8 — MultiQuality plays in-app (extension-preserving HLS)

The MultiQuality HLS stream now actually plays in Stremio:

* `resolve_one()` emits `RareToons • MultiQuality • {lang}` → `/hls/{token}.m3u8`
  for any row with an `mq` zipper (public host present). The endpoint resolves
  lazily at click time.
* Every rewritten child of the chain keeps its **container extension**
  (`/hls/{token}/u/<b64>.ts`, `.m3u8`, `.bin`…), so ExoPlayer / VLC / hls.js
  can tell a TS segment from a playlist, and segment `Content-Type` is inferred
  from it (`.ts` → `video/mp2t`) — this addresses the "does the .ts extension
  matter / why won't the HLS file play" question: yes, it does, and the addon
  now preserves it.
* When the zipper has no HLS master, `/hls/{token}.m3u8` 302s (like `/watch`)
  instead of serving a non-HLS body as a playlist.
* **The exact player-page Referer is threaded through the chain.** The MQ
  player page is often what the segment/key CDN checks, so `_resolve_mq_hls()`
  records it per HLS master, `_stream_hls_manifest()` replays it (via
  `_hls_chain_referer`) for every child, and `_probe_media()` uses it too.
* **Stremio SDK spec compliance:** the MQ stream entry is web-ready
  (`notWebReady: false`) and no longer sends `behaviorHints.proxyHeaders`
  (per the spec that flag requires `notWebReady: true`). fMP4 segments
  (`.m4s`) are now mapped to `video/mp4` in `CONTENT_TYPES`.

## v1.6 — MultiQuality turned into an HLS stream

The site's **MultiQuality** entries are a browser-only *HLS* player
(`argon.razorshell.space`): its quality switcher plays an HLS master playlist
(1080p/720p/480p…). Previously the addon could only resolve them to direct
`.mkv` servers (when the payload allowed) or fall back to **opening the
browser tab**. Now:

* When the provider payload has no direct file, `_resolve_mq_hls` follows the
  zipper redirect into the player page, extracts every `.m3u8` URL from its
  HTML/JS (JSON-escaped slashes included) and, if the player loads its
  sources from a small API/config endpoint, from those too (bounded:
  `MAX_HLS_CONFIG_FETCHES`, default 2).
* The master playlist becomes an ordinary stream — one entry per playlist,
  name carries the quality from the filename (`… • 1080p`), URLs keep the
  `.m3u8` extension so ExoPlayer/VLC pick the HLS demuxer, and `/watch`
  resolves + verifies + fails over exactly like the direct servers.
* A new **`/hls/{token}.m3u8`** endpoint serves the playlist **through the
  addon** with every child URI rewritten to `/hls/{token}/u/<b64url>`:
  variants, media segments, `EXT-X-KEY` AES keys and `EXT-X-MAP` init
  segments are fetched same-origin with CORS and the right content-type
  (Referer fallbacks included — some HLS CDNs require the player-page
  referer). This is what makes the adaptive stream work on Stremio Web and
  Chromecast, where `/proxy` alone could only cover the master.
* If the player page yields no HLS either, the old browser-embed fallback is
  kept.

## v1.5 — all servers, fast listing, wide player support

### 1. All StreamBeta servers are advertised

The StreamBeta payload mixes streaming sources (v1..vN) with download
mirrors. v1.4 listed only servers that passed a live probe *at listing
time*, so a slow/blocked probe silently hid working servers. Now:

* every **streaming** server is listed (download mirrors — mega/mediafire/
  zip packs, `download_url` entries, archive extensions — are still never
  exposed);
* dead servers are not hidden, they are **failed over** at playback: if the
  server you clicked does not answer, `/watch` probes the others and
  redirects you to one that does, re-resolving expired signed tokens first;
* server labels/qualities come from the payload (`Server v3 • 1080p`).

### 2. Listing is fast (the "it takes too long to fetch streams" fix)

`/stream` used to do, per episode row: 1 redirect fetch + 1 POST + **one
probe per server**, ×12 rows, 3 at a time, with retry sleeps — tens of
seconds before Stremio showed anything.

| Technique | Effect |
|---|---|
| **Hard latency budget** (`LIST_BUDGET`, default 2 s, shared by the whole request) | `/stream` always answers in ~2 s worst case, no matter how many languages/rows an episode has |
| **In-flight dedupe** | N parallel requests for the same zipper cause **one** upstream resolve |
| **Prefetch** | HLS zippers of the requested episode are warmed in parallel, and the next `PREFETCH_LOOKAHEAD` episodes are warmed in the background — binge-watching never waits |
| **Playback pick cache** (`PICK_TTL`) | avoiding repeat upstream scrapes |

### 3. Player compatibility (Stremio desktop / web / Android / TV)

* **HEAD** is answered on every endpoint (players and Stremio's server
  pre-flight with HEAD; a failed HEAD reads as "stream not available").
* **CORS** headers everywhere, `Cache-Control: no-store` on playback URLs.
* The `/mq` and `/hls` endpoints proxy and rewrite the HLS chain same-origin
  (correct `Content-Type`, byte ranges, CORS).
* Per-stream `behaviorHints`: `bingeGroup` (auto next-episode stays on the
  same provider), `filename` (demuxer + subtitle matching), and
  `notWebReady: false`.

### Tuning (all optional env vars)

| Var | Default | Meaning |
|---|---|---|
| `LIST_BUDGET` | `2.0` | max seconds `/stream` may spend on upstream |
| `RESOLVE_TIMEOUT` | `10` | upstream request timeout |
| `HLS_FETCH_BUDGET` / `HLS_HEAL_BUDGET` | `8` / `5` | seconds for one HLS chain fetch / max age at which `/hls` still retries a heal |
| `HLS_JOIN_BUDGET` | `3` | max seconds to join an in-flight HLS playlist warm before playback opens its own request |
| `HLS_SEG_CACHE_MB` / `HLS_SEG_JOIN_WAIT` / `HLS_START_SEG_JOIN_WAIT` | `256` / `0.5` / `0.5` | HLS cache cap / seek join wait / first-segment warm-fetch join wait |
| `MQ_PREFETCH` | `2` | MQ segments fetched ahead after playback starts; `0` disables read-ahead |
| `MQ_SEG_CACHE_MB` / `MQ_SEG_MAX_MB` / `MQ_SEG_CACHE_TTL` | `64` / `16` / `600` | MQ segment-cache cap / largest segment cached / cache lifetime in seconds |
| `HLS_PREFETCH_RETRY_COOLDOWN` | `10` | seconds before a failed background HLS warm can be retried |
| `CURL_DOH_URL` | `https://cloudflare-dns.com/dns-query` | DNS-over-HTTPS for the Chrome-impersonated HLS client; set empty to disable |
| `PLAYER_PAGE_TTL` | `3600` | seconds a zipper's redirect URL is remembered |
| `LIVE_LINK_REFRESH` | `1` | when a stored link is dead ("No file found"), re-read the episode's page on the website and use its current link |
| `LIVE_HUB_TTL` | `600` | seconds a fetched hub page is reused (one fetch heals every episode of it) |
| `LINK_HEAL_ENABLED` / `LINK_HEAL_INTERVAL` / `LINK_HEAL_WORKERS` / `LINK_HEAL_START_DELAY` | `1` / `1800` / `6` / `60` | background full-hub link healing: every 30 min new hubs/posters are discovered and changed/expired `mq`/`hc`/`dlb`/`mg`/`mf`/`pg` links are replaced with fresh ones, then the index reloads |
| `PG_MIN_INTERVAL` / `PG_RATE_LIMIT_WAIT` | `1.0` / `3.0` | spacing and cooldown (seconds) for Pentagon API requests; HTTP 429 / "Too many download requests" is retried instead of marking the link dead |
| `PG_SERVER_COOLDOWN` | `60` | seconds to skip a Pentagon download server after it returns HTTP 500 or a network error, so later links do not wait on it again |
| `LIVE_FAIL_TTL` | `300` | seconds before a link / page that could not be healed is retried |
| `LIVE_ALIAS_TTL` | `21600` | seconds a healed `dead -> fresh` link is trusted before re-checking |
| `LIVE_MAX_HUBS` | `3` | most hub pages tried per dead link (freshest first) |
| `PREFETCH_ENABLED` / `PREFETCH_LOOKAHEAD` | `1` / `1` | background warming — the **next** episode only, never the one after it (no pulling ep3 while watching ep1) |
| `MAX_HLS_CONFIG_FETCHES` | `2` | player-page data endpoints inspected for an HLS master |
| `SB_TTL` / `FAIL_TTL` / `PICK_TTL` | `30m` / `120s` / `8m` | cache lifetimes |
| `MAX_ROWS` | `12` | listing fan-out limit |

## Why streams no longer 403 (v1.4, still in place)

1. **Download mirrors are filtered** out of the payload, the index and the
   crawlers — streaming files only.
2. **Signed URLs are verified** with a player-like request (browser UA, no
   Referer) before the player is sent to them — now at playback time.
3. **Failures cache for 2 min** (`FAIL_TTL`), never 6 h, so a transient
   Cloudflare 403 self-heals.
4. **Small bursts + retry/backoff + a 60 s circuit breaker** after
   connection failures.
5. **Expiring HLS links** are re-resolved on each play and healed when a stored
   zipper link is dead.

Auto-refresh regression tests (offline):
`python3 -m unittest discover -s tests -v`

## Metadata integration (Cinemeta + optional TMDB)

A default TMDB key is built in (`DEFAULT_TMDB_KEY` in `addon.py`) and is used **only for title logos, backdrops and text metadata - never for posters or episode thumbnails**. Posters come from `posters.json` (rareanimes.foo) or Cinemeta. Override the key with `TMDB_API_KEY` or a per-user URL key. If the key is removed/blank, standard
Stremio IMDb IDs are resolved through Cinemeta, so the addon can return RareToons
streams for items opened from the default Stremio catalogs. TMDB remains an
optional source for additional artwork and metadata when configured.

- **Fetch logos, backgrounds, overviews, ratings** for your RareToons shows (not posters or episode thumbnails)
- Provide **catalogs**: `/catalog/series/raretoons_series.json`, `/catalog/movie/raretoons_movies.json`, and `/catalog/movie/raretoons_doraemon_shinchan_movies.json`, with search support (`?search=naruto`)
- Series search returns matching seasons separately, including fuzzy local matches such as `tokyo rengers`; catalog titles and episode names come from the refreshed source index, while `posters.json` supplies poster URLs only.
- Provide **meta**: `/meta/series/{id}.json` and `/meta/movie/{id}.json` where `id` can be:
  - `tt...` (IMDb ID) - resolved through Cinemeta, then matched to the RareToons index for videos
  - `raretoons:{sanitized_key}__season_{n}` - internal season-specific catalog ID
  - `raretoons:{sanitized_key}` - internal whole-series ID
  - numeric TMDB id
- Resolve **stream requests** without `?name=` by looking up IMDb IDs through Cinemeta; TMDB is an optional fallback

Like other Stremio community addons, you can override the TMDB key via:

- Env var: `TMDB_API_KEY=your_key python3 addon.py`
- URL prefix: `https://your-host/{TMDB_KEY}/manifest.json` -> all subsequent catalog/meta/stream calls under that prefix use that key
- Query param: `?tmdbApiKey=YOUR_KEY` or `?api_key=YOUR_KEY`

TMDB responses are cached in `tmdb_cache.json` (7 day TTL, 3 day for searches).
Cinemeta metadata is cached in memory for 7 days.

### Endpoints

- `GET /` - addon info
- `GET /manifest.json` or `GET /{tmdbKey}/manifest.json` - manifest with catalogs
- `GET /catalog/{type}/{id}.json?search=...&skip=...` - catalog (type=series|movie, id=raretoons_series|raretoons_movies)
- `GET /catalog/{type}/{id}/{extra}.json` - alternative Stremio format where extra is `search=...&skip=...`
- `GET /meta/{type}/{id}.json` - metadata with posters + videos
- `GET /stream/{type}/{id}.json?name=...&season=...&episode=...` - streams (old Cinemeta style)
- `GET /stream/{type}/{id}.json` - new style where id is `tt123:1:2` or `raretoons:key:1:2`, name resolved via Cinemeta or TMDB
- `GET|HEAD /hc/{token}.mkv` - HubCloud direct file proxied through the addon (same-origin, CORS-open, byte ranges)
- `GET|HEAD /mq/{token}.m3u8` - MultiQuality HLS master streamed + rewritten through the addon (same-origin, CORS-open)
- `GET|HEAD /mq/{token}/u/<base64url>[.ext]` - one rewritten child of the `/mq` HLS chain
- `GET|HEAD /hls/{token}.m3u8` - MultiQuality HLS master streamed + **rewritten** through the addon: every child URI (variants, segments, AES keys, `EXT-X-MAP`) is served from `/hls/{token}/u/<base64url>` same-origin with CORS and Referer fallbacks and **keeps its container extension** (`…/u/<b64>.m3u8`, `…/u/<b64>.ts`, `…/u/<b64>.bin`), with the right `Content-Type` (`video/mp2t` for `.ts`) — the multi-quality stream plays in-app, including Stremio Web / Cast
- `GET|HEAD /hls/{token}/u/<base64url>[.ext]` - one rewritten child of the HLS chain (regular HLS playlists are rewritten in turn; segments/keys streamed unchanged); the optional `.ext` restores the real container type

## Run

```bash
python3 addon.py [port]     # default 8080, binds 0.0.0.0
# with a custom TMDB key:
TMDB_API_KEY=your_key python3 addon.py
```

Required files (all in this folder):
- `addon.py` — the addon server (now includes TMDB client)
- `episodes_index.jsonl` — per-episode × per-language **streaming** link index (rebuilt by `parse_hubs.py`; download-only rows are excluded)
- `posters.json` — supplied title-to-poster URL mapping for catalog cards
- `index_refresh_seed.json` — compact list of known hub URLs used to initialize incremental refresh
- `tests/` — offline regression tests
- `tmdb_cache.json` — auto-created, cached TMDB responses (gitignored)

`streams.json` is not used or required. The runtime loads streams directly
from `episodes_index.jsonl`. `Procfile` also declares the web start command for
platforms that do not build from the included Dockerfile.

### Refreshing the index (site adds new episodes over time)

```bash
python3 crawler.py     # re-crawl site (resumable via crawl_state.json)
python3 parse_hubs.py  # rebuild episodes_index.jsonl (resumable via parse_done.json)
# restart addon.py
```

The offline crawler outputs resumable JSONL files. The addon itself does not
run the full crawler or parse the full catalog on startup.

### Automatic refresh

The addon starts a background refresh immediately, then runs it every 8 minutes
by default in a daemon thread. It scans a small recent window and processes at
most 8 changed/new hubs per run. New posts and changed existing hub pages are
merged into the on-disk episode index; WordPress featured images update
`posters.json`. The in-memory index and poster catalog reload without restarting
the server. A failed refresh leaves the last-known-good data serving.

Override the defaults with environment variables:

```bash
INDEX_AUTO_REFRESH=1             # set to 0 to disable
INDEX_REFRESH_INTERVAL=480       # seconds; 8 minutes; minimum 60
INDEX_REFRESH_FEED_PAGES=1       # recent RSS pages scanned per cycle
INDEX_REFRESH_REST_PAGES=2       # 100 posts per page
INDEX_REFRESH_MAX_HUBS=8         # changed/new hubs crawled per cycle
```

### Keeping refreshed data across Fly Machine stops/restarts

The deployment log supplied with this project is from Fly Machines (`fly.dev`,
Firecracker, Fly Proxy). Fly can autostop a Machine when it has excess capacity,
and its root filesystem is ephemeral by default. The application's local refresh
files therefore revert to the bundled snapshot after a stop/restart. To preserve
episode links, posters, the refresh checkpoint, and stream hints, configure an
S3-compatible bucket in the deployment control plane's environment variables.
The first boot seeds an empty bucket from the files shipped with the app; later
boots restore saved snapshots before loading the catalog, and each refresh
checkpoint is uploaded.

```bash
CATALOG_S3_BUCKET=your-bucket
CATALOG_S3_ENDPOINT_URL=https://your-s3-endpoint   # omit for AWS S3
CATALOG_S3_REGION=your-region
CATALOG_S3_ACCESS_KEY_ID=...
CATALOG_S3_SECRET_ACCESS_KEY=...
CATALOG_S3_PREFIX=rare-toons                       # optional object-key prefix
```

Keep the access key and secret in the deployment's secret/environment-variable
store; do not commit them to the project. Without these settings the app remains
in local-only mode and cannot preserve runtime refreshes across Fly Machine
restarts. Fly also supports `persist_rootfs = "restart"` or `"always"` in its
deployment configuration; `"always"` persists the root filesystem across
restarts and updates. The S3 option is portable and survives replacement of a
Machine. See [Fly autostop/autostart](https://fly.io/docs/launch/autostop-autostart/),
[root filesystem configuration](https://fly.io/docs/reference/configuration/),
and [Fly Volumes](https://fly.io/docs/volumes/overview/).

The log shows the addon's 240-second self-ping did not prevent Fly Proxy from
autostopping the Machine. If you want the app to idle-stop, set `KEEPALIVE=0`
to disable that legacy ping loop. If you want it always running, configure Fly's
autostop policy rather than relying on the app-level ping.

> **Streaming-only policy:** the crawlers and the addon index *streaming* files
> only — current `animetoonhindi.com/zipper/` links (MultiQuality player). Old cached Codedew rows are accepted only until the parser refresh
> replaces them. Download
> links (DLBeta, zipcloud ZIP packs, mega, mediafire, filepress) are filtered
> out at crawl time, and the resolver drops any remaining download-only
> entries (hosts, `.zip`/`.mkv` file extensions, "download"-style labels)
> before listing, so Stremio never shows a stream that opens a download.

## Never sleeps (anti-sleep keep-alive, v1.13)

Render's free web services spin down after ~15 minutes without **inbound**
traffic. The addon now pings its own public `/health` every 4 minutes (same
approach as Movie Box), so the instance stays warm and the first stream request
never pays a ~1 minute cold start.

- **Zero config on Render/Fly/BeamUp** - playback URLs prefer the configured
  `PUBLIC_URL` (or Render's `RENDER_EXTERNAL_URL`), then use the forwarded
  request host or the host learned from an earlier public request. Keep an
  explicitly configured `PUBLIC_URL` pointed at the active public addon host.
- `/health` (alias `/healthz`, `/ping`) is a tiny JSON endpoint that touches no
  TMDB / resolver / session state, so pings can never slow down or disturb
  playback. It is also safe to point an external uptime monitor at it.
- A ping is only counted as healthy if the reply really came from this addon;
  a failed ping is logged once and retried on the next cycle - it never raises.

| Var | Default | Meaning |
|---|---|---|
| `KEEPALIVE` | `1` | set to `0` to disable the self-ping |
| `KEEPALIVE_INTERVAL` | `240` | seconds between pings (clamped to 60-600; keep it well under 900) |
| `PUBLIC_URL` / `RARE_PUBLIC_URL` | - | public base URL (Render: automatic via `RENDER_EXTERNAL_URL`) |

> Free-tier caveat: Render gives each workspace a shared monthly pool of free
> instance hours (750). One always-on service fits; two always-on free services
> in the same workspace do not.

## Install in Stremio

1. Stremio → **Addons** → **Addons manager** (top right, plug icon) →
   **Install addon from URL**.
2. Paste: `https://<your-public-host>/manifest.json`
    - For a custom TMDB key: `https://<host>/<your-key>/manifest.json`
    - Or `https://<host>/manifest.json?tmdbApiKey=<your-key>`
   (for this sandbox: the **preview URL of port 8080** from the workspace UI,
   i.e. `https://8080-<sandboxId>.e2b.app/manifest.json`).
3. The addon is named **RareToons (Hindi / Tamil / Telugu)**. You'll see two catalogs:
   - RareToons Hindi Dubbed (series)
   - RareToons Movies Hindi (movies)
   Pick episodes and choose a stream — direct ones play in-app, and the
   `MultiQuality` **HLS** stream plays in-app too (served through `/hls/{token}.m3u8`); it only falls back to opening a browser tab when the zipper has no HLS master.

> The sandbox preview only lives while this workspace is running. For a
> permanent addon, host this folder anywhere (VPS, Render, Fly.io, Raspberry Pi,
> …) — install the small runtime set with `pip install -r requirements.txt`.

## Notes & caveats

- WatchNow streams are removed. Only WatchMultQuality HLS streams are
  indexed, listed, and served.
- Only streaming sources are exposed. Download mirrors the aggregator lists as
  "Server v2..vN" (mega/mediafire/zipcloud packs) are filtered out of the
  index, the resolver output, and the crawlers.
- The player hosts sit behind Cloudflare and rotate worker domains occasionally;
  if direct streams stop resolving, the `MultiQuality` **HLS** path (and the
  browser fallback as last resort) keeps working (and a re-crawl may be
  needed if the site changes markup).
- Stream names follow the source files, e.g. `[RAI] Naruto Shippuden S08E01 (152)
  in Hindi.mkv`.
- TMDB fetching requires outbound internet (blocked in some sandboxes but works on HuggingFace Spaces / Render / VPS). If TMDB fails, addon falls back to local titles and still serves streams.
- This is an index of a third-party piracy aggregator — for personal use, and
  the copyright exposure is yours. Sites/links may break at any time.

## Keep every title across restarts (durable storage)

Hosts like AntiDeploy wipe the disk on restart, which throws away titles the
auto-refresh added. Turn on durable storage so the catalog is saved after
every refresh and restored on boot (titles are never dropped; titles that only
exist in a newer deploy are merged in too).

**Option A - private GitHub repo (free, no bucket needed)**

1. Create an empty *private* repo, e.g. `youruser/raretoons-data`.
2. Create a fine-grained token with *Contents: Read and write* on that repo.
3. Set on the host:
   `CATALOG_GH_TOKEN=<token>`  `CATALOG_GH_REPO=youruser/raretoons-data`
   (optional: `CATALOG_GH_BRANCH=main`, `CATALOG_GH_PREFIX=rare-toons`)

The addon calls the GitHub Contents API directly with these environment
variables; it does **not** require a GitHub connector, `gh` CLI login, or a
GitHub connection inside the hosting dashboard. The token is still required
for this persistence option and must stay in the host's secret store. GitHub
durability is optional: link healing, scheduled index refresh, stream-cache
refresh, and normal playback work without any GitHub variables. Without a
durable backend, refreshed files remain local to the current machine and can
be lost when a host replaces or resets its container.

**Option B - S3-compatible bucket (R2 / B2 / AWS)**

`CATALOG_S3_BUCKET`, `CATALOG_S3_ACCESS_KEY_ID`, `CATALOG_S3_SECRET_ACCESS_KEY`,
`CATALOG_S3_ENDPOINT_URL` (non-AWS), `CATALOG_S3_REGION`, `CATALOG_S3_PREFIX`.

Both can be set together. Check `/diag` -> `durable_storage.enabled`.
