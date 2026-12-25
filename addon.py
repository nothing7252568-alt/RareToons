#!/usr/bin/env python3
"""
RareToons Stremio addon with Cinemeta + optional TMDB support (v2.35.1)
================================================
Indexes streams from rareanimes.foo (+ store.animetoonhindi.com).

v2.29.0 changes:
  - Preserve standalone language headings for WatchMultiQuality
    rows across movie sections and series episodes.
  - Reindex hubs after parser upgrades; keep existing rows when a recrawl fails.
  - Probe playback alternatives concurrently and use the first healthy source.

v2.30.0 changes:
  - Resolve standard Stremio IMDb IDs through Cinemeta when no TMDB key is set.
  - Refresh WordPress featured-image mappings in posters.json alongside the
    bounded episode-index refresh, then reload the catalog in memory.
  - Run the first refresh at startup and schedule later runs at the configured
    interval without overlapping long scans.

v2.26.1 changes:
  - Auto-refresh discovers upcoming posts and changed hubs through the
    WordPress REST API, and exposes the latest refresh result on `/health`.
  - Movie catalog display labels remain distinct when a movie and series
    share the same normalized title key.

v2.26.0 changes:
  - WatchMultQuality remains the preferred native HLS source for every
    content row.
  - Store-only rows inherit their language and Demon Slayer's main seasons
    are normalized into one catalog entry.

v1.8 changes (from v1.7):
  - MultiQuality streams are listed AGAIN, but as real in-app HLS:
    `/hls/{token}.m3u8` (the full chain - master -> variants -> segments
    / AES keys - is proxied + rewritten through the addon, CORS-open, with
    the player-page Referer, so Stremio Web/Chromecast/Android/TV can play
    the adaptive multi-quality stream instead of opening a browser tab).
  - Rewritten HLS child URIs keep their container extension
    (`/hls/{token}/u/<b64>.ts` / `.m3u8` / `.bin`), so ExoPlayer/VLC/hls.js
    can tell a TS segment from a playlist; segment Content-Type is now
    inferred from the extension (`.ts` -> `video/mp2t`).
  - `/hls/{token}.m3u8` 302s when the MultiQuality zipper has
    no HLS master, instead of serving a non-HLS body as a playlist.

v1.7 changes (from v1.6):
  - Only Server v1, v2, v3 are listed (capped at MAX_SERVERS=3).
  - "Proxy (Web/Cast)" renamed to "Web+Cast".
  - Only direct file streams (.mkv/.mp4) are listed.

Fundamentals
------------
An episode row carries a current animetoonhindi.com/zipper URL for
WatchMultQuality (`mq`) and, when the site offers it, a HubCloud (`hc`) zipper.
WatchNow streams are not indexed, listed, or served. The MultiQuality pipeline
keeps legacy Codedew normalization for older cached MQ links.

MultiQuality is served as in-app HLS:
  * `/mq/{token}.m3u8` resolves the zipper through the provider player
    (wall -> argon embed -> juicy decode -> HLS master) and rewrites the
    whole HLS tree same-origin.
  * The CDN IP-locks signed URLs to the resolver, so the chain is always
    proxied by the addon.

HubCloud is served as a proxied direct file:
  * `/hc/{token}.mkv` resolves the HubCloud zipper (step pages -> HubCloud
    page -> download page) and proxies the direct R2/media file same-origin
    with byte-range support.

TMDB integration: used ONLY for title logos, backdrops and text metadata -
never for posters or episode thumbnails (posters come from posters.json / Cinemeta).
A default key is built in; override with env TMDB_API_KEY, URL prefix
/{key}/manifest.json or ?tmdbApiKey=.

Protocol: standard Stremio addon (manifest.json + /catalog + /meta + /stream)
Run:  python3 addon.py [port]     (binds 0.0.0.0)
"""
import base64
import concurrent.futures as cf
import difflib
import json
import os
import random
import re
import sys
import threading
import time
import traceback
import unicodedata
from collections import defaultdict, Counter
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, unquote, quote, urljoin

import requests

# Optional Chrome-TLS impersonation. The MultiQuality player's CDN
# (juicy.codes platform) validates the client's TLS fingerprint: a plain
# `requests`/urllib client receives 403 "Invalid signature" even with a
# perfectly valid signed URL, while a Chrome-fingerprinted client (curl_cffi
# impersonate="chrome") gets 200s for the same URL. Without curl_cffi the
# addon degrades to the existing behaviour (browser-player fallback).
try:
    from curl_cffi import requests as _curl_requests
except Exception:                                 # not installed / unsupported
    _curl_requests = None

ROOT = Path(__file__).parent
HUB_INDEX = ROOT / "episodes_index.jsonl"
TMDB_CACHE_FILE = ROOT / "tmdb_cache.json"
LOGO_FILE = ROOT / "assets" / "logo.png"
import hc_stream  # noqa: E402
import mega_stream  # noqa: E402
import mq_stream  # noqa: E402
import pentagon_stream  # noqa: E402
from hub_dedupe import prune_superseded_rows  # noqa: E402
from live_links import LiveLinks  # noqa: E402
from site_config import SITE_ROOT, is_rare_site_host  # noqa: E402
from durable_store import (  # noqa: E402
    is_configured as _durable_store_enabled,
    restore_startup_files,
    sync_local_file,
)

PORT = int(os.environ.get("PORT") or (sys.argv[1] if len(sys.argv) > 1 else 8080))
HOST = os.environ.get("HOST") or "0.0.0.0"

# ---- early listener -------------------------------------------------------
# Cold start (GitHub restore + loading the index) takes ~10s, but Fly's proxy
# gives up on a waking machine after ~8s ("PM05 / PC01 instance refused
# connection") so the first request after a sleep failed. Open the port
# immediately: /health answers at once and every other request waits (up to
# 40s) until the real server is up, then gets a 307 to the same URL, which
# players/browsers follow transparently.
_READY = threading.Event()
_early_httpd = None


def _start_early_listener():
    global _early_httpd

    class _Early(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a):
            pass

        def _go(self):
            path = self.path or "/"
            if path.split("?", 1)[0].rstrip("/") in ("/health", "/healthz", "/ping"):
                body = b'{"ok":true,"addon":"RareToons","starting":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if _READY.wait(40):
                self.send_response(307)
                self.send_header("Location", path)
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", "0")
                self.end_headers()
            else:
                self.send_response(503)
                self.send_header("Retry-After", "3")
                self.send_header("Content-Length", "0")
                self.end_headers()

        do_GET = do_HEAD = do_POST = do_OPTIONS = _go

    try:
        _early_httpd = ThreadingHTTPServer((HOST, PORT), _Early)
        _early_httpd.daemon_threads = True
        threading.Thread(target=_early_httpd.serve_forever,
                         name="early-listener", daemon=True).start()
        print(f"[addon] early listener up on {HOST}:{PORT} (warming up)",
              flush=True)
    except OSError as exc:
        _early_httpd = None
        print(f"[addon] early listener skipped: {exc}", flush=True)


def _stop_early_listener():
    global _early_httpd
    if _early_httpd is not None:
        try:
            _early_httpd.shutdown()
            _early_httpd.server_close()
        except Exception:
            pass
        _early_httpd = None


if __name__ == "__main__":
    _start_early_listener()

# Restore mutable catalog data before load_index() constructs the in-memory
# catalog. Without an external bucket, the packaged files remain the fallback.
restore_startup_files()

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")


def _env_int(name, default):
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _env_float(name, default):
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _env_flag(name, default=False):
    v = (os.environ.get(name) or "").strip().lower()
    if not v:
        return default
    return v in ("1", "true", "yes", "on")


# One knob drives every automatic refresh: catalog index, posters and stream
# links all refresh every 8 minutes (480 s). Override with AUTO_REFRESH_SECONDS.
AUTO_REFRESH_SECONDS = max(_env_int("AUTO_REFRESH_SECONDS", 8 * 60), 60)

SB_TTL = _env_int("SB_TTL", max(AUTO_REFRESH_SECONDS, 30 * 60))  # cache resolved media URLs
FAIL_TTL = _env_int("FAIL_TTL", 120)        # cache a failed resolution briefly (never 6h)
PICK_TTL = _env_int("PICK_TTL", AUTO_REFRESH_SECONDS)    # remember the resolved HLS master
RESOLVE_TIMEOUT = _env_int("RESOLVE_TIMEOUT", 6)
UPSTREAM_DOWN_WINDOW = _env_int("UPSTREAM_DOWN_WINDOW", 60)  # circuit breaker window

# ---- latency budget -------------------------------------------------------
# /stream must answer FAST. Nothing in the listing path is allowed to block
# on upstream longer than LIST_BUDGET seconds *in total* (shared deadline for
# all rows of one request).
LIST_BUDGET = _env_float("LIST_BUDGET", 2.0)
# /go/<route>/<token> resolves a fresh signed CDN URL on each play and
# redirects to it; a stale cached URL is re-probed after DIRECT_URL_MAX_AGE,
# and the addon proxy stream is the fallback. mq is unchanged.
GO_BUDGET = _env_float("GO_BUDGET", 5.0)
GO_FALLBACK_BUDGET = _env_float("GO_FALLBACK_BUDGET", 12.0)
GO_TOTAL_BUDGET = _env_float("GO_TOTAL_BUDGET", 12.0)
DIRECT_URL_MAX_AGE = _env_float("DIRECT_URL_MAX_AGE", 30.0)
# PREFETCH_ENABLED controls background MultiQuality HLS warming.
PREFETCH_ENABLED = _env_flag("PREFETCH_ENABLED", True)
# In-app MultiQuality HLS chain. Nuvio TV/Mobile need a real in-app HLS URL;
# the old default exposed the site's browser player, which either buffered
# forever on TV or opened a browser on mobile. Set MQ_INAPP_HLS=0 only when
# intentionally opting back into the browser fallback.
MQ_INAPP_HLS = _env_flag("MQ_INAPP_HLS", True)

# Live link healing. Player links in the index are re-issued by the site, so a
# stored link can answer "No file found". When one is dead the addon re-reads
# that episode's page on the website, takes the current link and remembers it
# (live_links.json). LIVE_LINK_REFRESH=0 turns the feature off.
LIVE_LINK_REFRESH = _env_flag("LIVE_LINK_REFRESH", True)
LIVE_FILE = ROOT / "live_links.json"
_LIVE = LiveLinks(
    fetch_html=lambda url: _live_fetch_html(url),
    parse_rows=lambda *a: _live_parse_rows(*a),
    identity_of=lambda row: _live_identity(row),
    hub_ttl=_env_int("LIVE_HUB_TTL", AUTO_REFRESH_SECONDS),
    fail_ttl=_env_int("LIVE_FAIL_TTL", 120),
    alias_ttl=_env_int("LIVE_ALIAS_TTL", AUTO_REFRESH_SECONDS),
    max_hubs=_env_int("LIVE_MAX_HUBS", 3),
    log=lambda msg: print(msg, flush=True),
)

# --------------------------------------------------------------------------
# TMDB config - like Stremio addons do
# --------------------------------------------------------------------------
# Built-in default key. It can still be overridden with the TMDB_API_KEY (or
# TMDB_KEY) env var, or per-user via /{key}/manifest.json or ?tmdbApiKey=
#
# TMDB is used ONLY for title logos, backdrops and text metadata. It is NEVER
# used for posters or episode thumbnails - posters come from the local
# posters.json (rareanimes.foo) / Cinemeta.
DEFAULT_TMDB_KEY = "1af06616dcbb28ff03088d87d63211f5"
TMDB_API_KEY = (
    os.environ.get("TMDB_API_KEY") or os.environ.get("TMDB_KEY")
    or DEFAULT_TMDB_KEY
).strip()
TMDB_BASE = "https://api.themoviedb.org/3"
TMDB_IMAGE_BASE = "https://image.tmdb.org/t/p/w500"
TMDB_BG_BASE = "https://image.tmdb.org/t/p/w1280"
TMDB_CACHE_TTL = 7 * 24 * 3600
TMDB_SEARCH_TTL = AUTO_REFRESH_SECONDS   # poster lookups re-check every cycle
CINEMETA_BASE = "https://v3-cinemeta.strem.io"
CINEMETA_CACHE_TTL = 7 * 24 * 3600

_tl = threading.local()
_tmdb_cache = {}
_tmdb_lock = threading.Lock()
_tmdb_cache_dirty = False
_cinemeta_cache = {}
_cinemeta_lock = threading.Lock()

def _load_tmdb_cache():
    global _tmdb_cache
    if TMDB_CACHE_FILE.exists():
        try:
            data = json.loads(TMDB_CACHE_FILE.read_text())
            _tmdb_cache = data
            now = time.time()
            expired = [k for k, (exp, _) in _tmdb_cache.items() if exp < now]
            for k in expired:
                _tmdb_cache.pop(k, None)
            print(f"[tmdb] cache loaded {len(_tmdb_cache)} entries, purged {len(expired)}", flush=True)
        except Exception as e:
            print(f"[tmdb] cache load failed: {e}", flush=True)
            _tmdb_cache = {}

def _save_tmdb_cache():
    global _tmdb_cache_dirty
    try:
        with _tmdb_lock:
            TMDB_CACHE_FILE.write_text(json.dumps(_tmdb_cache))
            _tmdb_cache_dirty = False
    except Exception as e:
        print(f"[tmdb] cache save failed: {e}", flush=True)

def _tmdb_cache_get(key):
    with _tmdb_lock:
        ent = _tmdb_cache.get(key)
        if ent and ent[0] > time.time():
            return ent[1]
        elif ent:
            _tmdb_cache.pop(key, None)
    return None

def _tmdb_cache_set(key, value, ttl=TMDB_CACHE_TTL):
    global _tmdb_cache_dirty
    with _tmdb_lock:
        _tmdb_cache[key] = (time.time() + ttl, value)
        _tmdb_cache_dirty = True
        if len(_tmdb_cache) % 20 == 0:
            threading.Thread(target=_save_tmdb_cache, daemon=True).start()

def _get_effective_tmdb_key():
    return getattr(_tl, 'tmdb_key', None) or TMDB_API_KEY

def tmdb_request(path, params=None, cache_key=None, ttl=TMDB_CACHE_TTL, timeout=2.5):
    """GET TMDB with caching. Fast timeout for offline env."""
    if cache_key:
        cached = _tmdb_cache_get(cache_key)
        if cached is not None:
            return cached
    api_key = _get_effective_tmdb_key()
    if not api_key:
        return None
    try:
        q = dict(params or {})
        q['api_key'] = api_key
        for attempt in range(2):
            try:
                r = requests.get(f"{TMDB_BASE}{path}", params=q, timeout=timeout,
                                 headers={"User-Agent": UA, "Accept": "application/json"})
                if r.status_code == 200:
                    data = r.json()
                    if cache_key:
                        _tmdb_cache_set(cache_key, data, ttl)
                    return data
                elif r.status_code in (429, 503):
                    time.sleep(0.3 + attempt * 0.3)
                    continue
                else:
                    return None
            except requests.RequestException:
                time.sleep(0.15)
        return None
    except Exception:
        return None

def tmdb_search_tv(query):
    if not query:
        return None
    ck = f"search:tv:{query.lower().strip()}"
    return tmdb_request("/search/tv", {"query": query, "include_adult": False, "language": "en-US"},
                        cache_key=ck, ttl=TMDB_SEARCH_TTL, timeout=3)

def tmdb_search_movie(query):
    if not query:
        return None
    ck = f"search:movie:{query.lower().strip()}"
    return tmdb_request("/search/movie", {"query": query, "include_adult": False, "language": "en-US"},
                        cache_key=ck, ttl=TMDB_SEARCH_TTL, timeout=3)

def tmdb_search_multi(query):
    if not query:
        return None
    ck = f"search:multi:{query.lower().strip()}"
    return tmdb_request("/search/multi", {"query": query, "include_adult": False, "language": "en-US"},
                        cache_key=ck, ttl=TMDB_SEARCH_TTL, timeout=3)

def tmdb_find_by_imdb(imdb_id):
    ck = f"find:{imdb_id}"
    return tmdb_request(f"/find/{imdb_id}", {"external_source": "imdb_id"},
                        cache_key=ck, ttl=TMDB_CACHE_TTL, timeout=3)

def tmdb_tv_details(tmdb_id):
    ck = f"tv:{tmdb_id}"
    return tmdb_request(f"/tv/{tmdb_id}", {"language": "en-US"}, cache_key=ck, timeout=3)

def tmdb_movie_details(tmdb_id):
    ck = f"movie:{tmdb_id}"
    return tmdb_request(f"/movie/{tmdb_id}", {"language": "en-US"}, cache_key=ck, timeout=3)

def tmdb_tv_external_ids(tmdb_id):
    ck = f"tv:ext:{tmdb_id}"
    return tmdb_request(f"/tv/{tmdb_id}/external_ids", {}, cache_key=ck, timeout=3)

def tmdb_movie_external_ids(tmdb_id):
    ck = f"movie:ext:{tmdb_id}"
    return tmdb_request(f"/movie/{tmdb_id}/external_ids", {}, cache_key=ck, timeout=3)

def _tmdb_image_match(display_name, type_hint):
    """Find a TMDB title for image assets without changing source metadata."""
    query = clean_display_title(display_name)
    query = re.sub(r"\bseason\s*\d+\b", " ", query, flags=re.I)
    query = re.sub(
        r"\b(hindi|tamil|telugu|dubbed|subbed|episodes?|download|hd)\b",
        " ", query, flags=re.I,
    )
    query = re.sub(r"\s+", " ", query).strip()
    if not query:
        return None

    if type_hint == "movie":
        data = tmdb_search_movie(query)
    else:
        data = tmdb_search_tv(query)
    results = (data or {}).get("results") or []
    if not results:
        return None

    normalized_query = show_key(query)
    best = max(
        results,
        key=lambda item: match_score(
            normalized_query,
            show_key(item.get("title") or item.get("name") or ""),
        ),
    )
    best_score = match_score(
        normalized_query,
        show_key(best.get("title") or best.get("name") or ""),
    )
    return best if best_score >= 0.6 else None

def tmdb_media_logo(type_hint, tmdb_id):
    """Return a TMDB title logo URL, preferring English and language-neutral art."""
    if not tmdb_id:
        return None
    media_type = "movie" if type_hint == "movie" else "tv"
    data = tmdb_request(
        f"/{media_type}/{tmdb_id}/images",
        {"include_image_language": "en,null"},
        cache_key=f"images:{media_type}:{tmdb_id}",
        timeout=3,
    )
    logos = (data or {}).get("logos") or []
    if not logos:
        return None
    logos.sort(key=lambda item: (
        0 if item.get("iso_639_1") == "en" else
        1 if item.get("iso_639_1") is None else 2
    ))
    path = logos[0].get("file_path")
    return f"{TMDB_IMAGE_BASE}{path}" if path else None

def tmdb_season_episode_thumbnails(tmdb_id, season):
    """Fetch all stills for one season in a single cached TMDB request."""
    if not tmdb_id:
        return {}
    season_number = int(season or 1)
    data = tmdb_request(
        f"/tv/{tmdb_id}/season/{season_number}",
        {"language": "en-US"},
        cache_key=f"tv:{tmdb_id}:season:{season_number}:images",
        timeout=3,
    )
    stills = {}
    for episode in (data or {}).get("episodes") or []:
        episode_number = episode.get("episode_number")
        path = episode.get("still_path")
        if episode_number is not None and path:
            stills[int(episode_number)] = f"{TMDB_IMAGE_BASE}{path}"
    return stills

def non_tmdb_poster(url):
    """Return a poster URL unless it points at TMDB's image CDN.

    TMDB is not used for posters. This also filters poster URLs that older
    versions stored in tmdb_cache.json.
    """
    if not url or not isinstance(url, str):
        return None
    if "image.tmdb.org" in url:
        return None
    return url

def tmdb_catalog_poster_url(title, type_hint, fallback=None, api_key=None,
                            public_base=None):
    """Posters no longer come from TMDB, so no lazy TMDB poster URL is built."""
    return None

def local_poster_for(display_name, key, season=None):
    """Poster from the local posters.json mapping (rareanimes.foo), if any."""
    try:
        _, url = _poster_match(display_name, key, season)
        return url
    except Exception:
        return None

def get_imdb_from_tmdb(type_hint, tmdb_id):
    try:
        if type_hint == "movie":
            ext = tmdb_movie_external_ids(tmdb_id)
        else:
            ext = tmdb_tv_external_ids(tmdb_id)
        if ext:
            return ext.get("imdb_id")
    except Exception:
        pass
    return None

def get_tmdb_from_imdb(imdb_id):
    data = tmdb_find_by_imdb(imdb_id)
    if not data:
        return None
    if data.get("movie_results"):
        mr = data["movie_results"][0]
        return ("movie", mr["id"], mr)
    if data.get("tv_results"):
        tr = data["tv_results"][0]
        return ("series", tr["id"], tr)
    return None


def cinemeta_meta(type_hint, imdb_id, timeout=2.5):
    """Fetch Cinemeta metadata for a standard IMDb ID, without an API key."""
    if type_hint not in ("series", "movie") or not re.fullmatch(r"tt\d+", imdb_id or ""):
        return None
    cache_key = (type_hint, imdb_id)
    now = time.time()
    with _cinemeta_lock:
        cached = _cinemeta_cache.get(cache_key)
        if cached and cached[0] > now:
            return cached[1]
        if cached:
            _cinemeta_cache.pop(cache_key, None)
    try:
        response = requests.get(
            f"{CINEMETA_BASE}/meta/{type_hint}/{quote(imdb_id, safe='')}.json",
            headers={"User-Agent": UA, "Accept": "application/json"},
            timeout=timeout,
        )
        if response.status_code != 200:
            return None
        payload = response.json()
        meta = payload.get("meta") if isinstance(payload, dict) else None
        if not isinstance(meta, dict) or not meta.get("name"):
            return None
        with _cinemeta_lock:
            _cinemeta_cache[cache_key] = (
                time.time() + CINEMETA_CACHE_TTL, meta
            )
        return meta
    except Exception:
        return None


def _cinemeta_enrichment(meta, imdb_id):
    """Translate Cinemeta fields into the addon's existing metadata shape."""
    if not isinstance(meta, dict):
        return None
    raw_year = meta.get("year") or meta.get("releaseInfo")
    year_match = re.search(r"\b\d{4}\b", str(raw_year or ""))
    return {
        "tmdb_id": meta.get("moviedb_id"),
        "imdb_id": meta.get("imdb_id") or imdb_id,
        "name": meta.get("name"),
        "poster": meta.get("poster"),
        "background": meta.get("background"),
        "overview": meta.get("description"),
        "year": year_match.group(0) if year_match else raw_year,
        "genres": meta.get("genres") or meta.get("genre") or [],
        "rating": meta.get("imdbRating"),
    }


def _cinemeta_poster(type_hint, imdb_id):
    """Poster from Cinemeta (never TMDB) for an IMDb id, or None."""
    meta = cinemeta_meta(type_hint, imdb_id) if imdb_id else None
    return (meta or {}).get("poster")


def enrich_show_from_tmdb(display_name, type_hint, api_key_override=None, use_network=True):
    """Search TMDB for show, return enriched dict or None. Uses cache. If use_network=False, only cache."""
    if api_key_override:
        _tl.tmdb_key = api_key_override
    try:
        # check enrich cache first
        # clean query for cache key
        q_clean = re.sub(r"(?i)\b(hindi|tamil|telugu|dubbed|episodes|season \d+|download|hd)\b", " ", display_name)
        q_clean = re.sub(r"\s+", " ", q_clean).strip()
        enrich_ck = f"enrich:{type_hint}:{show_key(display_name)}"
        cached_enrich = _tmdb_cache_get(enrich_ck)
        if cached_enrich:
            if _enrichment_matches_title(cached_enrich, display_name):
                return cached_enrich
            with _tmdb_lock:
                _tmdb_cache.pop(enrich_ck, None)

        if not use_network:
            return None

        q = q_clean
        search_res = None
        if type_hint == "movie":
            search_res = tmdb_search_movie(q)
            if not search_res or not search_res.get("results"):
                short_q = " ".join(q.split()[:4])
                if short_q != q:
                    search_res = tmdb_search_movie(short_q)
        else:
            search_res = tmdb_search_tv(q)
            if not search_res or not search_res.get("results"):
                short_q = " ".join(q.split()[:4])
                if short_q != q:
                    search_res = tmdb_search_tv(short_q)
            if not search_res or not search_res.get("results"):
                search_res = tmdb_search_multi(q)

        if not search_res or not search_res.get("results"):
            return None
        results = search_res["results"]
        best = None
        best_score = 0.0
        for r in results[:20]:
            mt = r.get("media_type")
            if type_hint == "movie" and mt and mt != "movie":
                continue
            if type_hint == "series" and mt and mt not in ("tv", None):
                continue
            result_title = r.get("title") or r.get("name")
            if not result_title:
                continue
            score = _normalized_title_similarity(display_name, result_title)
            if score > best_score:
                best, best_score = r, score
        if not best or best_score < 0.88:
            return None

        tmdb_id = best["id"]
        if type_hint == "movie" or best.get("media_type") == "movie" or "title" in best:
            details = tmdb_movie_details(tmdb_id) or best
            imdb_id = get_imdb_from_tmdb("movie", tmdb_id)
            name = details.get("title") or best.get("title") or display_name
            backdrop = details.get("backdrop_path") or best.get("backdrop_path")
            overview = details.get("overview") or best.get("overview")
            year = (details.get("release_date") or best.get("release_date") or "")[:4]
            genres = [g["name"] for g in details.get("genres", [])] if details.get("genres") else []
            rating = details.get("vote_average")
        else:
            details = tmdb_tv_details(tmdb_id) or best
            imdb_id = get_imdb_from_tmdb("series", tmdb_id)
            name = details.get("name") or best.get("name") or display_name
            backdrop = details.get("backdrop_path") or best.get("backdrop_path")
            overview = details.get("overview") or best.get("overview")
            year = (details.get("first_air_date") or best.get("first_air_date") or "")[:4]
            genres = [g["name"] for g in details.get("genres", [])] if details.get("genres") else []
            rating = details.get("vote_average")

        enriched = {
            "tmdb_id": tmdb_id,
            "imdb_id": imdb_id,
            "name": name,
            "backdrop_path": backdrop,
            "poster": None,   # TMDB is not used for posters
            "background": f"{TMDB_BG_BASE}{backdrop}" if backdrop else None,
            "overview": overview,
            "year": year,
            "genres": genres,
            "rating": rating,
            "raw": best,
            "details": details,
        }
        _tmdb_cache_set(enrich_ck, enriched, ttl=TMDB_CACHE_TTL)
        return enriched
    finally:
        if api_key_override:
            try:
                delattr(_tl, 'tmdb_key')
            except AttributeError:
                pass

# --------------------------------------------------------------------------
# name normalization / matching
# --------------------------------------------------------------------------
STOPWORDS = {
    "hindi", "tamil", "telugu", "bengali", "malayalam", "english", "dub",
    "dubbed", "subbed", "dubbedepisodes", "subbedepisodes", "episodes",
    "episode", "season", "seasons",
    "download", "watch", "hd", "fhd", "uhd", "480p", "720p", "1080p", "360p",
    "4k", "in", "the", "a", "an", "of", "and", "all", "complete", "free",
    "quality", "multi", "quality", "original", "fan", "censored", "uncut",
    "sony", "yay", "yay!", "tvrip", "rip", "x264", "h264", "ep", "eps",
    "raretoons", "raitoons", "toons", "toon", "india", "series", "new",
    "latest", "2002", "2007", "2009", "2017", "multiquality",
    "multquality", "streambeta",
}

# Title normalization runs once for every row (and again on every refresh).
# The same show/language strings repeat thousands of times in the index, so
# memoizing turns a full 19k-row reload from seconds into a fraction of a
# second - a reload happens every 8 minutes and used to freeze /stream while
# it was rebuilding the catalog under the GIL.
@lru_cache(maxsize=32768)
def strip_accents(s):
    return "".join(c for c in unicodedata.normalize("NFD", s)
                   if not unicodedata.combining(c))

@lru_cache(maxsize=32768)
def norm_text(s):
    s = strip_accents(s or "").lower()
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return s.strip()

@lru_cache(maxsize=32768)
def _base_tokens_cached(title):
    s = norm_text(title)
    s = re.sub(r"\bseason\s*\d{1,3}\b", " ", s)
    s = re.sub(r"\bs\d{1,2}\b", " ", s)
    s = re.sub(r"\bmovie\s*\d{0,2}\b", " ", s)
    s = re.sub(r"\b(?:s|ep)\s*\d{1,3}\b", " ", s)
    toks = []
    for t in s.split():
        if t in STOPWORDS or t.isdigit():
            continue
        toks.append(t)
    return tuple(toks)

def base_tokens(title):
    return list(_base_tokens_cached(title))

@lru_cache(maxsize=65536)
def show_key(title):
    raw = norm_text(title)
    # Keep the two Doraemon sequels distinct. The general title normalizer
    # drops "new" and numeric suffixes, which otherwise merges these movies
    # with Nobita's Dinosaur and Stand by Me.
    if "doraemon" in raw and "new dinosaur" in raw:
        tokens = [token for token in base_tokens(title) if token != "s"]
        return " ".join(tokens + ["new"])
    if "doraemon" in raw and "nobita" in raw and "dinosaur" in raw:
        # Normalize only this possessive title; don't rename unrelated IDs
        # that legitimately contain an "s" token after punctuation.
        return " ".join(token for token in base_tokens(title) if token != "s")
    if ("doraemon" in raw and "stand by me" in raw
            and re.search(r"\b2\b", raw)):
        return " ".join(base_tokens(title) + ["2"])
    # The site publishes the main Demon Slayer run as separate hub titles
    # (Jio Cinema, Hashira Training, and a store-only MultiQuality page).
    # Keep those as seasons of one catalog entry, while leaving the Mugen
    # Train and Infinity Castle movies as separate movie records.
    if ("demon slayer" in raw and "infinity castle" not in raw
            and "mugen train movie" not in raw):
        return "demon slayer"
    # The Shippuden subbed page is the full 500-episode run, while the
    # dubbed hubs are split into seasons 1-19. A seasonless page cannot merge
    # into the season-1 bucket, so keep it as its own catalog card.
    if ("naruto shippuden" in raw and "subbed" in raw
            and not re.search(r"\bseason\s*\d", raw)):
        return "naruto shippuden subbed"
    # Full-run seasonless pages that would otherwise be hidden behind the
    # show's Season 1 card get their own catalog key.
    if ("black clover" in raw and "subbed" in raw
            and not re.search(r"\bseason\s*\d", raw)):
        return "black clover subbed"
    if ("kochikame" in raw and "movie" not in raw
            and not re.search(r"\bseason\s*\d", raw)):
        return "kochikame complete"
    return " ".join(base_tokens(title))


CURATED_MOVIE_CATALOG_ID = "raretoons_doraemon_shinchan_movies"
CURATED_MOVIE_CATALOG_KEYS = (
    "doraemon adventures koya koya planet",
    "doraemon dinosaur yoddha",
    "doraemon gadget museum ka rahasya",
    "doraemon galaxy super express",
    "doraemon great adventure south seas",
    "doraemon jadoo mantar aur jahnoom",
    "doraemon jungle mein dungle",
    "doraemon khel khilona bhool bhulaiya",
    "doraemon nobita aur antariksh daku",
    "doraemon nobita aur birdopia ka sultan",
    "doraemon nobita aur ek jalpari",
    "doraemon nobita aur jadooi tapu",
    "doraemon nobita bana superhero",
    "doraemon nobita birth japan",
    "doraemon nobita castle undersea devil",
    "doraemon nobita chal pada antarctica",
    "doraemon nobita chala chand pe",
    "doraemon nobita dinosaur",
    "doraemon nobita dinosaur new",
    "doraemon nobita s dorabian nights",
    "doraemon nobita s earth symphony",
    "doraemon nobita explorer bow bow",
    "doraemon nobita gol gol golmaal",
    "doraemon nobita hara hara planet",
    "doraemon nobita ichi mera dost",
    "doraemon nobita jannat no",
    "doraemon nobita ki nayi duniya",
    "doraemon nobita ki universe yatra",
    "doraemon nobita kingdom robot singham",
    "doraemon nobita little space war",
    "doraemon nobita s little star wars remake",
    "doraemon nobita s sky utopia",
    "doraemon nobita steel troops",
    "doraemon nobita three magical swordsmen",
    "doraemon nobita treasure island",
    "doraemon stand by me",
    "doraemon stand by me 2",
    "doraemon toofani adventure",
    "doraemon underwater adventure",
    "doraemon yeh bhi tha nobita woh bhi tha nobita",
    "shin chan action kamen vs higure rakshas",
    "shin chan adventures henderland",
    "shin chan baku mori kung fu boys",
    "shin chan battle supernatural powers",
    "shin chan bungle jungle",
    "shin chan dark tama tama thrilling chase",
    "shin chan dreaming world",
    "shin chan golden sword",
    "shin chan himawari banegi rajkumari",
    "shin chan kaanta laga",
    "shin chan legends ninja mononoke",
    "shin chan masala story",
    "shin chan mystery tenkasu academy",
    "shin chan rakuga kingdom",
    "shin chan robot dad",
    "shin chan spy",
    "shin chan super hot spicy kasukabe dancers",
    "shin chan treasure buri buri kingdom",
    "shin chan very very tasty tasty",
    "shin chan villain aur dulhan",
)


POSTERS_FILE = ROOT / "posters.json"


def _load_poster_data():
    try:
        value = json.loads(POSTERS_FILE.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


POSTER_DATA = _load_poster_data()


def _title_season(title):
    match = re.search(r"\bseason\s*(\d{1,3})\b", title or "", re.I)
    return int(match.group(1)) if match else None


def _build_posters_by_key():
    by_key = defaultdict(list)
    for poster_title, poster_url in POSTER_DATA.items():
        by_key[show_key(poster_title)].append(
            (poster_title, poster_url, _title_season(poster_title),
             norm_text(poster_title))
        )
    return by_key


POSTERS_BY_KEY = _build_posters_by_key()
_POSTER_DATA_ID = id(POSTER_DATA)


def _poster_match(title, key, season=None):
    """Return the closest supplied poster title and URL for a catalog entry."""
    global POSTERS_BY_KEY, _POSTER_DATA_ID
    if id(POSTER_DATA) != _POSTER_DATA_ID:
        POSTERS_BY_KEY = _build_posters_by_key()
        _POSTER_DATA_ID = id(POSTER_DATA)
    query = norm_text(title)
    candidates = []
    for poster_title, poster_url, poster_season, poster_norm in POSTERS_BY_KEY.get(key, ()):
        if season is not None and poster_season not in (season, None):
            continue
        if season is None and poster_season is not None:
            continue
        score = difflib.SequenceMatcher(
            None, query, poster_norm
        ).ratio()
        candidates.append((score, poster_title, poster_url))
    if not candidates and season is not None:
        # Multi-season hubs are posted with one image ("... Season 1-6 ...",
        # recorded as season 1). Rather than leaving seasons 2..N without any
        # artwork, fall back to the show's own poster.
        for poster_title, poster_url, _, poster_norm in POSTERS_BY_KEY.get(key, ()):
            score = difflib.SequenceMatcher(None, query, poster_norm).ratio()
            candidates.append((score, poster_title, poster_url))
    if not candidates:
        return None, None
    _, poster_title, poster_url = max(candidates, key=lambda item: item[0])
    return poster_title, poster_url


def _season_card_title(raw_title, season, key):
    """Preserve the source site's title, adding a season only when absent."""
    title = re.sub(r"\s+", " ", (raw_title or "")).strip()
    if season and not _title_season(title):
        marker = re.search(
            r"\b(episodes?|hindi|tamil|telugu|dubbed|subbed|download|hd)\b",
            title, re.I,
        )
        if marker:
            title = (title[:marker.start()].rstrip()
                     + f" Season {season} " + title[marker.start():])
        else:
            title = f"{title} Season {season}"
    return title or (f"{key.title()} Season {season}" if season else key.title())


def _season_catalog_id(key, season):
    safe_key = re.sub(r"[^a-z0-9]+", "_", key)[:80].strip("_")
    return f"raretoons:{safe_key}__season_{season or 1}"


@lru_cache(maxsize=32768)
def clean_display_title(title):
    t = title or ""
    t = re.sub(r"\s*\(\s*(?:\d{4}\s+)?remake\s*\)", "", t, flags=re.I)
    t = re.sub(r"\s*[-–—]\s*Hindi Dubbed.*$", "", t, flags=re.I)
    t = re.sub(r"\s*Hindi Dubbed.*$", "", t, flags=re.I)
    t = re.sub(r"\s*\(?\d{3,4}p.*?\)?\s*$", "", t, flags=re.I)
    t = re.sub(r"\s*Episodes Download.*$", "", t, flags=re.I)
    t = re.sub(r"\s*Download HD.*$", "", t, flags=re.I)
    t = re.sub(r"\s*–\s*Rare.*$", "", t, flags=re.I)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:120]

@lru_cache(maxsize=8192)
def clean_lang(l):
    l = (l or "").strip()
    if (not l or len(l) > 25 or l[0] in "📰🍂🎞🌐🔊🎬"
            or l.lower().startswith(("watch", "stream", "default"))):
        return ""
    # "Uncut" is a real, separate release and stays in the label; only the
    # redundant "Censored" suffix is folded into plain "Hindi".
    return re.sub(r"\s*censored\s*$", "", l, flags=re.I).strip()

def match_score(query, base):
    if not query or not base:
        return 0.0
    if query == base:
        return 1.0
    qt, bt = set(query.split()), set(base.split())
    inter = qt & bt
    if qt and qt <= bt and len(qt) >= 1:
        return 0.9
    if bt and bt <= qt:
        return 0.85 if len(bt) >= 1 else 0.0
    r = difflib.SequenceMatcher(None, query, base).ratio()
    return max(r * 0.9, (len(inter) / max(len(qt), 1)) * 0.5)

# --------------------------------------------------------------------------
# index
# --------------------------------------------------------------------------
S_E_RE = re.compile(r"\bS(\d{1,2})E(\d{1,3})\b", re.I)


def _variant_add(row, src):
    """Remember one distinct (mq, ep_title, dub) source-row on `row`.

    Some hub pages carry TWO numbering schemes for the same (episode, lang)
    — e.g. an old block whose "Episode 4" video is actually season 2, plus a
    re-uploaded block with the correct season/episode files. The first row
    is not necessarily the right one, so we keep every distinct variant and
    elect at resolve time (see resolve_one).
    """
    mq = src.get("mq")
    if not mq:
        return
    dub = (src.get("dub") or "").strip()
    variants = row.setdefault("variants", [])
    for v in variants:
        if (v.get("mq") == mq
                and (v.get("dub") or "").strip() == dub):
            if not v.get("ep_title") and src.get("ep_title"):
                v["ep_title"] = src["ep_title"]
            return
    variants.append({"mq": mq,
                     "ep_title": src.get("ep_title") or "",
                     "dub": dub})


def _merge_rows(rows):
    """Deduplicate index rows per (episode, lang), merging URL fields.

    Keeps the first non-None provider/hub_url/store AND a `variants` list of
    every distinct (mq, ep_title, dub) source-row.
    """
    seen = {}
    for r in rows:
        k = (r["episode"], (r["lang"] or "").strip().lower(),
             (r.get("dub") or "").strip().lower())
        if k in seen:
            t = seen[k]
            for f in ("mq", "hc", "dlb", "mg", "mf", "pg", "hub_url", "store"):
                if not t.get(f) and r.get(f):
                    t[f] = r[f]
            if not t.get("ep_title") and r.get("ep_title"):
                t["ep_title"] = r["ep_title"]
            if not t.get("dub") and r.get("dub"):
                t["dub"] = r["dub"]
            _variant_add(t, r)
        else:
            row = dict(r)
            row.pop("wn", None)
            row.pop("sb", None)
            row.pop("store", None)
            seen[k] = row
            _variant_add(seen[k], seen[k])
    return list(seen.values())


def load_index():
    series = defaultdict(list)
    movies = defaultdict(list)
    shows = set()
    show_titles = defaultdict(list)
    season_titles = defaultdict(list)
    movie_titles = defaultdict(list)

    if HUB_INDEX.exists():
        with HUB_INDEX.open(encoding="utf-8") as index_file:
            raw_rows = [json.loads(line) for line in index_file if line.strip()]
        # The same post can be indexed under its old /hindi/ permalink, its
        # root-level permalink and comment-page copies. Their player links are
        # re-issued by the site, so older copies hold stale (broken) links and
        # - because the first row per episode wins - used to shadow the fresh
        # ones. Keep only the freshest copy of each episode/language.
        all_index_rows = raw_rows
        raw_rows = prune_superseded_rows(
            raw_rows,
            group_of=lambda r: show_key(r.get("show") or ""),
            lang_of=_row_index_language)
        try:
            # every stored link -> its episode, freshest hubs -> where to look
            _LIVE.register(all_index_rows, raw_rows)
        except Exception as exc:
            print(f"[live-link] register failed: {exc}", flush=True)
        for r in raw_rows:
            key = show_key(r["show"])
            if not key:
                continue
            show_titles[key].append(r["show"])
            # Hard guard: legacy StreamBeta/WatchNow/store fields are never
            # retained in the runtime index.
            r.pop("sb", None)
            r.pop("store", None)
            r.pop("wn", None)
            row = {
                "season": r.get("season"),
                "episode": r.get("episode"),
                "ep_title": r.get("ep_title", ""),
                "lang": _row_index_language(r),
                "dub": (r.get("dub") or "").strip(),
                "mq": r.get("mq"),
                "hc": r.get("hc"),
                "dlb": r.get("dlb"),
                "mg": r.get("mg"),
                "mf": r.get("mf"),
                "pg": r.get("pg"),
                "hub_url": r.get("hub_url"),
            }
            try:
                season_number = int(row["season"]) if row["season"] is not None else None
            except (TypeError, ValueError):
                season_number = None
            row["season"] = season_number
            if not any(row.get(f) for f in ("mq", "hc", "dlb", "mg", "mf", "pg")):
                continue   # no indexed stream prov - nothing to list
            if "movie" in r["show"].lower() and (season_number in (None, 1)) \
                    and r.get("episode") in (None, 1):
                movies[key].append(row)
                movie_titles[key].append(r["show"])
            elif season_number is not None:
                series[(key, season_number)].append(row)
                season_titles[(key, season_number)].append(r["show"])
            else:
                series[(key, 0)].append(row)
                season_titles[(key, 0)].append(r["show"])
            shows.add(key)

    # The runtime index is intentionally sourced only from
    # episodes_index.jsonl, whose parser stores WatchMultiQuality and HubCloud
    # links. WatchNow/StreamBeta/store links are never reintroduced after
    # refresh.

    series = {k: _merge_rows(v) for k, v in series.items()}
    movies = {k: _merge_rows(v) for k, v in movies.items()}
    fallback = defaultdict(list)
    for (key, season), rows in series.items():
        if season == 0:
            fallback[key].extend(rows)

    display = {}
    for key, titles in show_titles.items():
        if key == "demon slayer":
            display[key] = "Demon Slayer"
            continue
        cleaned = [clean_display_title(t) for t in titles if clean_display_title(t)]
        if not cleaned:
            display[key] = key.title()
        else:
            cnt = Counter(cleaned)
            display[key] = cnt.most_common(1)[0][0]

    movie_display = {}
    for key, titles in movie_titles.items():
        cleaned = [clean_display_title(t) for t in titles if clean_display_title(t)]
        movie_display[key] = (
            Counter(cleaned).most_common(1)[0][0] if cleaned else key.title()
        )

    season_meta = {}
    for (key, season), titles in season_titles.items():
        raw_title = Counter(titles).most_common(1)[0][0] if titles else key.title()
        season_number = season or 1
        if season == 0 and key in (
                "naruto shippuden subbed", "black clover subbed",
                "kochikame complete"):
            # Full-series/seasonless pages with their own card: keep the
            # source title, without a synthetic "Season 1" marker.
            display_title = re.sub(r"\s+", " ", raw_title or "").strip()
        else:
            display_title = _season_card_title(raw_title, season_number, key)
        _, poster_url = _poster_match(display_title, key, season_number)
        season_meta[(key, season)] = {
            "name": display_title,
            "poster": poster_url,
        }

    ep_count = Counter()
    for (key, _), rows in series.items():
        ep_count[key] += len(rows)
    for key, rows in movies.items():
        ep_count[key] += len(rows)

    return (series, movies, fallback, shows, display, movie_display,
            ep_count, season_meta)

# --------------------------------------------------------------------------
# on-demand resolvers (rareanimes)
# --------------------------------------------------------------------------
# ---- session pool (requests.Session is not thread-safe; pool keeps TLS
# ---- state warm and lets us cap concurrent connections to the player host)
_SESSIONS = []
_SESSIONS_LOCK = threading.Lock()

# circuit breaker: after connection-level failures, stop hammering upstream
# (hammering is exactly what makes Cloudflare start 403-ing/burst-blocking us)
_upstream_down_until = 0.0


def _upstream_down():
    return time.monotonic() < _upstream_down_until


def _mark_upstream_down():
    global _upstream_down_until
    _upstream_down_until = time.monotonic() + UPSTREAM_DOWN_WINDOW


def _make_session():
    s = requests.Session()
    s.headers.update({
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    })
    return s


def _checkout_session():
    with _SESSIONS_LOCK:
        if _SESSIONS:
            return _SESSIONS.pop()
    return _make_session()


def _checkin_session(s):
    with _SESSIONS_LOCK:
        if s is not None and len(_SESSIONS) < 4:
            _SESSIONS.append(s)


# Chrome-impersonated sessions (curl_cffi), used for the MultiQuality HLS
# chain whose CDN (juicy.codes) rejects plain `requests` TLS fingerprints
# with 403 "Invalid signature".
#
# Two latency fixes matter here:
#   * A POOL instead of thread-local sessions. ThreadingHTTPServer creates a
#     new thread per request, so thread-local sessions rebuilt the TLS
#     connection for every segment (2+ s each) instead of reusing it.
#   * DNS-over-HTTPS, because libcurl's own resolver can stall for 10+ s on
#     some hosts/networks (observed as a 30-60 s "starting stream" hang).
#     Set CURL_DOH_URL="" to disable it.
_CURL_POOL = []
_CURL_POOL_LOCK = threading.Lock()
_CURL_POOL_MAX = 6
_CURL_DOH_URL = (os.environ.get("CURL_DOH_URL")
                 if os.environ.get("CURL_DOH_URL") is not None
                 else "https://cloudflare-dns.com/dns-query").strip()
_CURL_DOH_DISABLED_UNTIL = 0.0


def _new_curl_session(use_doh=None):
    if _curl_requests is None:
        return None
    kwargs = {"impersonate": "chrome"}
    if use_doh is None:
        use_doh = bool(_CURL_DOH_URL) and time.time() >= _CURL_DOH_DISABLED_UNTIL
    if use_doh and _CURL_DOH_URL:
        kwargs["doh_url"] = _CURL_DOH_URL
    try:
        return _curl_requests.Session(**kwargs)
    except Exception:
        kwargs.pop("doh_url", None)
        try:
            return _curl_requests.Session(**kwargs)
        except Exception:
            return None


def _checkout_curl():
    with _CURL_POOL_LOCK:
        if _CURL_POOL:
            return _CURL_POOL.pop()
    return _new_curl_session()


def _checkin_curl(s):
    with _CURL_POOL_LOCK:
        if s is not None and len(_CURL_POOL) < _CURL_POOL_MAX:
            _CURL_POOL.append(s)


class _PooledResponse:
    """Response proxy that returns its curl session to the pool on close()."""

    def __init__(self, response, session):
        self._response = response
        self._session = session
        self._returned = False

    def __getattr__(self, name):
        return getattr(self._response, name)

    def close(self):
        if self._returned:
            return
        self._returned = True
        try:
            self._response.close()
        finally:
            _checkin_curl(self._session)


def _impersonated_session():
    """Backwards-compatible alias used by diagnostics."""
    return _checkout_curl()


def _impersonated_get(url, referer=None, timeout=None, range_header=None,
                      stream=False, allow_redirects=True):
    """GET via a pooled Chrome-impersonated session. Returns a requests-like
    response or None (not installed / request failed)."""
    global _CURL_DOH_DISABLED_UNTIL
    s = _checkout_curl()
    if s is None:
        return None
    # Keep the request headers identical to the previously working playback
    # path. curl_cffi still supplies the native Chrome TLS fingerprint, while
    # the explicit UA is required by some signed groovy media URLs.
    headers = {"User-Agent": UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    if range_header:
        headers["Range"] = range_header
    try:
        r = s.get(url, headers=headers, stream=stream,
                  timeout=timeout or RESOLVE_TIMEOUT,
                  allow_redirects=allow_redirects)
    except Exception as exc:
        _checkin_curl(s)
        msg = str(exc).lower()
        if (("resolv" in msg or "dns" in msg) and _CURL_DOH_URL
                and time.time() >= _CURL_DOH_DISABLED_UNTIL):
            # The DoH resolver itself is unreachable on this network: stop
            # using it for a while and retry this request with libcurl's own
            # resolver (the pre-existing behaviour).
            _CURL_DOH_DISABLED_UNTIL = time.time() + 600
            s2 = _new_curl_session(use_doh=False)
            if s2 is None:
                return None
            try:
                r = s2.get(url, headers=headers, stream=stream,
                           timeout=timeout or RESOLVE_TIMEOUT,
                           allow_redirects=allow_redirects)
            except Exception:
                _checkin_curl(s2)
                return None
            if stream:
                return _PooledResponse(r, s2)
            _checkin_curl(s2)
            return r
        return None
    if stream:
        return _PooledResponse(r, s)
    # Non-streaming: the body is already loaded, so the session can be
    # reused immediately (the caller reads .text/.json synchronously).
    _checkin_curl(s)
    return r


# Statuses that mean "the edge rejected this client", not "the file is gone".
# Cloudflare answers datacenter IPs (Render, AWS, ...) with these for plain
# python-requests TLS fingerprints while a Chrome-fingerprinted client passes.
_BLOCKED_STATUSES = (403, 429, 503)


def _retry_sleep(attempt):
    time.sleep(0.8 + attempt + random.random())


def _http(url, follow=True, referer="https://www.rareanimes.com/", retries=3,
          timeout=None):
    """GET with retry+backoff. 403/429/5xx are retried (Cloudflare burst
    blocks are usually transient); connection-level failures trip the
    circuit breaker so we stop hammering a blocking edge."""
    s = _checkout_session()
    req_timeout = timeout or RESOLVE_TIMEOUT
    try:
        headers = {"Referer": referer}
        last_exc = None
        for attempt in range(retries):
            try:
                r = s.get(url, allow_redirects=follow, timeout=req_timeout, headers=headers)
                if r.status_code in _BLOCKED_STATUSES:
                    # Blocked edge: retry once as Chrome (TLS fingerprint)
                    # before burning backoff sleeps on the same rejection.
                    imp = _impersonated_get(url, referer=referer,
                                            allow_redirects=follow)
                    if imp is not None and imp.status_code not in _BLOCKED_STATUSES:
                        return imp
                if r.status_code in (403, 429, 500, 502, 503, 504, 520, 521, 522, 524) \
                        and attempt < retries - 1:
                    _retry_sleep(attempt)
                    continue
                return r
            except (requests.ConnectionError, requests.Timeout) as e:
                last_exc = e
                if attempt < retries - 1:
                    _retry_sleep(attempt)
        _mark_upstream_down()
        raise last_exc or requests.ConnectionError("request failed")
    finally:
        _checkin_session(s)


def _live_fetch_html(url):
    """GET a hub page from the website. Returns text or None; never raises and
    never trips the shared circuit breaker (a slow hub page must not disable
    stream resolving)."""
    if not LIVE_LINK_REFRESH or not url:
        return None
    s = _checkout_session()
    try:
        for attempt in range(2):
            try:
                r = s.get(url, timeout=RESOLVE_TIMEOUT,
                          headers={"Referer": "https://www.rareanimes.fans/"})
            except (requests.ConnectionError, requests.Timeout):
                _retry_sleep(attempt)
                continue
            if r.status_code == 200 and "html" in (r.headers.get("content-type") or ""):
                return r.text
            if r.status_code in (403, 503):
                imp = _impersonated_get(url, referer="https://www.rareanimes.fans/")
                if imp is not None and imp.status_code == 200:
                    return imp.text
            if r.status_code in (429, 500, 502, 504, 520, 521, 522, 524):
                _retry_sleep(attempt)
                continue
            return None
        return None
    finally:
        _checkin_session(s)


def _live_parse_rows(html, hub, show, season):
    import parse_hubs   # lazy: heavy imports + keeps addon start-up unchanged
    # `fetch` lets the parser follow hubs that keep their episode links on the
    # site's store pages, so dead links of those shows can be healed too.
    return parse_hubs.parse_html(html, hub, show, season,
                                 fetch=_live_fetch_html)


def _live_identity(row):
    """(show, season, episode, language, dub) exactly as the catalog groups."""
    season = row.get("season")
    try:
        season = int(season) if season is not None else None
    except (TypeError, ValueError):
        season = None
    return (show_key(row.get("show") or ""), season, row.get("episode"),
            _row_index_language(row).strip().lower(),
            str(row.get("dub") or "").strip().lower())


def _live_save():
    try:
        tmp = str(LIVE_FILE) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(_LIVE.dump(), fh)
        os.replace(tmp, LIVE_FILE)
        sync_local_file("live_links.json")
    except Exception:
        pass


def _live_load():
    try:
        with open(LIVE_FILE, "r", encoding="utf-8") as fh:
            _LIVE.load(json.load(fh))
    except Exception:
        pass


def _live_alias(zipper):
    """Known-good replacement for a dead link (no network)."""
    return _LIVE.alias(zipper) if LIVE_LINK_REFRESH else zipper


def _heal_zipper(zipper):
    """Ask the website for the current link of the episode `zipper` belongs
    to. Returns the fresh link, or None when there is nothing newer."""
    if not LIVE_LINK_REFRESH or not zipper:
        return None
    before = _LIVE.stats["healed"]
    fresh = _LIVE.refresh(zipper)
    if _LIVE.stats["healed"] != before:
        _live_save()
    return fresh if fresh and fresh != zipper else None


_HEAL_WAIT_POOL = cf.ThreadPoolExecutor(max_workers=4,
                                        thread_name_prefix="heal-wait")


def _heal_zipper_bounded(zipper, timeout):
    """Wait at most `timeout` seconds for a fresh link.

    Slow hub fetches continue in the background and still update the alias
    cache, but a dead link can never hold a player request until the hosting
    proxy returns its own 502 page.
    """
    if not LIVE_LINK_REFRESH or not zipper or timeout <= 0:
        return None
    try:
        fut = _HEAL_WAIT_POOL.submit(_heal_zipper, zipper)
        return fut.result(timeout=timeout)
    except Exception:
        return None


# Download mirrors (mega/mediafire/zip packs) must never be treated as streams.
DOWNLOAD_HOSTS = (
    "mega.nz", "mediafire.com", "gofile.com", "1fichier.com", "dropbox.com",
    "drive.google.com", "gdrview", "gdriv.", "hugeshare", "turbobit",
    "krakenfiles", "uptobox", "dfiles", "filefactory", "pixeldrain", "dl.",
)
DOWNLOAD_EXT = (".zip", ".rar", ".7z", ".iso", ".txt", ".html", ".php", ".srt")


def _is_download_url(url):
    low = (url or "").lower().split("?")[0]
    if any(h in low for h in DOWNLOAD_HOSTS):
        return True
    if any(low.endswith(ext) for ext in DOWNLOAD_EXT):
        return True
    return False


# A zipper 302s to a player page whose URL carries the opaque file id. That
# URL is stable for the life of the link, so remembering it removes one
# upstream round trip from every re-resolve and from /hls warm-up.
_PLAYER_PAGE_TTL = _env_int("PLAYER_PAGE_TTL", 3600)
_PLAYER_PAGE_MAX = 4000
_player_page_cache = {}
_player_page_lock = threading.Lock()


def _player_page(zipper, refresh=False):
    """(page_url, file_id, html) for a zipper, with a 1h URL cache.

    `html` is only populated when the zipper answered 200 directly (no
    redirect): in that case the same response IS the player page. Returning
    only the redirect Location keeps this to ONE small upstream request -
    following the 302 used to download the whole streambeta page on every
    resolve, which was 1-2 s of the old playback start time.
    """
    now = time.time()
    if not refresh:
        with _player_page_lock:
            ent = _player_page_cache.get(zipper)
            if ent and ent[0] > now:
                return ent[1], ent[2], None
    page_url, file_id, html = zipper, None, None
    try:
        parsed_zipper = urlparse(zipper or "")
        provider_referer = (
            f"{parsed_zipper.scheme}://{parsed_zipper.netloc}/"
            if _is_current_provider_url(zipper)
            else "https://www.rareanimes.com/"
        )
        r = _http(zipper, follow=False, referer=provider_referer,
                  retries=2, timeout=5)
        loc = (r.headers.get("Location") or "").strip()
        if loc:
            page_url = urljoin(zipper, loc)
        else:
            page_url = str(r.url or zipper)
            if r.status_code == 200:
                html = r.text or ""
        file_id = parse_qs(urlparse(page_url).query).get("url", [None])[0]
        if not file_id:
            # Some redirects leave the query encoded more than once.
            m = re.search(r"[?&]url=([^&#]+)", page_url, re.I)
            if m:
                file_id = unquote(m.group(1))
        if file_id:
            file_id = unquote(file_id).strip()
    except Exception:
        pass
    with _player_page_lock:
        _player_page_cache[zipper] = (now + _PLAYER_PAGE_TTL, page_url, file_id)
        if len(_player_page_cache) > _PLAYER_PAGE_MAX:
            for k, _ in sorted(_player_page_cache.items(),
                               key=lambda kv: kv[1][0])[:1000]:
                _player_page_cache.pop(k, None)
    return page_url, file_id, html


def _is_current_provider_url(url):
    """Accept only HTTPS URLs on the current AnimetoonHindi provider hosts."""
    try:
        parsed = urlparse(url or "")
        host = (parsed.hostname or "").lower().rstrip(".")
        return (parsed.scheme.lower() == "https"
                and host in mq_stream.CURRENT_PROVIDER_HOSTS
                and not parsed.username and not parsed.password
                and parsed.port in (None, 443))
    except Exception:
        return False


# --------------------------------------------------------------------------
# media helpers
# --------------------------------------------------------------------------
VIDEO_EXT = (".mkv", ".mp4", ".webm", ".m3u8", ".mov", ".avi", ".ts", ".m4v",
             ".m4s", ".aac", ".mp3", ".fmp4", ".bin")


def _url_ext(url):
    """Container extension of a media URL/filename, '' when unknown."""
    low = (url or "").lower().split("?")[0].split("#")[0]
    for ext in VIDEO_EXT:
        if low.endswith(ext):
            return ext
    return ""


def _is_hls_url(url):
    """True when the URL points at an HLS playlist (.m3u8).

    Signed HLS URLs keep their extension before the query string, so a simple
    path check is safe (e.g. .../master.m3u8?sig=abc...).
    """
    return (url or "").lower().split("?")[0].split("#")[0].endswith(".m3u8")


# ---- JuicyCodes payload decoding ------------------------------------------
#
# The MultiQuality player page (argon.razorshell.space) no longer carries the
# HLS master URL in plain HTML: the JW-Player config (with the signed .m3u8)
# is emitted by an obfuscated  `_juicycodes("chunk"+"chunk"+...)`  call whose
# decoder lives in their player.js. The algorithm (recovered from that JS and
# verified byte-exact against it):
#
#   1. payload     = the concatenated string literal inside _juicycodes(...)
#   2. salt        = int(concat of (ord(c) - 100) for the last 3 chars)
#   3. body        = base64url-decode of payload[:-3]  (JSON-unescaped \/)
#   4. digits      = for each char of body: index in the 10-symbol alphabet
#   5. every 4-digit group g -> chr(int(g) % 1000 - salt)
#
_JUICY_ALPHABET = ("`", "%", "-", "+", "*", "$", "!", "_", "^", "=")
_JUICY_CALL_RE = re.compile(r"_juicycodes\(\s*((?:\"[^\"]*\"\s*\+?\s*)+)\)")


def _juicy_decode(payload):
    """Decode one JuicyCodes payload string to plaintext (or '')."""
    try:
        if not payload or len(payload) < 8:
            return ""
        salt = int("".join(str(ord(c) - 100) for c in payload[-3:]))
        b64 = payload[:-3].replace("_", "+").replace("-", "/")
        pad = "=" * ((-len(b64)) % 4)
        body = base64.b64decode(b64 + pad).decode("latin-1")
        digits = "".join(str(_JUICY_ALPHABET.index(c)) for c in body)
        groups = re.findall(r".{4}", digits)
        return "".join(chr(int(g) % 1000 - salt) for g in groups)
    except Exception:
        return ""


def _juicy_payloads(text):
    """Every decoded `_juicycodes("..." + "...")` blob embedded in a page."""
    out = []
    for m in _JUICY_CALL_RE.finditer(text or ""):
        chunks = re.findall(r'"([^"]*)"', m.group(1))
        decoded = _juicy_decode("".join(chunks))
        if decoded:
            out.append(decoded)
    return out


def _extract_hls_urls(text):
    """Every absolute HLS playlist URL found in a page / JS / JSON blob.

    The MultiQuality player is an HLS player, but the master URL is normally
    buried inside its script: a `hls.loadSource('...m3u8')` call, a JSON-ish
    config (`file:`, `src:`, `source:`, `url:`), a <source> tag, or a
    protocol-relative URL. JSON-escaped slashes (`\\/`) are unescaped first.
    Since the site moved to a JuicyCodes-obfuscated JW-Player config, the
    `.m3u8` often only exists inside a `_juicycodes("...")` payload - those
    are decoded and scanned too.
    """
    if not text:
        return []
    text = (text.replace("\\/", "/").replace("&amp;", "&")
                .replace("&quot;", '"').replace("&#39;", "'"))
    found = []
    for pat in (
        r"https?://[^\"'<>\\\s]+?\.m3u8[^\"'<>\\\s]*",
        r"(?<![\w:/])//[^\"'<>\\\s]+?\.m3u8[^\"'<>\\\s]*",
    ):
        for m in re.finditer(pat, text, re.I):
            u = m.group(0)
            if u.startswith("//"):
                u = "https:" + u
            u = u.rstrip(".,;)'\"")
            if _is_hls_url(u) and u not in found:
                found.append(u)
    # JuicyCodes-obfuscated player configs (the current MultiQuality player)
    for blob in _juicy_payloads(text):
        for m in re.finditer(r"https?://[^\"'<>\\\s]+?\.m3u8[^\"'<>\\\s]*",
                             blob.replace("\\/", "/"), re.I):
            u = m.group(0).rstrip(".,;)'\"")
            if _is_hls_url(u) and u not in found:
                found.append(u)
    return found


def _hls_filename(url):
    """A readable filename for an HLS URL (basename of its path)."""
    try:
        name = urlparse(url).path.rsplit("/", 1)[-1]
    except Exception:
        name = ""
    return name or "stream.m3u8"


# Remembered per-URL and per-token player-page referers for the HLS chain.
# The MultiQuality player page (argon.razorshell.space/*) is often the exact
# Referer the segment/key CDN requires; we capture it during resolve and reuse
# it (per token) when servicing every child in the chain, so strict path-based
# referer checks pass too.
_hls_referers = {}        # absolute HLS url -> exact player-page referer
_hls_chain_referer = {}   # hls token -> referer that worked for the chain

# Rewritten (same-origin) HLS playlists, cached briefly: VOD playlists are
# static text, and desktop players refetch the master + every variant
# playlist at each start/seek - serving the rewritten copy makes those
# requests instant instead of an upstream round trip each.
_HLS_PLAYLIST_TTL = 300          # seconds a rewritten playlist stays fresh
_HLS_PLAYLIST_MAX = 64           # bounded memory (~100-200KB per playlist)
_hls_playlist_cache = {}         # (token, upstream_url) -> (expires, bytes)
_hls_playlist_lock = threading.Lock()


def _hls_playlist_get(token, url):
    with _hls_playlist_lock:
        entry = _hls_playlist_cache.get((token, url))
        if not entry:
            return None
        exp, payload = entry
        if exp < time.time():
            _hls_playlist_cache.pop((token, url), None)
            return None
        return payload


def _hls_playlist_put(token, url, payload):
    with _hls_playlist_lock:
        _hls_playlist_cache[(token, url)] = (time.time() + _HLS_PLAYLIST_TTL,
                                             payload)
        while len(_hls_playlist_cache) > _HLS_PLAYLIST_MAX:
            _hls_playlist_cache.pop(next(iter(_hls_playlist_cache)))


def _warm_hls_variants(token, master_url, payload_text):
    """Pre-fetch + cache the variant playlists a master names.

    Desktop players (libmpv/ffmpeg - Stremio Desktop) fetch EVERY variant
    playlist before starting playback, so warming them right after the
    master is served removes 2-3 sequential upstream round trips from the
    player's start path. Failures are silent: the player's own request then
    takes the normal uncached path."""
    try:
        prefix = f"/hls/{token}/u/"
        kids = []
        for line in payload_text.splitlines():
            line = line.strip()
            if line.startswith(prefix) and line.endswith(".m3u8"):
                b64 = line[len(prefix):-len(".m3u8")]
                child = _unb64url(b64)
                if child and child != master_url and child not in kids:
                    kids.append(child)
        if not kids:
            return
        with _hls_referers_lock:
            ref = _hls_chain_referer.get(token) or _hls_referers.get(master_url)

        def _warm_one(child):
            # Share the exact cache/single-flight path used by player requests;
            # otherwise the player can duplicate this still-running fetch.
            _fetch_hls_playlist(child, token, ref)

        # Variants are independent: fetch them concurrently. Desktop players
        # ask for every variant immediately after the master, so doing this
        # one-by-one left 2-3 of them cold on the start path.
        threads = [threading.Thread(target=_warm_one, args=(child,),
                                    daemon=True, name="hls-warm-child")
                   for child in kids[:4]]
        for t in threads:
            t.start()
        warm_deadline = time.time() + 6
        for t in threads:
            t.join(timeout=max(0.1, warm_deadline - time.time()))
    except Exception:
        pass


# HLS CDNs either accept a plain client (fast) or validate the TLS
# fingerprint (juicy.codes) and answer plain `requests` with a synthetic 403.
# Probe once per host, remember the answer, and never spend curl_cffi's slow
# TLS/DNS setup on a host that does not need it.
_hls_fetch_mode = {}
_HLS_FETCH_MODE_TTL = 900
# RLock: prefetch warms variants from worker threads that may also call this.
_hls_fetch_mode_lock = threading.RLock()
# One upstream fetch per playlist: the background warm-up and the player's
# own request share it instead of racing (key -> threading.Event).
_hls_fetch_inflight = {}
_hls_fetch_inflight_lock = threading.Lock()


def _remember_hls_mode(host, mode):
    with _hls_fetch_mode_lock:
        _hls_fetch_mode[host] = (time.time() + _HLS_FETCH_MODE_TTL, mode)
        if len(_hls_fetch_mode) > 512:
            now = time.time()
            for k, (exp, _) in list(_hls_fetch_mode.items()):
                if exp < now:
                    _hls_fetch_mode.pop(k, None)


def _hls_plain_get(url, referer=None, range_header=None, timeout=None):
    headers = {"User-Agent": UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    if range_header:
        headers["Range"] = range_header
    session = _checkout_session()
    try:
        response = session.get(
            url, headers=headers, stream=True,
            timeout=(3.5, timeout or RESOLVE_TIMEOUT),
            allow_redirects=True)
    except Exception:
        _checkin_session(session)
        raise
    original_close = response.close
    released = [False]
    release_lock = threading.Lock()

    def _close_and_return_session():
        with release_lock:
            if released[0]:
                return
            released[0] = True
        try:
            original_close()
        finally:
            _checkin_session(session)

    response.close = _close_and_return_session
    return response


def _fetch_hls_upstream(url, referer=None, range_header=None, timeout=None,
                        deadline=None):
    """Fetch one HLS chain resource with the fastest method that works.

    Returns (response, used_referer), or (None, None). The known
    Chrome-fingerprint CDNs use impersonation first; other hosts try plain
    requests first (fast, and avoids curl_cffi's multi-second DNS setup).

    `deadline` caps the WHOLE ladder, so a dead CDN degrades in seconds
    instead of spending a full timeout per referer. That was a 30-60 s
    "starting stream" stall on the /hls route.
    """
    host = (urlparse(url).netloc or "").lower()
    now = time.time()
    mode = None
    with _hls_fetch_mode_lock:
        ent = _hls_fetch_mode.get(host)
        if ent and ent[0] > now:
            mode = ent[1]
    refs = []
    for ref in (referer, None, "https://argon.razorshell.space/",
                "https://www.rareanimes.com/",
                "https://animetoonhindi.com/"):
        if ref in refs:
            continue
        refs.append(ref)
    imp_timeout = min(timeout or 6.0, 6.0)
    if deadline is None:
        deadline = time.time() + (timeout or RESOLVE_TIMEOUT) + 2
    else:
        deadline = min(deadline, time.time() + (timeout or RESOLVE_TIMEOUT) + 2)
    imp_attempts = [0]
    # Known Chrome-fingerprint CDNs (juicy.codes platform). Trying plain
    # first there only burns a round trip on every first request.
    known_imp = any(x in host for x in
                    ("juicy.codes", "groovy.monster", "razorshell"))
    force_imp = mode == "imp" or (mode is None and known_imp)

    def _try_imp(ref):
        # At most two impersonated attempts for a whole fetch: a host that
        # validates TLS usually tells us on the first one, and repeating a
        # 5-second curl/DNS stall for every referer made /hls start in ~1 min
        # when the CDN was not reachable.
        if imp_attempts[0] >= 2 or time.time() > deadline:
            return None
        imp_attempts[0] += 1
        ir = _impersonated_get(url, referer=ref, range_header=range_header,
                               stream=True, timeout=imp_timeout)
        if ir is not None and ir.status_code in (200, 206):
            _remember_hls_mode(host, "imp")
            return ir
        if ir is not None:
            try:
                ir.close()
            except Exception:
                pass
        return None

    if force_imp:
        ir = _try_imp(referer)
        if ir is not None:
            return ir, referer
        if known_imp:
            # This CDN answers 403 to every plain request. Spend ONE plain
            # sanity request, then fail fast (the caller degrades to the
            # browser player instead of making the user wait).
            if time.time() < deadline:
                try:
                    r = _hls_plain_get(url, referer, range_header, timeout)
                    if r.status_code in (200, 206):
                        _remember_hls_mode(host, "plain")
                        return r, referer
                    r.close()
                except Exception:
                    pass
            return None, None
    for ref in refs:
        if time.time() > deadline:
            break
        try:
            r = _hls_plain_get(url, ref, range_header, timeout)
        except Exception:
            continue
        if r.status_code in (200, 206):
            _remember_hls_mode(host, "plain")
            return r, ref
        if r.status_code in (401, 403, 429, 503):
            try:
                r.close()
            except Exception:
                pass
            ir = _try_imp(ref)
            if ir is not None:
                return ir, ref
            continue
        try:
            r.close()
        except Exception:
            pass
    return None, None


# --------------------------------------------------------------------------
# HLS segment buffering (seek / stall fixes)
#
# Segments used to be streamed straight from upstream with no retry: a single
# dropped connection or slow CDN hop gave the player a truncated or failed
# segment (stall), and every seek paid a full cold upstream fetch. Now:
#   * a media playlist registers its segment order, so after a segment is
#     served the next few are fetched ahead into a small in-memory cache;
#   * known segments are fetched whole with retries (never half a segment),
#     joined across concurrent requests, and served with correct Range/206.
# Tune with HLS_PREFETCH (segments ahead, 0 disables), HLS_SEG_CACHE_MB.
_HLS_PREFETCH = max(_env_int("HLS_PREFETCH", 3), 0)
_HLS_SEG_CACHE_BYTES = max(_env_int("HLS_SEG_CACHE_MB", 256), 8) * 1024 * 1024
_HLS_SEG_MAX = 48 * 1024 * 1024          # larger bodies are streamed instead
_HLS_SEG_TTL = 900
_HLS_SEG_JOIN_WAIT = max(_env_float("HLS_SEG_JOIN_WAIT", 0.5), 0.2)
_HLS_START_SEG_JOIN_WAIT = max(
    _env_float("HLS_START_SEG_JOIN_WAIT", 0.5), _HLS_SEG_JOIN_WAIT)
_hls_seg_order = {}        # abs seg url -> (list of urls, index)
_hls_seg_cache = {}        # abs seg url -> (expires, bytes, ctype)
_hls_seg_bytes = [0]
_hls_seg_inflight = {}     # abs seg url -> threading.Event
_hls_seg_lock = threading.Lock()
_hls_seg_pool = cf.ThreadPoolExecutor(max_workers=4,
                                      thread_name_prefix="hls-seg")


def _hls_register_segments(text, base_url):
    """Remember the order of a media playlist's segments (and init maps)."""
    if "#EXT-X-STREAM-INF" in text or "#EXT-X-BYTERANGE" in text:
        return []
    urls = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith("#"):
            if s.upper().startswith("#EXT-X-MAP"):
                m = re.search(r'URI\s*=\s*["\']([^"\']+)["\']', s, re.I)
                if m:
                    urls.append(urljoin(base_url, m.group(1)))
            continue
        urls.append(urljoin(base_url, s))
    if not urls:
        return []
    with _hls_seg_lock:
        for i, u in enumerate(urls):
            _hls_seg_order[u] = (urls, i)
        while len(_hls_seg_order) > 20000:
            _hls_seg_order.pop(next(iter(_hls_seg_order)))
    return urls


def _hls_seg_cache_get(url):
    with _hls_seg_lock:
        e = _hls_seg_cache.get(url)
        if not e:
            return None
        if e[0] < time.time():
            _hls_seg_cache.pop(url, None)
            _hls_seg_bytes[0] -= len(e[1])
            return None
        return e[1], e[2]


def _hls_seg_cache_put(url, data, ctype):
    with _hls_seg_lock:
        old = _hls_seg_cache.pop(url, None)
        if old:
            _hls_seg_bytes[0] -= len(old[1])
        _hls_seg_cache[url] = (time.time() + _HLS_SEG_TTL, data, ctype)
        _hls_seg_bytes[0] += len(data)
        while _hls_seg_bytes[0] > _HLS_SEG_CACHE_BYTES and _hls_seg_cache:
            k = next(iter(_hls_seg_cache))
            _hls_seg_bytes[0] -= len(_hls_seg_cache.pop(k)[1])


def _hls_fetch_segment(url, token, wait=True):
    """Whole segment as (bytes, ctype), cached + de-duplicated, or None."""
    hit = _hls_seg_cache_get(url)
    if hit:
        return hit
    with _hls_seg_lock:
        ev = _hls_seg_inflight.get(url)
        mine = ev is None
        if mine:
            ev = _hls_seg_inflight[url] = threading.Event()
    if not mine:
        if not wait:
            return None
        # Bound the startup join so a slow background warm does not hold the
        # player before it can open its own segment request.
        with _hls_seg_lock:
            order = _hls_seg_order.get(url)
            is_first = bool(order and order[1] <= 1)
        ev.wait(_HLS_START_SEG_JOIN_WAIT if is_first else _HLS_SEG_JOIN_WAIT)
        return _hls_seg_cache_get(url)
    try:
        with _hls_referers_lock:
            ref = _hls_chain_referer.get(token) or _hls_referers.get(url)
        for attempt in range(3):
            r = None
            try:
                r, used = _fetch_hls_upstream(
                    url, referer=ref, timeout=RESOLVE_TIMEOUT,
                    deadline=time.time() + 12)
                if r is None or r.status_code != 200:
                    # a 206 here means a BYTERANGE-style partial: not a whole
                    # segment, leave it to the streaming path
                    if r is not None and r.status_code == 206:
                        return None
                    continue
                if used:
                    with _hls_referers_lock:
                        _hls_chain_referer[token] = used
                clen = r.headers.get("Content-Length")
                if clen and clen.isdigit() and int(clen) > _HLS_SEG_MAX:
                    return None
                buf = bytearray()
                for chunk in r.iter_content(chunk_size=256 * 1024):
                    buf += chunk
                    if len(buf) > _HLS_SEG_MAX:
                        return None
                if clen and clen.isdigit() and len(buf) != int(clen):
                    continue            # truncated: fetch it again
                if not buf:
                    continue
                ctype = r.headers.get("Content-Type") or ""
                if not ctype or "text" in ctype.lower() \
                        or "octet-stream" in ctype.lower():
                    ctype = CONTENT_TYPES.get(_url_ext(url),
                                              "application/octet-stream")
                data = bytes(buf)
                _hls_seg_cache_put(url, data, ctype)
                return data, ctype
            except Exception:
                continue
            finally:
                try:
                    if r is not None:
                        r.close()
                except Exception:
                    pass
        return None
    finally:
        with _hls_seg_lock:
            _hls_seg_inflight.pop(url, None)
        ev.set()


def _hls_tee_segment(handler, url, token):
    """Cold segment (seek): send each chunk to the player AS IT ARRIVES while
    filling the cache, instead of downloading the whole segment first.

    Returns True when the response was served, False when nothing was sent
    yet (caller falls back to the buffered path). Only plain whole-segment
    GETs with a known Content-Length are streamed this way.
    """
    with _hls_seg_lock:
        if url in _hls_seg_inflight:
            return False                 # someone is already fetching: join
        ev = _hls_seg_inflight[url] = threading.Event()
    r = None
    sent = False
    try:
        with _hls_referers_lock:
            ref = _hls_chain_referer.get(token) or _hls_referers.get(url)
        r, used = _fetch_hls_upstream(url, referer=ref, timeout=RESOLVE_TIMEOUT,
                                      deadline=time.time() + 8)
        if r is None or r.status_code != 200:
            return False
        clen = r.headers.get("Content-Length")
        if not (clen and clen.isdigit()) or int(clen) > _HLS_SEG_MAX \
                or int(clen) == 0:
            return False
        total = int(clen)
        if used:
            with _hls_referers_lock:
                _hls_chain_referer[token] = used
        ctype = r.headers.get("Content-Type") or ""
        if not ctype or "text" in ctype.lower() or "octet-stream" in ctype.lower():
            ctype = CONTENT_TYPES.get(_url_ext(url), "application/octet-stream")
        handler.send_response(200)
        handler.send_header("Content-Type", ctype)
        handler.send_header("Content-Length", str(total))
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Access-Control-Allow-Origin", "*")
        handler.send_header("Access-Control-Expose-Headers", "*")
        handler.send_header("Cache-Control", "no-store")
        handler.send_header("X-Accel-Buffering", "no")
        handler.send_header("X-Accel-Expires", "0")
        handler.send_header("Connection", "close")
        handler.end_headers()
        sent = True          # headers are out: the response is committed
        _hls_prefetch_after(url, token)
        buf = bytearray()
        client_ok = True
        for chunk in r.iter_content(chunk_size=128 * 1024):
            if not chunk:
                continue
            buf += chunk
            if client_ok:
                try:
                    handler.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    client_ok = False     # player seeked away: keep caching
        if len(buf) == total:
            _hls_seg_cache_put(url, bytes(buf), ctype)
        return True
    except Exception:
        return sent          # never start a second response on this socket
    finally:
        try:
            if r is not None:
                r.close()
        except Exception:
            pass
        with _hls_seg_lock:
            _hls_seg_inflight.pop(url, None)
        ev.set()


_hls_cur_pos = {}          # playlist key (first segment url) -> index being played


def _hls_prefetch_job(url, token, key, idx, n):
    """Background prefetch that gives up if the player has moved on (seek):
    stale jobs would otherwise keep eating CDN bandwidth that the segment
    the player is waiting for right now needs."""
    cur = _hls_cur_pos.get(key, 0)
    if not (cur < idx <= cur + n):
        return None
    return _hls_fetch_segment(url, token, False)


def _hls_prefetch_after(url, token, count=None):
    """Fetch the segments that follow `url` in the background."""
    n = _HLS_PREFETCH if count is None else count
    if n <= 0:
        return
    with _hls_seg_lock:
        ent = _hls_seg_order.get(url)
    if not ent:
        return
    urls, i = ent
    key = urls[0]
    _hls_cur_pos[key] = i
    if len(_hls_cur_pos) > 2000:
        _hls_cur_pos.pop(next(iter(_hls_cur_pos)), None)
    for off, nxt in enumerate(urls[i + 1:i + 1 + n], start=1):
        if _hls_seg_cache_get(nxt):
            continue
        try:
            _hls_seg_pool.submit(_hls_prefetch_job, nxt, token, key, i + off, n)
        except RuntimeError:
            return


def _hls_is_known_segment(url):
    with _hls_seg_lock:
        return url in _hls_seg_order


def _hls_mark_current(url):
    """Move the playlist cursor immediately when a seek request arrives."""
    with _hls_seg_lock:
        ent = _hls_seg_order.get(url)
    if not ent:
        return
    urls, idx = ent
    _hls_cur_pos[urls[0]] = idx


def _fetch_hls_child(url, referer=None):
    """Fetch one HLS resource for warming. Returns a 200/206 response or None."""
    r, _ = _fetch_hls_upstream(url, referer=referer)
    return r
_hls_referers_lock = threading.Lock()


# Player pages usually fetch their source list from a small JSON endpoint
# (e.g. /api/..., /player/..., /source.json) which the HTML references.  Only
# fetch a bounded number of same-page candidates that actually look like data
# endpoints - never random URLs - and only when the page itself names them.
_HLS_API_HINT = re.compile(
    r"(?i)(api|source|player|config|embed|stream|hls|media|json|get)")
_HLS_ASSET_EXT = (".js", ".css", ".png", ".jpg", ".jpeg", ".webp", ".gif",
                  ".ico", ".svg", ".woff", ".woff2", ".mp4", ".mkv")
_MAX_HLS_CONFIG_FETCHES = _env_int("MAX_HLS_CONFIG_FETCHES", 2)


def _scan_page_endpoints(page_url, html):
    """Look for an HLS URL inside the small API/config endpoints the player
    page itself references (bounded, data-driven, same host where possible)."""
    if not html:
        return []
    cands = []
    for m in re.finditer(r"https?://[^\"'<>\\\s]+", html, re.I):
        u = m.group(0).rstrip(".,;)'\"")
        low = u.lower()
        if not _HLS_API_HINT.search(u):
            continue
        if low.endswith(_HLS_ASSET_EXT) or _is_download_url(u) or "m3u8" in low:
            continue
        if u not in cands:
            cands.append(u)
    found = []
    for u in cands[:_MAX_HLS_CONFIG_FETCHES]:
        try:
            rr = _http(u, retries=1)
            found = _extract_hls_urls(rr.text or "")
        except Exception:
            continue
        if found:
            return found
    return found


def _resolve_mq_hls(zipper, provider_res=None):
    """MultiQuality player -> in-app HLS streams.

    The site's MultiQuality entry is a browser-only, multi-quality *HLS*
    player (argon.razorshell.space): the zipper JSON normally carries the
    direct file servers, but the quality switcher (1080p/720p/480p...) plays
    an HLS master playlist.  When the provider payload has no playable source
    we therefore scrape the player page itself and expose the HLS master:

      1. re-use HLS sources the provider payload already contains;
      2. follow the zipper redirect to the player page, then extract every
         `.m3u8` URL from its HTML/JS (and from data endpoints it names);
      3. return them as ordinary sources (`hls: True`) that Stremio can play
         in-app instead of opening the browser tab.

    Returns {"sources": [...]} or None.
    """
    zipper = mq_stream.normalize_provider_url(zipper)
    # 1. The provider/StreamBeta payload may already expose HLS masters.
    for src in list((provider_res or {}).get("sources") or []):
        if _is_hls_url(src.get("url")):
            return {"sources": [dict(src)]}

    # 2. Locate the player page from the zipper redirect. The redirect URL is
    #    cached by _player_page(), so repeat plays and HLS prefetch skip this
    #    upstream round trip entirely.
    loc = ""
    html_direct = None
    try:
        page_url_cached, _, html_direct = _player_page(zipper)
        if page_url_cached and page_url_cached != zipper:
            loc = page_url_cached
    except Exception:
        loc = ""
    pages = []
    if loc:
        pages.append(loc)
        m = re.search(r"multiquality/?\?url=([A-Za-z0-9]+)", loc, re.I)
        if m:
            pages.append(f"https://argon.razorshell.space/embed/{m.group(1)}")
    elif html_direct:
        # The zipper answered with the player page itself (no redirect).
        pages.append(zipper)
    pages = [p for p in dict.fromkeys(pages)
             if p.startswith(("http://", "https://"))]
    # Only scrape the HLS player when the redirect actually lands on the
    # MultiQuality player.
    if not any(p.lower().find(x) >= 0 for p in pages
               for x in ("razorshell", "multiquality", "multi-quality",
                         "quality", "/embed/")):
        return None

    found = []
    page_url = ""
    for page_url in pages:
        if page_url == zipper and html_direct:
            html = html_direct
        else:
            try:
                rr = _http(page_url, follow=True, retries=2, timeout=5)
                html = rr.text or ""
            except Exception:
                continue
        found = _extract_hls_urls(html)
        if not found:
            found = _scan_page_endpoints(page_url, html)
        if found:
            break

    if not found:
        return None
    sources = []
    for u in found[:12]:
        src = {"url": u, "server": "", "filename": _hls_filename(u),
               "hls": True}
        if page_url:
            src["referer"] = page_url
            # Remember the exact player-page referer per HLS URL so the
            # /hls handler and the playback probe can replay it.
            with _hls_referers_lock:
                _hls_referers[u] = page_url
        sources.append(src)
    return {"sources": sources}


# ---- MultiQuality HLS: cached resolution + background warm-up -------------
# The /hls route is the default native card. Resolving its master used to
# cost a full provider resolve plus a player-page scrape on EVERY first play.
# Keep the resolved result here, dedupe concurrent resolves, and let the
# stream listing warm the same chain in the background so the click path is
# mostly cache reads.
_hls_source_cache = {}
_hls_source_lock = threading.Lock()
_hls_source_resolving = {}
_hls_prefetch_pool = cf.ThreadPoolExecutor(max_workers=4,
                                           thread_name_prefix="hls-warm")
_hls_prefetched = {}
_hls_prefetched_lock = threading.Lock()
_HLS_PREFETCH_TTL = 90
_HLS_PREFETCH_RETRY_COOLDOWN = max(
    _env_int("HLS_PREFETCH_RETRY_COOLDOWN", 10), 1)


def _mq_hls_sources(zipper, wait=8.0):
    """Resolved HLS sources for a zipper, deduped and cached (blocking)."""
    if not zipper:
        return []
    now = time.time()
    with _hls_source_lock:
        ent = _hls_source_cache.get(zipper)
        if ent and ent[0] > now:
            return list(ent[1])
    with _hls_source_lock:
        event = _hls_source_resolving.get(zipper)
        owner = event is None
        if owner:
            event = threading.Event()
            _hls_source_resolving[zipper] = event
    if not owner:
        event.wait(wait)
        with _hls_source_lock:
            ent = _hls_source_cache.get(zipper)
        return list(ent[1]) if ent else []
    try:
        try:
            res = _resolve_mq_hls(zipper)
        except Exception:
            res = None
        srcs = list((res or {}).get("sources") or [])
        ttl = SB_TTL if srcs else FAIL_TTL
        with _hls_source_lock:
            _hls_source_cache[zipper] = (now + ttl, srcs)
            if len(_hls_source_cache) > 3000:
                for k, (exp, _) in list(_hls_source_cache.items()):
                    if exp < now:
                        _hls_source_cache.pop(k, None)
        return srcs
    finally:
        with _hls_source_lock:
            _hls_source_resolving.pop(zipper, None)
        event.set()


def _hls_playlist_wait(token, url, seconds=None):
    """Join an in-flight fetch of this playlist; return it when it lands.

    The listing warms the chain in the background while the player is often
    already asking for the very same playlist. Waiting for that fetch costs
    nothing extra and saves a duplicate upstream round trip (~1-2 s).
    """
    key = (token, url)
    with _hls_fetch_inflight_lock:
        ev = _hls_fetch_inflight.get(key)
    if ev is None:
        return None
    ev.wait(seconds if seconds is not None else
            _env_int("HLS_JOIN_BUDGET", 3))
    return _hls_playlist_get(token, url)


def _fetch_hls_playlist_now(url, token, referer=None):
    """Fetch + rewrite + cache one playlist. Returns the payload or None."""
    r, used_ref = _fetch_hls_upstream(
        url, referer=referer,
        deadline=time.time() + _env_int("HLS_FETCH_BUDGET", 8))
    if r is None:
        return None
    if used_ref:
        # Children of this token must replay the referer that worked for the
        # master; otherwise a warmed playlist is followed by 403 segments.
        with _hls_referers_lock:
            _hls_chain_referer[token] = used_ref
            _hls_referers[url] = used_ref
    try:
        if r.status_code not in (200, 206):
            return None
        body = b""
        for chunk in r.iter_content(chunk_size=256 * 1024):
            body += chunk
            if len(body) > 8 * 1024 * 1024:
                break
        if not body.lstrip().startswith(b"#EXTM3U"):
            return None
        text = body.decode("utf-8", "replace")
        # Register and warm the first media resources while the playlist is
        # still being fetched in the background. This removes the first cold
        # segment/init-map request from the user's start path.
        segments = _hls_register_segments(text, url)
        if segments and _HLS_PREFETCH:
            # One TS segment is enough for the first frame; fMP4 also needs
            # its init map, so warm that plus the first media segment.
            warm_count = 2 if "#EXT-X-MAP" in text.upper() else 1
            for segment in segments[:min(warm_count, _HLS_PREFETCH)]:
                if _hls_seg_cache_get(segment) is None:
                    try:
                        _hls_seg_pool.submit(
                            _hls_fetch_segment, segment, token, False)
                    except RuntimeError:
                        break
        payload = _rewrite_hls_manifest(text, url, f"/hls/{token}/u/").encode("utf-8")
        _hls_playlist_put(token, url, payload)
        return payload
    except Exception:
        return None
    finally:
        try:
            r.close()
        except Exception:
            pass


def _fetch_hls_playlist(url, token, referer=None):
    """Fetch one playlist, sharing the work with any concurrent caller.

    The listing's warm-up and the player's own request routinely collide on
    the same URL; the second one now waits for the first instead of paying
    for a second upstream round trip.
    """
    cached = _hls_playlist_get(token, url)
    if cached is not None:
        return cached
    key = (token, url)
    with _hls_fetch_inflight_lock:
        ev = _hls_fetch_inflight.get(key)
        owner = ev is None
        if owner:
            ev = threading.Event()
            _hls_fetch_inflight[key] = ev
    if not owner:
        ev.wait(_env_int("HLS_JOIN_BUDGET", 3))
        return _hls_playlist_get(token, url)
    try:
        return _fetch_hls_playlist_now(url, token, referer)
    finally:
        with _hls_fetch_inflight_lock:
            _hls_fetch_inflight.pop(key, None)
        ev.set()


def _prefetch_hls_once(zipper):
    """Resolve, cache and warm the MultiQuality chain for `zipper`."""
    srcs = _mq_hls_sources(zipper)
    if not srcs:
        return False
    target = (srcs[0] or {}).get("url")
    if not target:
        return False
    token = _token_for(zipper, 0)
    payload = _fetch_hls_playlist(target, token,
                                  referer=(srcs[0] or {}).get("referer"))
    if not payload:
        return False
    try:
        _warm_hls_variants(token, target, payload.decode("utf-8", "replace"))
    except Exception:
        pass
    with _resolver_lock:
        _pick_cache[(zipper, 0)] = (time.time() + PICK_TTL, target)
    return True


def _prefetch_hls_job(zipper, scheduled_at):
    """Keep successful warms debounced; retry failed warms after a short cooldown."""
    try:
        warmed = _prefetch_hls_once(zipper)
    except Exception:
        warmed = False
    if warmed:
        return
    retry_marker = (time.time() - _HLS_PREFETCH_TTL
                    + _HLS_PREFETCH_RETRY_COOLDOWN)
    with _hls_prefetched_lock:
        # Do not let a late failed task clear a newer warm scheduled meanwhile.
        if _hls_prefetched.get(zipper) == scheduled_at:
            _hls_prefetched[zipper] = retry_marker


def prefetch_hls(zipper):
    """Warm the first-play path after a stream list is built (debounced)."""
    if not zipper or not MQ_INAPP_HLS:
        return
    now = time.time()
    with _hls_prefetched_lock:
        last = _hls_prefetched.get(zipper)
        if last and last > now - _HLS_PREFETCH_TTL:
            return
        _hls_prefetched[zipper] = now
        if len(_hls_prefetched) > 4000:
            for k, ts in list(_hls_prefetched.items()):
                if ts < now - _HLS_PREFETCH_TTL:
                    _hls_prefetched.pop(k, None)
    try:
        _hls_prefetch_pool.submit(_prefetch_hls_job, zipper, now)
    except RuntimeError:
        with _hls_prefetched_lock:
            if _hls_prefetched.get(zipper) == now:
                _hls_prefetched.pop(zipper, None)


_ADDON_DISPLAY = "RareToons"     # manifest brand (full name is long)

def _text_field(item, keys):
    """Return the first useful text value from a source metadata mapping."""
    if not isinstance(item, dict):
        return ""
    for key in keys:
        value = item.get(key)
        if isinstance(value, str) and value.strip():
            return re.sub(r"\s+", " ", value.strip())
    return ""


def _source_audio(source, fallback="Hindi"):
    """Audio/dub label, falling back to the episode language."""
    return (_text_field(source, (
        "audio", "audio_language", "audioLanguage", "language",
        "lang", "dub", "dubbed",
    )) or re.sub(r"\s+", " ", str(fallback or "").strip()) or "Hindi")


def _is_provider_source_label(value):
    """Reject resolver/host labels when a source field is mistaken for a studio."""
    text = re.sub(r"\s+", " ", str(value or "")).strip().lower()
    return any(re.search(pattern, text) for pattern in (
        r"\bwatch\s*now\b", r"\bhub\s*cloud\b", r"\bstream\s*beta\b",
        r"\bdl\s*beta\b", r"\bstreamtape\b",
        r"\bvidstream\b", r"\bvidcloud\b",
    ))


def _source_studio(source, fallback=None):
    """Provider/studio label carried by the upstream source, if any."""
    source_label = _text_field(source, (
        "studio", "provider", "publisher", "network", "production",
        "cdn", "host",
    ))
    for candidate in (source_label, fallback):
        candidate = re.sub(r"\s+", " ", str(candidate or "")).strip()
        if candidate and not _is_provider_source_label(candidate):
            return candidate
    return _ADDON_DISPLAY


@lru_cache(maxsize=32768)
def _store_language(page_title):
    """Infer the audio label for a store-only row.

    Store archive pages do not carry the language on each anchor, so the old
    loader used an empty language.  That created a second, unrelated row
    instead of merging a store WatchMultQuality link with the hub's Hindi
    row (Demon Slayer S02 was the visible example).
    """
    text = re.sub(r"\s+", " ", str(page_title or "")).strip()
    low = text.lower()
    labels = ("hindi", "tamil", "telugu", "english", "japanese",
              "malayalam", "bengali", "kannada", "marathi", "punjabi")
    found = [label for label in labels if re.search(rf"\b{label}\b", low)]
    if len(found) > 1 or "multi audio" in low or "dual audio" in low:
        return "Multi Audio"
    if found:
        return found[0].title()
    return "Default"


@lru_cache(maxsize=32768)
def _clean_index_language(value, show_title=""):
    """Keep provider fragments out of the displayed audio-language label.

    A few movie rows were scraped from provider text like
    ``[ HubCloud ]`` instead of a real language. Treat that
    fragment as missing metadata and recover the language from the title.
    """
    candidate = clean_lang(value)
    low = candidate.lower()
    looks_like_provider = (
        "hubcloud" in low
        or "streambeta" in low
        or "dlbeta" in low
        or "mediafire" in low
        or low == "mega"
    )
    if candidate and not looks_like_provider:
        return candidate
    inferred = _store_language(show_title)
    return "" if inferred == "Default" else inferred


def _row_index_language(row):
    """Keep distinct Untouched/Multi Audio releases from being merged."""
    value = row.get("lang")
    title = re.sub(r"\s+", " ", str(row.get("ep_title") or "")).strip()
    candidate = _clean_index_language(value, row.get("show", ""))
    if re.search(r"\bmulti\s*audio\b", title, re.I):
        return "Multi Audio"
    if re.search(r"\bdual\s*audio\b", title, re.I):
        return "Dual Audio"
    if not clean_lang(value) and re.search(r"\buntouched\b", title, re.I):
        m = re.search(r"\((hindi|english|tamil|telugu|malayalam|bengali|kannada|marathi|punjabi|japanese|urdu)\)", title, re.I)
        return f"{m.group(1).title()} • Untouched" if m else "Untouched"
    return candidate


def _dub_studio_label(studio_text):
    """Keep the visible DUB marker, but never append it twice."""
    studio_text = re.sub(r"\s+", " ", str(studio_text or "").strip())
    if re.search(r"\bDUB(?:BED)?$", studio_text, re.I):
        return re.sub(r"\bDUB(?:BED)?$", "DUB", studio_text, flags=re.I)
    return f"{studio_text} DUB" if studio_text else ""


def _simple_server_name(lang, kind, server="", studio=None):
    """Readable source name: dub/studio first, then language/provider."""
    audio = re.sub(r"\s+", " ", str(lang or "").strip()) or "Hindi"
    studio_text = re.sub(r"\s+", " ", str(studio or "").strip())
    parts = []
    if studio_text and studio_text.lower() not in {"raretoons", "rare toons"}:
        parts.append(_dub_studio_label(studio_text))
    parts.append(f"{audio} – [{kind}]")
    if server:
        parts.append(re.sub(r"\s+", " ", str(server).strip()))
    return " • ".join(parts)


def _fmt_card(ql, title, ep, audio, prov, size="", codec="", studio="", server=""):
    """Build a plain server name and readable description."""
    details = []
    for value in (title, ep):
        if value and value not in details:
            details.append(value)
    if ql and ql.upper() != "AUTO":
        details.append(ql)
    if audio:
        details.append(f"Audio: {audio}")
    if studio:
        details.append(f"Studio: {studio}")
    if server:
        details.append(f"Server: {server}")
    if size:
        details.append(size)
    if codec:
        details.append(codec)
    return prov, " | ".join(str(x) for x in details if x)

QUALITY_RE = re.compile(r"(2160p|1440p|1080p|720p|480p|360p|4k|hevc|x265|10bit)", re.I)


def _token_for(zipper, index=0):
    return base64.urlsafe_b64encode(f"{zipper}\x00{index}".encode()).decode().rstrip("=")


def _hls_proxy_url(base, zipper):
    """HLS master through the addon: /hls/{token}.m3u8 rewrites every child
    URI (variants, segments, AES keys, EXT-X-MAP) to same-origin /hls paths,
    so Stremio Web / Chromecast / strict players can play the multi-quality
    adaptively without CORS or Referer headaches."""
    if not base or not zipper:
        return None
    return f"{base}/hls/{_token_for(zipper, 0)}.m3u8"


def _b64url_of(text):
    try:
        raw = text.encode("utf-8") if isinstance(text, str) else text
    except Exception:
        raw = str(text).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _unb64url(tok):
    try:
        pad = "=" * (-len(tok) % 4)
        return base64.urlsafe_b64decode((tok + pad).encode()).decode("utf-8")
    except Exception:
        return ""


_HLS_CHILD_EXTS = (".m3u8", ".m3u", ".ts", ".mpegts", ".m2t", ".mp4", ".m4s",
                   ".aac", ".key", ".vtt", ".bin")


def _hls_child_ext(url, fallback=""):
    """Extension hint to keep on a rewritten child URL.

    `fallback` is the container the surrounding playlist implies, used when
    the URL itself carries no extension (the juicy.codes CDN serves
    extension-less variant/segment paths): `.m3u8` inside a master playlist,
    `.m4s` inside an fMP4 media playlist (#EXT-X-MAP / #EXT-X-BYTERANGE),
    `.ts` for classic MPEG-TS media playlists.
    """
    try:
        path = urlparse(url).path.lower()
    except Exception:
        return fallback
    for ext in _HLS_CHILD_EXTS:
        if path.endswith(ext):
            return ext
    if "/seg" in path or re.search(r"/\d+$", path):
        return ".ts"
    return fallback


def _rewrite_hls_tag_uri(line, base_url, proxy_prefix, fallback=""):
    """Rewrite URI="..." attributes on HLS tag lines (EXT-X-KEY encryption
    keys, EXT-X-MAP fMP4 init segments, EXT-X-MEDIA rendition playlists,
    EXT-X-I-FRAME-STREAM-INF) to same-origin /hls paths."""
    if "URI=" not in line:
        return line

    def repl(m):
        quote_ch, uri = m.group(1), m.group(2)
        try:
            absu = urljoin(base_url, uri)
        except Exception:
            absu = uri
        ext = _hls_child_ext(absu, fallback)
        return f"URI={quote_ch}{proxy_prefix}{_b64url_of(absu)}{ext}{quote_ch}"

    return re.sub(r'URI\s*=\s*(["\'])([^"\']+)\1', repl, line, flags=re.I)


def _rewrite_hls_manifest(text, base_url, proxy_prefix):
    """Rewrite an HLS playlist so every child URL is served by the addon.

    * variant playlists, media segments and key lines are replaced with
      `/hls/{token}/u/<base64url(absolute-uri)>` and keep the real container
      extension (`/hls/{token}/u/<b64>.ts`, `.m3u8`, `.bin`, ...) so players
      can pick the right demuxer;
    * relative URIs are resolved against the playlist's own URL first;
    * non-URI lines are preserved byte-for-byte (tags, EXTINF, ...);
    * extension-less children (juicy.codes CDN) get the container the
      playlist implies: `.m3u8` from a master, `.m4s` from an fMP4 media
      playlist (#EXT-X-MAP / #EXT-X-BYTERANGE), `.ts` otherwise.
    """
    if "#EXT-X-STREAM-INF" in text:                       # master playlist
        fallback = ".m3u8"
    elif ("#EXT-X-MAP" in text or "#EXT-X-BYTERANGE" in text):   # fMP4 media
        fallback = ".m4s"
    else:                                                 # MPEG-TS media
        fallback = ".ts"
    lines = text.splitlines()
    out = []
    for line in lines:
        stripped = line.strip()
        if not stripped:
            out.append(line)
            continue
        if stripped.startswith("#"):
            out.append(_rewrite_hls_tag_uri(line, base_url, proxy_prefix, fallback))
            continue
        try:
            absu = urljoin(base_url, stripped)
        except Exception:
            absu = stripped
        out.append(f"{proxy_prefix}{_b64url_of(absu)}{_hls_child_ext(absu, fallback)}")
    joined = "\n".join(out)
    if text.endswith("\n"):
        joined += "\n"
    return joined


def _elect_episode_variant(row, season, episode, public_base, budget, deadline):
    """Select the WatchMultQuality variant for this episode/language."""
    variants = row.get("variants") or []
    mq = row.get("mq")
    if not variants:
        return mq, None, (row.get("dub") or "").strip()
    v = next((v for v in variants if v.get("mq") == mq), variants[0])
    title = (v.get("ep_title") or "").strip() or None
    dub = (v.get("dub") or row.get("dub") or "").strip()
    return mq or v.get("mq"), title, dub


def _direct_stream_hints(binge_base, suffix, filename, series):
    """MovieLinkBD-style behaviorHints for direct CDN stream cards."""
    return {
        "notWebReady": True,
        "isBingeable": bool(series),
        "bingeGroup": f"{binge_base}|{suffix}",
        "proxyHeaders": {"request": {"User-Agent": UA}},
        "filename": filename,
    }


def _proxy_stream_hints(binge_base, suffix, filename, series):
    """Same card shape for the addon-proxied fallback and Mega."""
    return {
        "notWebReady": False,
        "isBingeable": bool(series),
        "bingeGroup": f"{binge_base}|{suffix}",
        "filename": filename,
    }


def _go_stream_url(public_base, route, zipper):
    if not public_base or not zipper:
        return ""
    return (f"{public_base}/go/{route}/"
            f"{hc_stream.encode_token(zipper)}.mkv")


def _redirect_direct(handler, url):
    handler.send_response(302)
    handler.send_header("Location", url)
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Access-Control-Allow-Headers", "*")
    handler.send_header(
        "Access-Control-Expose-Headers",
        "Content-Range, Content-Length, Accept-Ranges")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("Content-Length", "0")
    handler.end_headers()
    return True


def serve_direct_go(handler, route, zipper, deadline=None):
    """Stable /go/<route>/<token> play URL.

    Re-resolves + 206-verifies a fresh signed CDN URL and 302-redirects the
    player to it. If the direct URL is not verified (including a connection
    reset from the CDN probe), immediately fall back to the addon proxy
    stream. The whole response is bounded below the hosting proxy timeout.
    """
    now = time.time()
    if deadline is None:
        deadline = now + max(2.0, GO_TOTAL_BUDGET)
    direct_deadline = min(deadline, now + max(1.0, GO_BUDGET))
    direct_url, _ = hc_stream.resolve_direct(
        zipper, deadline=direct_deadline, max_age=DIRECT_URL_MAX_AGE)
    if direct_url:
        return _redirect_direct(handler, direct_url)
    if time.time() >= deadline - 0.2:
        return False
    proxy_deadline = min(deadline,
                         time.time() + max(1.0, GO_FALLBACK_BUDGET))
    return hc_stream.serve(handler, zipper, deadline=proxy_deadline)


def serve_pentagon_go(handler, pg_link, deadline=None):
    """Stable /go/pg play URL: resolve + redirect, proxy fallback, then heal."""
    now = time.time()
    if deadline is None:
        deadline = now + max(2.0, GO_TOTAL_BUDGET)
    pg_link = _live_alias((pg_link or "").strip())
    if not pentagon_stream.is_pentagon_url(pg_link):
        handler._send({"error": "bad token"}, 400)
        return True
    direct_url, _ = pentagon_stream.resolve(pg_link, deadline=deadline)
    if direct_url:
        return _redirect_direct(handler, direct_url)
    if (time.time() < deadline - 0.5
            and pentagon_stream.serve(handler, pg_link, deadline=deadline)):
        return True
    remaining = deadline - time.time()
    if remaining > 2.0:
        fresh = _heal_zipper_bounded(pg_link, min(6.0, remaining - 1.0))
        if (fresh and fresh != pg_link
                and pentagon_stream.is_pentagon_url(fresh)):
            fresh = _live_alias(fresh)
            direct_url, _ = pentagon_stream.resolve(fresh, deadline=deadline)
            if direct_url:
                return _redirect_direct(handler, direct_url)
            if (time.time() < deadline - 0.5
                    and pentagon_stream.serve(handler, fresh,
                                              deadline=deadline)):
                return True
    handler._send({"error": "Pentagon stream unavailable"}, 502)
    return True


def resolve_one(row, public_base=None, deadline=None, budget=None):
    """Build the stream entries for one (episode, lang) row.

    WatchMultQuality is exposed as an in-app HLS stream. HubCloud is exposed
    as a proxied direct file. WatchNow streams are not listed. Download
    mirrors and browser-provider cards are never exposed.
    """
    out = []
    seen = set()
    lang = (row.get("lang") or "").strip()
    lang = re.sub(r"\s*censored\s*$", "", lang, flags=re.I)
    if not lang:
        lang = "Hindi"
    ep = row.get("episode") or 0
    st = row.get("season") or 0
    prefix = f"S{st:02d}E{ep:02d}" if st else f"E{ep:02d}"
    skey = row.get("show_key") or show_key(row.get("show") or "") or "rt"
    binge_base = f"raretoons|{skey}|{lang.lower()}"

    if budget is None and deadline is None and public_base:
        budget = LIST_BUDGET

    elected_mq, elected_title, elected_dub = _elect_episode_variant(
        row, st, ep, public_base, budget, deadline)
    elected_mq = _live_alias(elected_mq)
    _ep_title = elected_title or row.get("ep_title")
    dub = elected_dub or (row.get("dub") or "").strip()
    title = f"{prefix} • {_ep_title}" if _ep_title else prefix
    # Multi/Dual Audio releases are large untouched files. Their hosts stall
    # or reset direct CDN connections after a few seconds, so proxy these
    # through the addon (warm prefix + resume on upstream disconnect).
    multi_audio = bool(re.search(
        r"\b(?:multi|dual)\s*audio\b",
        f"{lang} {_ep_title or ''} {row.get('ep_title') or ''}", re.I))

    def _emit_mq_hls(zipper, lang):
        """In-app adaptive HLS for the site's MultiQuality player.

        `/mq/{token}.m3u8` resolves lazily at click time; the full chain
        (master -> variants -> segments / AES keys) is proxied + rewritten
        through the addon, CORS-open, with the player-page Referer, so it
        plays in Stremio Web / Chromecast / Android / TV instead of opening a
        browser tab.
        """
        if not public_base or not zipper:
            return False
        # Played through the copied /mq pipeline (same fast path as the
        # reference addon); the card naming below is unchanged.
        url = mq_stream.hls_url(public_base, zipper)
        if not url or url in seen:
            return False
        seen.add(url)
        hints = {
            # The /mq/ endpoint is served by the addon itself (same-origin,
            # CORS-open, correct Content-Type), so this stream is web-ready.
            # No proxyHeaders: per the SDK spec that flag requires
            # notWebReady: true, which we do not want to set here.
            "notWebReady": False,
            "bingeGroup": f"{binge_base}|mq",
            "filename": f"{prefix}.m3u8",         # tells the player it's HLS
        }
        desc = (f"{title} — MultiQuality HLS (adaptive 1080p/720p/480p), "
                "streamed through the addon (CORS + Referer safe)")
        studio = dub or row.get("studio") or row.get("provider") or _ADDON_DISPLAY
        mname, mdesc = _fmt_card(
            "MULTI", (_ep_title or prefix) + " · MultiQuality", prefix, lang,
            _simple_server_name(lang, "WatchMultQuality", studio=studio),
            studio=studio)
        out.append({
            "name": mname,
            "title": desc,
            "description": mdesc,
            "url": url,
            "behaviorHints": hints,
        })
        return True

    # Every content row gets an in-app WatchMultQuality HLS card when a public
    # addon URL is available.
    mq_zipper = elected_mq
    if mq_zipper and public_base and MQ_INAPP_HLS:
        # Warm the /mq resolve before the user starts playback.
        mq_stream.prefetch(mq_zipper)
        _emit_mq_hls(mq_zipper, lang)

    # HubCloud / DLBeta / MediaFire use a stable /go/ play URL: each play
    # refreshes + 206-verifies the signed CDN URL and redirects to the CDN,
    # with the addon proxy as fallback. This keeps cached Stremio cards valid.
    series_card = bool(st)
    hc_zipper = _live_alias((row.get("hc") or "").strip())
    dlb_zipper = _live_alias((row.get("dlb") or "").strip())
    mf_zipper = _live_alias((row.get("mf") or "").strip())
    for _dz in (hc_zipper, dlb_zipper, mf_zipper):
        if _dz and mq_stream.is_zipper_url(_dz):
            hc_stream.start_direct(_dz)

    # HubCloud direct file (same naming/ordering style as MultiQuality).
    if hc_zipper and mq_stream.is_zipper_url(hc_zipper):
        hc_stream.prefetch(hc_zipper)
        hc_stream.start_direct(hc_zipper)
        direct_url, direct_name = hc_stream.resolve_direct(
            hc_zipper, deadline=min(deadline, time.time() + GO_BUDGET),
            max_age=DIRECT_URL_MAX_AGE)
        if direct_url:
            url = direct_url
            filename = direct_name or f"{prefix}.mkv"
            hints = {
                "notWebReady": True,
                "isBingeable": bool(series_card),
                "bingeGroup": f"{binge_base}|hc",
                "proxyHeaders": {"request": {"User-Agent": UA}},
                "filename": filename,
            }
        else:
            if public_base:
                url = (f"{public_base}/hc/"
                       f"{hc_stream.encode_token(hc_zipper)}.mkv")
            else:
                url = _go_stream_url(public_base, "hc", hc_zipper)
            hints = _proxy_stream_hints(
                binge_base, "hc", f"{prefix}.mkv", series_card)
        if url and url not in seen:
            seen.add(url)
            studio = dub or row.get("studio") or row.get("provider") or _ADDON_DISPLAY
            name = _simple_server_name(lang, "HubCloud", studio=studio)
            _, hdesc = _fmt_card(
                "AUTO", (_ep_title or prefix) + " · HubCloud", prefix, lang,
                name, studio=studio)
            out.append({
                "name": name,
                "title": f"{title} — HubCloud direct stream",
                "description": hdesc,
                "url": url,
                "behaviorHints": hints,
            })

    # DLBeta and MediaFire use the same stable /go/ direct stream format.
    for field, label, route in (("dlb", "DLBeta", "dlb"),
                                ("mf", "MediaFire", "mf")):
        zip_ = dlb_zipper if field == "dlb" else mf_zipper
        if not (zip_ and mq_stream.is_zipper_url(zip_)):
            continue
        hc_stream.prefetch(zip_)
        hc_stream.start_direct(zip_)
        direct_url, direct_name = hc_stream.resolve_direct(
            zip_, deadline=min(deadline, time.time() + GO_BUDGET),
            max_age=DIRECT_URL_MAX_AGE)
        if direct_url:
            url = direct_url
            filename = direct_name or f"{prefix}.mkv"
            hints = {
                "notWebReady": True,
                "isBingeable": bool(series_card),
                "bingeGroup": f"{binge_base}|{route}",
                "proxyHeaders": {"request": {"User-Agent": UA}},
                "filename": filename,
            }
        else:
            if public_base:
                url = (f"{public_base}/{route}/"
                       f"{hc_stream.encode_token(zip_)}.mkv")
            else:
                url = _go_stream_url(public_base, route, zip_)
            hints = _proxy_stream_hints(
                binge_base, route, f"{prefix}.mkv", series_card)
        if not url or url in seen:
            continue
        seen.add(url)
        studio = dub or row.get("studio") or row.get("provider") or _ADDON_DISPLAY
        name = _simple_server_name(lang, label, studio=studio)
        _, ddesc = _fmt_card(
            "AUTO", (_ep_title or prefix) + f" · {label}", prefix, lang,
            name, studio=studio)
        out.append({
            "name": name,
            "title": f"{title} — {label} direct stream",
            "description": ddesc,
            "url": url,
            "behaviorHints": hints,
        })

    # Mega files are encrypted; /mg decrypts them on the fly.
    mg_zipper = _live_alias((row.get("mg") or "").strip())
    if mg_zipper and public_base and mq_stream.is_zipper_url(mg_zipper):
        mega_stream.prefetch(mg_zipper)
        url = f"{public_base}/mg/{mega_stream.encode_token(mg_zipper)}.mkv"
        if url not in seen:
            seen.add(url)
            studio = dub or row.get("studio") or row.get("provider") or _ADDON_DISPLAY
            name = _simple_server_name(lang, "Mega", studio=studio)
            _, mdesc = _fmt_card(
                "AUTO", (_ep_title or prefix) + " · Mega", prefix, lang,
                name, studio=studio)
            out.append({
                "name": name,
                "title": (f"{title} — Mega direct file, decrypted and streamed "
                          "through the addon (seek-safe)"),
                "description": mdesc,
                "url": url,
                "behaviorHints": _proxy_stream_hints(
                    binge_base, "mg", f"{prefix}.mkv", series_card),
            })

    # Pentagon direct stream: PixelDrain -> Pentagon -> Magnum -> Phantom.
    pg_link = _live_alias((row.get("pg") or "").strip())
    if pg_link and pentagon_stream.is_pentagon_url(pg_link):
        pentagon_stream.prefetch(pg_link)
    if (pg_link and pentagon_stream.is_pentagon_url(pg_link)):
        direct_url, direct_name = pentagon_stream.resolve(
            pg_link, deadline=min(deadline, time.time() + GO_BUDGET))
        if direct_url:
            url = direct_url
            filename = direct_name or f"{prefix}.mkv"
            hints = {
                "notWebReady": True,
                "isBingeable": bool(series_card),
                "bingeGroup": f"{binge_base}|pg",
                "proxyHeaders": {"request": {"User-Agent": UA}},
                "filename": filename,
            }
        else:
            if public_base:
                pg_tok = pentagon_stream.encode_token(pg_link)
                url = f"{public_base}/pg/{pg_tok}.mkv"
            else:
                url = ""
            hints = _proxy_stream_hints(
                binge_base, "pg", f"{prefix}.mkv", series_card)
        if url and url not in seen:
            seen.add(url)
            studio = (dub or row.get("studio") or row.get("provider")
                      or _ADDON_DISPLAY)
            name = _simple_server_name(lang, "Pentagon", studio=studio)
            _, pdesc = _fmt_card(
                "AUTO", (_ep_title or prefix) + " · Pentagon", prefix, lang,
                name, studio=studio)
            out.append({
                "name": name,
                "title": (f"{title} — Pentagon direct stream "
                          "(PixelDrain, Pentagon, Magnum, Phantom fallback)"),
                "description": pdesc,
                "url": url,
                "behaviorHints": hints,
            })

    return out


# --------------------------------------------------------------------------
# HLS master resolution (/hls route)
# --------------------------------------------------------------------------
_pick_cache = {}          # (zipper, index) -> (expiry, url)
_resolver_lock = threading.Lock()


def _pick_source(sources, index):
    if not sources:
        return None
    return sources[min(max(index, 0), len(sources) - 1)]


def playback_target(zipper, index=0, verify_hls=True, _heal_attempted=False,
                    verify_media=None):
    """Resolve an /hls token to the current MultiQuality HLS master URL.

    Returns (url, is_media). When no HLS playlist is ready the caller gets
    the provider zipper itself as the browser fallback.
    """
    zipper = _live_alias(zipper)
    key = (zipper, index)
    now = time.time()
    with _resolver_lock:
        cached = _pick_cache.get(key)
        if cached and cached[0] > now and _is_hls_url(cached[1]):
            return cached[1], True
    hls_sources = _mq_hls_sources(zipper)
    if hls_sources:
        pick = _pick_source(hls_sources, index) or hls_sources[0]
        target = (pick or {}).get("url")
        if target:
            with _resolver_lock:
                _pick_cache[key] = (now + PICK_TTL, target)
            return target, True
    return zipper, False


def decode_watch_token(tok):
    """(zipper, index) from an /hls token, ('' , 0) when invalid."""
    try:
        pad = "=" * (-len(tok) % 4)
        raw = base64.urlsafe_b64decode((tok + pad).encode()).decode("utf-8")
        zipper, _, idx_s = raw.partition("\x00")
        return zipper, (int(idx_s) if idx_s.isdigit() else 0)
    except Exception:
        return "", 0


CONTENT_TYPES = {
    ".mkv": "video/x-matroska", ".mp4": "video/mp4", ".webm": "video/webm",
    ".m3u8": "application/vnd.apple.mpegurl", ".mov": "video/quicktime",
    ".avi": "video/x-msvideo", ".ts": "video/mp2t", ".m4v": "video/x-m4v",
    ".m4s": "video/mp4", ".aac": "audio/aac", ".mp3": "audio/mpeg",
    ".fmp4": "video/mp4", ".bin": "application/octet-stream",
}


MAX_ROWS = _env_int("MAX_ROWS", 12)
# Cap at 3 servers (v1, v2, v3 only) — no v4, v5, etc.
MAX_SERVERS = _env_int("MAX_SERVERS", 0)  # 0 = all supported provider sources
# Preferred labels in PREFERRED_STREAM_LABELS lead within each provider. This
# studio/language ordering remains the fallback for any unlisted stream.
# "Anime Times" and "AnimeTimes" share a fallback studio key, while preferred
# matching keeps their raw labels separate when metadata distinguishes them.
STUDIO_ORDER = (
    "animetimes",
    "cr",
    "muse",
    "muse india",
    "zee cafe",
    "sony",
    "sony yay!",
    "new sony",
    "star utsav",
    "hungama",
    "cartoon network",
    "etv",
    "animetimes dub",
)
LANG_ORDER = (
    "hindi", "tamil", "telugu", "english", "japanese",
    "bengali", "kannada", "malayalam", "marathi", "punjabi", "urdu",
)

# User-selected stream priorities. These labels order the WatchMultiQuality
# cards; unlisted entries remain available afterward.
PREFERRED_STREAM_LABELS = (
    "AnimeTimes", "Anime Times", "AnimeTimes DUB", "Crunchyroll",
    "Crunchyrol l", "CR DUB", "CR Dub", "ETV", "Zee Cafe",
    "Zee Cafe DUB", "Zee Cafe Dub", "Sony Dub", "Sony Yay!",
    "New Sony Dub", "New Dub", "Star Utsav Dub", "Hungama",
    "Hungama Dub", "Cartoon Network", "Muse India DUB", "Hindi",
    "Hindi Uncut", "Hindi DUB", "Hindi Dub", "Hindi Dub CR",
    "Hindi FanDub", "Hindi FanDu b", "Hindi Sub", "Tamil", "Tamil DUB",
    "Telugu", "Telugu DUB",
)


def _stream_priority_label(name, studio_hint=None):
    """Return the user's preferred label represented by a stream, if any."""
    def normalize(value):
        return re.sub(r"\s+", " ", str(value or "")).strip()

    aliases = {
        # Studio metadata is sometimes stored without the display DUB suffix.
        "sony": "Sony Dub",
        "new sony": "New Sony Dub",
        "new": "New Dub",
        "star utsav": "Star Utsav Dub",
        "muse india": "Muse India DUB",
        "anime times dub": "AnimeTimes DUB",
        "animetimes dub": "AnimeTimes DUB",
        "crunchyroll dub": "CR DUB",
        "cr dub": "CR DUB",
        "etv dub": "ETV",
        "zee cafe dub": "Zee Cafe DUB",
        "hungama dub": "Hungama Dub",
        "sony yay! dub": "Sony Yay!",
    }
    label_by_exact = {}
    label_by_folded = {}
    for index, label in enumerate(PREFERRED_STREAM_LABELS):
        exact = normalize(label)
        label_by_exact.setdefault(exact, index)
        label_by_folded.setdefault(exact.lower(), index)

    candidates = []
    if studio_hint:
        candidates.append(normalize(studio_hint))
    # Studio streams display the studio before the bullet; plain audio labels
    # display the language/variant there. Prefer raw metadata when available.
    prefix = re.split(r"\s+•\s+", str(name or ""), maxsplit=1)[0]
    if prefix == name:
        prefix = re.split(r"\s+[–-]\s+\[", prefix, maxsplit=1)[0]
    candidates.append(normalize(prefix))

    for candidate in candidates:
        rank = label_by_exact.get(candidate)
        if rank is not None:
            return rank
        canonical = aliases.get(candidate.lower(), candidate)
        rank = label_by_exact.get(normalize(canonical))
        if rank is not None:
            return rank
        rank = label_by_folded.get(normalize(candidate).lower())
        if rank is not None:
            return rank
    return None


def _stream_studio_key(name, studio_hint=None):
    """Extract a normalized studio key from metadata, then the display name."""
    aliases = {
        "anime times": "animetimes",
        "crunchyroll": "cr",
        "crunchyroll dub": "cr",
        "crunchyrol l": "cr",
        "cr crunchyroll": "cr",
        "cr dub": "cr",
        "muse dub": "muse",
        "muse india dub": "muse india",
        "zee cafe dub": "zee cafe",
        "sony dub": "sony",
        "sony yay! dub": "sony yay!",
        "new sony dub": "new sony",
        "star utsav dub": "star utsav",
        "hungama dub": "hungama",
        "cartoon network dub": "cartoon network",
        "etv dub": "etv",
        "anime times dub": "animetimes dub",
        "animetimes dub": "animetimes dub",
    }

    # The display formatter adds DUB to studio names. Prefer the raw studio
    # stored in the card description so AnimeTimes is not mistaken for the
    # separately indexed "AnimeTimes DUB" group.
    if studio_hint:
        hinted = re.sub(r"\s+", " ", studio_hint).strip().lower()
        hinted = aliases.get(hinted, hinted)
        if hinted in STUDIO_ORDER:
            return hinted

    # Older rows may put the studio/provider directly before the provider
    # marker (for example "AnimeTimes – [WatchMultQuality]").
    prefix = re.split(r"\s+•\s+", name, maxsplit=1)[0]
    if prefix == name:
        prefix = re.split(r"\s+[–-]\s+\[", name, maxsplit=1)[0]
        if prefix == name:
            return ""
    prefix = re.sub(r"\s+", " ", prefix).strip().lower()
    if (re.fullmatch(
            r"(?:hindi|tamil|telugu|english|japanese|bengali|kannada|"
            r"malayalam|marathi|punjabi|urdu|default|multi audio|"
            r"dual audio|untouched)(?:\s+(?:dub|dubbed|sub|subbed|uncut|"
            r"fandub|fan\s*dub|untouched))*", prefix)
            or re.fullmatch(
                r"(?:hindi|tamil|telugu|english|japanese|bengali|kannada|"
                r"malayalam|marathi|punjabi|urdu)\s+dub\s+"
                r"(?:cr|crunchyroll)", prefix)
            or re.fullmatch(
                r"(?:jap|jpn)\s*[+/&]\s*(?:eng|en)(?:\s+subtitle)?",
                prefix)):
        return ""
    return aliases.get(prefix, prefix)


def _stream_language_rank(name):
    """Rank known languages; for mixed Jap+Eng labels use the earlier rank."""
    matches = [i for i, language in enumerate(LANG_ORDER) if language in name]
    if re.search(r"\beng\b", name):
        matches.append(LANG_ORDER.index("english"))
    if re.search(r"\b(?:jap|jpn)\b", name):
        matches.append(LANG_ORDER.index("japanese"))
    return min(matches, default=len(LANG_ORDER))


def _stream_language_variant_rank(name):
    """Rank a language's base audio, generic DUB, then CR dub variant."""
    labels = "hindi|tamil|telugu|english|japanese|bengali|kannada|" \
             "malayalam|marathi|punjabi|urdu"
    text = re.sub(r"\s+", " ", str(name or "").lower())
    if re.search(rf"\b(?:{labels})\s+dub\s+(?:cr|crunchyroll)\b", text):
        return 2
    if re.search(rf"\b(?:{labels})\s+dub(?:bed)?\b", text):
        return 1
    return 0


def _stream_rank(entry):
    """Order streams by the user's preferred label, then provider and fallback.

    Preferred labels lead; all unlisted streams remain after them and no
    source is filtered out.
    """
    raw_name = re.sub(r"\s+", " ", str(entry.get("name") or "")).strip()
    name = raw_name.lower()

    # Accept both spellings used by older/newer generated entries.
    is_mq = (
        "watchmultiquality" in name
        or "watchmultquality" in name
        or "watch multi quality" in name
    )
    is_hc = "[hubcloud]" in name
    is_dlb = "[dlbeta]" in name
    is_mf = "[mediafire]" in name
    is_mg = "[mega]" in name
    is_pg = "[pentagon]" in name
    is_direct = is_hc or is_dlb or is_mf or is_mg or is_pg

    description = str(entry.get("description") or "")
    studio_match = re.search(
        r"(?:^|\|\s*)Studio:\s*([^|]+)", description, re.I)
    studio_hint = studio_match.group(1).strip() if studio_match else None
    studio_key = _stream_studio_key(name, studio_hint)
    is_named_dub = bool(studio_key)
    studio_rank = (
        STUDIO_ORDER.index(studio_key)
        if studio_key in STUDIO_ORDER
        else len(STUDIO_ORDER)
    )

    lang_rank = _stream_language_rank(name)
    variant_rank = _stream_language_variant_rank(name)
    preferred_rank = _stream_priority_label(raw_name, studio_hint)

    # Audio labels like "Tamil DUB" are languages, not studio names; keep
    # their DUB marker visible without letting it change the studio group.
    if re.fullmatch(
            r"(?:hindi|tamil|telugu|english|japanese|malayalam|bengali|"
            r"kannada|marathi|punjabi|urdu)\s+(?:dub|dubbed)",
            studio_key):
        is_named_dub = False

    # Provider priority: mq first, then HubCloud, Pentagon, DLBeta,
    # MediaFire, Mega. Unlisted providers stay last.
    if is_mq:
        provider_rank = 0
    elif is_hc:
        provider_rank = 1
    elif is_pg:
        provider_rank = 2
    elif is_dlb:
        provider_rank = 3
    elif is_mf:
        provider_rank = 4
    elif is_mg:
        provider_rank = 5
    else:
        provider_rank = 9
    preferred_group = 0 if preferred_rank is not None else 1

    if preferred_rank is not None:
        return (provider_rank, preferred_group, preferred_rank,
                lang_rank, variant_rank, studio_rank, name)

    # Keep the previous fallback behavior for everything outside the
    # user-specified list: named studios first, then language cards, with
    # language and variant order stable within each provider.
    return (provider_rank, preferred_group, 0 if is_named_dub else 1,
            lang_rank, variant_rank, studio_rank, name)

def _prefetch_hls_for_streams(streams, public_base, limit=2):
    """Warm the HLS master+variants of the top cards after listing.

    The player's first click then finds the playlist in memory instead of
    paying the provider resolve + player-page scrape + master fetch. Bounded
    to a couple of cards so a 12-language list does not fan out 12 chains.
    """
    if not public_base:
        return
    started = 0
    for entry in streams:
        url = entry.get("url") or ""
        if "/mq/" in url:
            # MQ cards play through the /mq/ pipeline now: warm its resolve
            # instead of the (unused) /hls/ chain.
            m = re.search(r"/mq/([A-Za-z0-9_\-]+)\.m3u8", url)
            if m:
                mzip = mq_stream._mq_decode_token(m.group(1))
                if mq_stream.is_zipper_url(mzip):
                    mq_stream.prefetch(mzip)
                    started += 1
                    if started >= limit:
                        break
            continue
        if "/hls/" not in url:
            continue
        m = re.search(r"/hls/([A-Za-z0-9_\-]+)", url)
        if not m:
            continue
        zipper, _ = decode_watch_token(m.group(1))
        if mq_stream.is_zipper_url(zipper):
            prefetch_hls(zipper)
            started += 1
            if started >= limit:
                break


def build_streams(rows, public_base, deadline):
    """Resolve/emit the stream list for a set of rows within one deadline.

    All rows are worked in parallel; each of them is itself latency-bounded,
    so the endpoint answers in ~LIST_BUDGET seconds worst case instead of
    (rows x servers x probes) round trips.
    """
    rows = rows[:MAX_ROWS]
    if not rows:
        return []
    # HLS playlists warm in parallel for the first two rows.
    for i, r in enumerate(rows):
        if i < 2:                     # bound the fan-out of warm-ups
            prefetch_hls(r.get("mq"))
    streams = []
    workers = min(max(len(rows), 1), 8)
    # Never block the response on a resolver that overran the budget:
    # shutdown(wait=False) lets the remaining work finish in the background.
    ex = cf.ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [ex.submit(resolve_one, r, public_base, deadline) for r in rows]
        for fut in futures:
            try:
                streams.extend(fut.result(
                    timeout=max(0.05, deadline - time.time() + 0.5)))
            except Exception:
                continue
    finally:
        ex.shutdown(wait=False)
    streams.sort(key=_stream_rank)
    _prefetch_hls_for_streams(streams, public_base)
    return streams


def _alias_rank_score(query_aliases, query_seqs, query_words, key):
    """Alias-aware ranking score so normalized titles reach the shortlist."""
    key_aliases = _title_aliases(key)
    if query_aliases & key_aliases:
        return 1.0
    key_tokens = set(key.split())
    if query_words.isdisjoint(key_tokens):
        # Single compact aliases (aoashi) can still intersect without token
        # overlap; that case is handled above. Other matches need a token.
        if all(query_words.isdisjoint(set(a.split())) for a in key_aliases):
            return 0.0
    key_seqs = [tuple(alias.split()) for alias in key_aliases]
    best = 0.0
    for qseq in query_seqs:
        qset = set(qseq)
        for kseq in key_seqs:
            kset = set(kseq)
            if qseq == kseq:
                return 1.0
            if qset.isdisjoint(kset):
                continue
            if _token_containment_match(qseq, kseq):
                if len(qseq) < len(kseq) and kseq[:len(qseq)] == qseq:
                    best = max(best, 0.95)
                elif len(qseq) > len(kseq) and qseq[:len(kseq)] == kseq:
                    best = max(best, 0.93)
                else:
                    best = max(best, 0.9)
            elif qset <= kset:
                best = max(best, 0.85)
            elif kset <= qset:
                best = max(best, 0.8)
    return best


def _rank_candidates(q, season):
    cands = set(k for k, _ in SERIES.keys()) | set(MOVIES.keys()) | SHOWS
    query_aliases = _title_aliases(q)
    query_seqs = []
    seen_seq = set()
    for alias in query_aliases:
        seq = tuple(alias.split())
        if seq and seq not in seen_seq:
            seen_seq.add(seq)
            query_seqs.append(seq)
    query_words = set()
    for seq in query_seqs:
        if len(seq) > 1 or len(seq[0]) >= 7:
            query_words.update(seq)
    scored = []
    for key in cands:
        s = match_score(q, key)
        if s < 0.9:
            s = max(s, _alias_rank_score(
                query_aliases, query_seqs, query_words, key))
        if s >= 0.6:
            has_season = (season is not None
                          and ((key, season) in SERIES
                               or (season == 1 and (key, 0) in SERIES)))
            scored.append((s, key, has_season))
    scored.sort(key=lambda t: (-t[0], 0 if t[2] else 1, len(t[1].split())))
    return scored


EXTERNAL_TITLE_ALIASES = {
    # Localized/alternate official titles that cannot be inferred by spelling.
    # Values are existing catalog keys; catalog keys and IDs stay unchanged.
    "agent ali": ("ejen ali",),
    "atashin chi": ("shin atashinchi",),
    "atashinchi": ("shin atashinchi",),
    "miraculous secrets": ("miraculous tales ladybug cat noir",),
    "ben 10": ("ben classic",),
    "ben 10 reboot": ("ben reboot",),
    "ben 10 2016": ("ben reboot",),
    "beyblade": ("beyblade remastered", "beyblade v force",
                 "beyblade g revolution"),
    "beyblade metal fight beyblade": (
        "beyblade metal fusion", "beyblade metal masters",
        "beyblade metal fury cn", "beyblade metal fury disney",
        "beyblade shogun steel"),
    "chinpui": ("chimpui",),
    "digimon fusion": ("digimon xros wars",),
    "ghost stories": ("ghosts at school ghost at school",),
    "trigun stampede": ("trigun stampede", "trigun stargaze"),
    "ben 10 vs the universe the movie": ("ben versus universe",),
    "demon slayer kimetsu no yaiba the movie mugen train": (
        "demon slayer mugen train",),
    "doraemon the new record of nobita s spaceblazer": (
        "doraemon adventures koya koya planet",),
    "doraemon nobita and the winged braves": (
        "doraemon nobita aur birdopia ka sultan",),
    "doraemon nobita s three visionary swordsmen": (
        "doraemon nobita three magical swordsmen",),
    "doraemon nobita s little star wars": (
        "doraemon nobita s little star wars remake",),
    "doraemon nobita s little star wars 2021": (
        "doraemon nobita s little star wars remake",),
    "stand by me doraemon": ("doraemon stand by me",),
    "stand by me doraemon 2": ("doraemon stand by me 2",),
    "ghost in the shell arise border 5 pyrophoric cult": (
        "ghost shell arise pyrophoric cult",),
    "the mermaid princess": ("little mermaid attack pirates",),
    "crayon shinchan the movie action kamen vs leotard devil": (
        "shin chan action kamen vs higure rakshas",),
    "crayon shinchan the movie the storm called the battle of the warring states": (
        "shin chan battle warring states",),
    "crayon shinchan the movie the legend called dance amigo": (
        "shin chan dance amigo",),
    "crayon shinchan the movie the storm called the jungle": (
        "shin chan bungle jungle",),
    "crayon shinchan the movie the legend called buri buri 3 minutes charge": (
        "shin chan buri buri minutes charge",),
    "crayon shinchan the movie burst hot spring battle": (
        "shin chan hot spring battle",),
    "crayon shinchan the movie fast asleep the great assault on the dreaming world": (
        "shin chan dreaming world",),
    "crayon shinchan the movie roar kasukabe animal kingdom": (
        "shin chan kasukabe animal kingdom",),
    "crayon shinchan the movie crash scribble kingdom and almost four heroes": (
        "shin chan rakuga kingdom",),
    "crayon shinchan the movie the storm called the singing buttocks bomb": (
        "shin chan singing bomb",),
    "crayon shinchan the movie serious battle robot dad strikes back": (
        "shin chan robot dad",),
    "crayon shinchan the movie the storm called operation golden spy": (
        "shin chan spy",),
    "crayon shinchan the movie the secret treasure of buri buri kingdom": (
        "shin chan treasure buri buri kingdom",),
    "crayon shinchan the movie super dimension the storm called my bride": (
        "shin chan villain aur dulhan",),
}
_ALIAS_LOOKUP = {}
for _alias_name, _alias_keys in EXTERNAL_TITLE_ALIASES.items():
    _ALIAS_LOOKUP[_alias_name] = tuple(_alias_keys)


def _external_alias_keys(name):
    """Return local catalog keys for known alternate external titles."""
    raw_full = re.sub(r"\s+", " ",
                      norm_text(clean_display_title(name))).strip()
    raw_no_year = re.sub(r"\b(?:19|20)\d{2}\b", " ", raw_full)
    raw_no_year = re.sub(r"\s+", " ", raw_no_year).strip()
    variants = []
    for raw in (raw_full, raw_no_year):
        if not raw:
            continue
        if raw not in variants:
            variants.append(raw)
        if raw.startswith("the "):
            variant = raw[4:]
            if variant not in variants:
                variants.append(variant)
    out = []
    for variant in variants:
        for key in _ALIAS_LOOKUP.get(variant, ()):
            if key not in out:
                out.append(key)
    return tuple(out)


@lru_cache(maxsize=65536)
def _title_aliases(key):
    """Normalized matching aliases for a title key.

    Handles site-only 'remake' labels, apostrophe/possessive spacing
    (Dexters vs Dexter's), joined spellings (Aoashi vs Ao Ashi,
    KochiKame vs Kochi Kame), and Crayon Shinchan naming differences,
    without changing catalog keys or IDs.
    """
    if not key:
        return frozenset()
    bases = [key]
    stripped = " ".join(tok for tok in key.split() if tok != "remake")
    if stripped and stripped != key:
        bases.append(stripped)
    for base in list(bases):
        text = " ".join(base.split())
        if "case closed" in text:
            bases.append(text.replace("case closed", "detective conan"))
        words = text.split()
        if "s" in words:
            no_s = " ".join(w for w in words if w != "s")
            if no_s:
                bases.append(no_s)
        norm_words = []
        for word in words:
            if word in ("crayon", "complete", "kun", "marvel", "nobita",
                        "remake", "s"):
                continue
            if word == "shinchan":
                norm_words.extend(("shin", "chan"))
            else:
                norm_words.append(word)
        if norm_words:
            joined = " ".join(norm_words)
            bases.append(joined)
            sing = []
            for word in norm_words:
                if (len(word) > 3 and word.endswith("s")
                        and not word.endswith(("ss", "us"))):
                    sing.append(word[:-1])
                else:
                    sing.append(word)
            if sing != norm_words:
                bases.append(" ".join(sing))
    bases = [base for base in bases if base]
    # Also singularize the original key (plural title vs singular site title).
    for base in list(bases):
        words = base.split()
        sing = [w[:-1] if (len(w) > 3 and w.endswith("s")
                           and not w.endswith(("ss", "us"))) else w
                for w in words]
        if sing and sing != words:
            bases.append(" ".join(sing))
    aliases = set()
    for base in bases:
        if not base:
            continue
        aliases.add(base)
        aliases.add(base.replace(" ", ""))
    return frozenset(aliases)


def _token_containment_match(first, second, movie=False):
    """True when one token sequence is a meaningful part of the other.

    Used for shortened/expanded official titles (The Legend of Korra vs
    Avatar The Legend of Korra, Kick Buttowski vs Kick Buttowski: Suburban
    Daredevil, long light-novel subtitles, romaji suffixes on movie names).
    Single tokens only match when distinctive (>=7 chars).
    """
    if first == second:
        return True
    if len(first) <= len(second):
        short, long = first, second
    else:
        short, long = second, first
    n, m = len(short), len(long)
    if n == 0 or m == 0:
        return False
    if n == 1:
        # Only a local one-word title inside a longer external title (e.g.
        # Kiteretsu vs Kiteretsu Daihyakka, Tangled vs Tangled: Short Cuts).
        # A single generic query word must not pull an arbitrary movie.
        if movie or short is first or len(short[0]) < 7:
            return False
    pos = -1
    for i in range(m - n + 1):
        if long[i:i + n] == short:
            pos = i
            break
    if pos < 0:
        return False
    if n == 1:
        return True
    if pos == 0 and (movie or n >= 3):
        return True                 # prefix of a longer title
    return (n / m) >= 0.5


def _inject_alias_candidates(query_name, season, candidates, display_map):
    alias_keys = _external_alias_keys(query_name)
    if not alias_keys:
        return candidates
    alias_values = []
    existing = {c[1]: c for c in candidates}
    for key in alias_keys:
        if key not in display_map:
            continue
        has_season = (season is not None
                      and ((key, season) in SERIES
                           or (season == 1 and (key, 0) in SERIES)))
        base = existing.get(key)
        alias_values.append((1.0, key,
                             base[2] if base is not None else has_season))
    if not alias_values:
        return candidates
    alias_set = set(alias_keys)
    rest = [c for c in candidates if c[1] not in alias_set]
    return alias_values + rest


def _strict_stream_candidates(query_name, candidates, display_map):
    """Keep stream lookup from falling through to an unrelated fuzzy title.

    Catalog search deliberately accepts partial-word matches, but that is not
    safe for ``/stream``: a request for a title/season/movie that RareToons
    does not carry must return no streams, not the first title sharing a word.
    Exact normalized keys remain authoritative.  For external/IMDb names we
    retain typo tolerance only when the complete display title is a strong
    match, using the same symmetric title score used by metadata matching.
    """
    query_key = show_key(query_name)
    if not query_key and not _external_alias_keys(query_name):
        return []
    query_aliases = _title_aliases(query_key)
    movie_map = display_map is MOVIE_DISPLAY
    query_numbers = (set(re.findall(r"\d+", norm_text(query_name)))
                     if movie_map else set())

    def number_ok(candidate):
        if not movie_map:
            return True
        return query_numbers <= set(re.findall(
            r"\d+", norm_text(display_map.get(candidate[1], ""))))

    alias_keys = _external_alias_keys(query_name)
    if alias_keys:
        by_key = {c[1]: c for c in candidates}
        alias_candidates = []
        for key in alias_keys:
            if key not in display_map:
                continue
            base = by_key.get(key)
            cand = (1.0, key, base[2] if base is not None else True)
            # Explicit aliases are curated, so trust them even when a
            # localized display title omits an episode/border number.
            alias_candidates.append(cand)
        if alias_candidates:
            return alias_candidates

    def candidate_aliases(candidate):
        key = candidate[1]
        display_key = show_key(display_map.get(key, key))
        return _title_aliases(key) | _title_aliases(display_key)

    exact = []
    for candidate in candidates:
        if query_aliases & candidate_aliases(candidate):
            exact.append(candidate)
    if exact:
        # ``show_key`` intentionally drops most numeric tokens.  That is
        # useful for season labels, but it must not make an unavailable movie
        # sequel (e.g. ``... Stand By Me 3``) resolve to an older movie with
        # the same normalized key.
        exact = [candidate for candidate in exact if number_ok(candidate)]
        if exact:
            # An exact base show key (e.g. JoJo, Bleach) may only hold its
            # first seasons.  If it has no row for the requested season, let
            # the season-aware prefix fallback find the saga/season-split key.
            if movie_map or any(candidate[2] for candidate in exact):
                return exact
    # Prefix fallback for season-split hubs: external metadata says
    # "Dragon Ball Super" season 1, while the site stores each saga as its own
    # key ("dragon ball super god destruction beerus saga"). Only allow it for
    # a candidate that has the requested season, so unrelated titles sharing
    # a first word never match.
    query_word_seqs = [tuple(alias.split()) for alias in query_aliases]
    prefix_matches = []
    for candidate in candidates:
        if len(candidate) < 3 or not candidate[2] or not number_ok(candidate):
            continue
        key = candidate[1]
        for value in (key, show_key(display_map.get(key, key))):
            words = tuple(value.split())
            matched = False
            for qwords in query_word_seqs:
                if (len(words) > len(qwords)
                        and words[:len(qwords)] == qwords):
                    matched = True
                    break
            if matched:
                prefix_matches.append(candidate)
                break
    if prefix_matches:
        # Prefer the original run over a site 'remake' edition when the
        # external title is only the base show name.
        original = [c for c in prefix_matches if "remake" not in c[1]]
        return original or prefix_matches
    contained = []
    query_seqs = [alias.split() for alias in query_aliases]
    for candidate in candidates:
        if not number_ok(candidate):
            continue
        candidate_seqs = [alias.split()
                          for alias in candidate_aliases(candidate)]
        matched = False
        for qseq in query_seqs:
            for cseq in candidate_seqs:
                if _token_containment_match(qseq, cseq, movie=movie_map):
                    matched = True
                    break
            if matched:
                break
        if matched:
            contained.append(candidate)
    if contained:
        return contained
    return [
        candidate for candidate in candidates
        if number_ok(candidate)
        and _normalized_title_similarity(
            query_name, display_map.get(candidate[1], candidate[1])) >= 0.88
    ]

SERIES, MOVIES, FALLBACK, SHOWS, SHOW_DISPLAY, MOVIE_DISPLAY, SHOW_EP_COUNT, SHOW_SEASON_META = load_index()
_load_tmdb_cache()
_live_load()

# Warm only the *next* episode in the background (ep+1). Earlier the default
# lookahead was 2, which also resolved ep+2 - i.e. watching ep1 pulled ep2
# AND ep3. The next-click cache only needs ep2; ep+2 is wasted upstream load.
PREFETCH_LOOKAHEAD = _env_int("PREFETCH_LOOKAHEAD", 1)


def prefetch_next_episodes(key, season, episode):
    """Warm the MultiQuality resolver cache for the next episode(s)."""
    if not PREFETCH_ENABLED or episode is None or PREFETCH_LOOKAHEAD <= 0:
        return
    wanted = {episode + i for i in range(1, PREFETCH_LOOKAHEAD + 1)}
    buckets = []
    if season is not None:
        buckets.append(SERIES.get((key, season), []))
    else:
        buckets.extend(rows for (k, _), rows in SERIES.items() if k == key)
    for rows in buckets:
        for r in rows:
            if r.get("episode") in wanted:
                mq_stream.prefetch(_live_alias(r.get("mq")))
                hc_z = _live_alias(r.get("hc"))
                dlb_z = _live_alias(r.get("dlb"))
                mf_z = _live_alias(r.get("mf"))
                mg_z = _live_alias(r.get("mg"))
                hc_stream.prefetch(hc_z)
                hc_stream.prefetch(dlb_z)
                hc_stream.prefetch(mf_z)
                # Pre-verify the direct /go links too, not just candidates.
                hc_stream.start_direct(hc_z)
                hc_stream.start_direct(dlb_z)
                hc_stream.start_direct(mf_z)
                mega_stream.prefetch(mg_z)


def gather_episodes(query_name, season, episode):
    q = show_key(query_name)
    if not q:
        return []
    rows = []
    matched_key = None
    candidates = _inject_alias_candidates(
        query_name, season, _rank_candidates(q, season)[:10], SHOW_DISPLAY)
    candidates = _strict_stream_candidates(
        query_name, candidates, SHOW_DISPLAY)
    for s, key, _ in candidates:
        matched_key = key
        if season is not None:
            rows = SERIES.get((key, season), [])
            # Seasonless hubs are published as a single Season 1 card (see
            # _series_catalog), so their rows live in the season-0 bucket.
            # Without this fallback a Season 1 request fell through to the
            # NEXT candidate - e.g. "Boruto Naruto Next Generations" served
            # "Naruto" season 1 streams.
            if not rows and season == 1:
                rows = SERIES.get((key, 0), [])
        else:
            rows = []
            for (k2, s2) in SERIES.keys():
                if k2 == key:
                    rows.extend(SERIES[(k2, s2)])
        if episode is not None:
            # Strict episode match. A requested episode the bucket does not
            # have must NEVER be answered with the whole season: the listing
            # then showed other episodes' streams under this episode's label
            # (Black Clover E52 - which the site does not have - listed
            # E1..E12). Keep looking in the next candidate instead; when no
            # candidate has it, the caller serves an empty list.
            rows = [r for r in rows if r.get("episode") == episode]
        if rows:
            break
    if not rows and season is not None:
        if candidates:
            matched_key = candidates[0][1]
            rows = [r for r in FALLBACK.get(matched_key, [])
                    if episode is None or r.get("episode") == episode]
    # Deduplicate: keep one row per (episode, lang), merging mq from all
    merged = {}
    for r in rows:
        lang = (r.get("lang") or "").strip().lower() or "hindi"
        ep_key = (r.get("episode"), lang, (r.get("dub") or "").strip().lower())
        if ep_key in merged:
            t = merged[ep_key]
            # Keep every provider URL from whichever row has it
            for f in ("mq", "hc", "dlb", "mg", "mf", "pg"):
                if not t.get(f) and r.get(f):
                    t[f] = r[f]
            if not t.get("ep_title") and r.get("ep_title"):
                t["ep_title"] = r["ep_title"]
            if not t.get("dub") and r.get("dub"):
                t["dub"] = r["dub"]
            for v in (r.get("variants") or []):
                _variant_add(t, v)
        else:
            merged[ep_key] = dict(r)
            merged[ep_key]["show_key"] = matched_key
    out_rows = list(merged.values())
    if matched_key is not None and episode is not None:
        # Binge-watching warms the next episodes in the background, so the
        # next "watch next" click has a ready cache (0 upstream latency).
        prefetch_next_episodes(matched_key, season, episode)
    return out_rows

def gather_movies(query_name):
    q = show_key(query_name)
    if not q:
        return []
    candidates = _inject_alias_candidates(
        query_name, None, _rank_candidates(q, None)[:10], MOVIE_DISPLAY)
    candidates = _strict_stream_candidates(
        query_name, candidates, MOVIE_DISPLAY)
    for s, key, _ in candidates:
        rows = MOVIES.get(key, [])
        if rows:
            # Deduplicate: keep one row per (episode, lang), merging mq/hc
            merged = {}
            for r in rows:
                lang = (r.get("lang") or "").strip().lower() or "hindi"
                ep_key = (r.get("episode"), lang, (r.get("dub") or "").strip().lower())
                if ep_key in merged:
                    t = merged[ep_key]
                    for f in ("mq", "hc", "dlb", "mg", "mf", "pg"):
                        if not t.get(f) and r.get(f):
                            t[f] = r[f]
                    if not t.get("ep_title") and r.get("ep_title"):
                        t["ep_title"] = r["ep_title"]
                    if not t.get("dub") and r.get("dub"):
                        t["dub"] = r["dub"]
                    for v in (r.get("variants") or []):
                        _variant_add(t, v)
                else:
                    merged[ep_key] = dict(r)
                    merged[ep_key]["show_key"] = key
            return list(merged.values())
    return []

def gather_all_episodes_for_key(key):
    all_rows = []
    for (k, s), rows in SERIES.items():
        if k == key:
            for r in rows:
                all_rows.append((s, r.get("episode") or 0, r))
    for r in FALLBACK.get(key, []):
        all_rows.append((r.get("season") or 0, r.get("episode") or 0, r))
    all_rows.sort(key=lambda x: (x[0], x[1]))
    return all_rows


def _enrichment_matches_title(enriched, display_name):
    """Reject stale TMDB cache entries that belong to a different title."""
    name = enriched.get("name") if isinstance(enriched, dict) else None
    if not name or not display_name:
        return False
    return _normalized_title_similarity(display_name, name) >= 0.88


def _normalized_title_similarity(first, second):
    """Symmetric title score; penalizes extra words that distinguish titles."""
    left = show_key(clean_display_title(first))
    right = show_key(clean_display_title(second))
    if not left or not right:
        return 0.0
    if left == right:
        return 1.0
    left_words, right_words = set(left.split()), set(right.split())
    union = left_words | right_words
    jaccard = len(left_words & right_words) / len(union) if union else 0.0
    sequence = difflib.SequenceMatcher(None, left, right).ratio()
    return 0.55 * sequence + 0.45 * jaccard


def _catalog_query_score(query, title):
    """Fuzzy token coverage for local search, tolerant of misspelled words."""
    query_key = show_key(query)
    title_key = show_key(title)
    if not query_key or not title_key:
        return 0.0
    if query_key == title_key:
        return 1.0
    if _title_aliases(query_key) & _title_aliases(title_key):
        return 1.0
    query_words = query_key.split()
    title_words = title_key.split()
    available = list(title_words)
    similarities = []
    for word in query_words:
        best = max(
            (difflib.SequenceMatcher(None, word, candidate).ratio()
             for candidate in available),
            default=0.0,
        )
        if best >= 0.72:
            similarities.append(best)
            best_word = max(
                available,
                key=lambda candidate: difflib.SequenceMatcher(
                    None, word, candidate
                ).ratio(),
            )
            available.remove(best_word)
    if not similarities:
        return 0.0
    coverage = len(similarities) / len(query_words)
    return coverage * (sum(similarities) / len(similarities))


# --------------------------------------------------------------------------
# TMDB enriched catalog/meta helpers - FAST PATH for offline
# --------------------------------------------------------------------------
def build_meta_preview_fast(key, display_name, type_hint):
    """Fast preview without network, only cache lookup"""
    ck = f"enrich:{type_hint}:{key}"
    tmdb_enriched = _tmdb_cache_get(ck)
    if tmdb_enriched and not _enrichment_matches_title(tmdb_enriched, display_name):
        tmdb_enriched = None
    if tmdb_enriched and tmdb_enriched.get("imdb_id"):
        meta_id = tmdb_enriched["imdb_id"]
    else:
        safe_key = re.sub(r"[^a-z0-9]+", "_", key)[:80].strip("_")
        meta_id = f"raretoons:{safe_key}"

    meta = {
        "id": meta_id,
        "type": type_hint,
        "name": tmdb_enriched["name"] if tmdb_enriched and tmdb_enriched.get("name") else display_name,
        "posterShape": "landscape",
    }
    if tmdb_enriched:
        poster = non_tmdb_poster(tmdb_enriched.get("poster"))
        if poster:
            meta["poster"] = poster
        if tmdb_enriched.get("background"):
            meta["background"] = tmdb_enriched["background"]
        if tmdb_enriched.get("overview"):
            meta["description"] = tmdb_enriched["overview"]
        else:
            meta["description"] = f"{display_name} - Hindi Dubbed available on RareToons"
        if tmdb_enriched.get("year"):
            meta["releaseInfo"] = tmdb_enriched["year"]
        if tmdb_enriched.get("genres"):
            meta["genres"] = tmdb_enriched["genres"]
        if tmdb_enriched.get("rating"):
            meta["imdbRating"] = str(tmdb_enriched["rating"])
        meta["_tmdb_id"] = tmdb_enriched.get("tmdb_id")
    else:
        meta["description"] = f"{display_name} - Hindi Dubbed (RareToonsIndia)"
    if not meta.get("poster"):
        meta["poster"] = local_poster_for(display_name, key)
    meta["_rare_key"] = key
    return meta

def build_meta_preview(key, display_name, type_hint, tmdb_enriched=None, api_key=None, use_network=True):
    """Build preview, optionally with network"""
    if tmdb_enriched is None:
        ck = f"enrich:{type_hint}:{key}"
        cached = _tmdb_cache_get(ck)
        if cached and _enrichment_matches_title(cached, display_name):
            tmdb_enriched = cached
        elif use_network:
            tmdb_enriched = enrich_show_from_tmdb(display_name, type_hint, api_key_override=api_key, use_network=True)
            if tmdb_enriched:
                _tmdb_cache_set(ck, tmdb_enriched, ttl=TMDB_CACHE_TTL)

    if tmdb_enriched and tmdb_enriched.get("imdb_id"):
        meta_id = tmdb_enriched["imdb_id"]
    else:
        safe_key = re.sub(r"[^a-z0-9]+", "_", key)[:80].strip("_")
        meta_id = f"raretoons:{safe_key}"

    meta = {
        "id": meta_id,
        "type": type_hint,
        "name": tmdb_enriched["name"] if tmdb_enriched and tmdb_enriched.get("name") else display_name,
        "posterShape": "landscape",
    }
    if tmdb_enriched:
        poster = non_tmdb_poster(tmdb_enriched.get("poster"))
        if poster:
            meta["poster"] = poster
        if tmdb_enriched.get("background"):
            meta["background"] = tmdb_enriched["background"]
        if tmdb_enriched.get("overview"):
            meta["description"] = tmdb_enriched["overview"]
        else:
            meta["description"] = f"{display_name} - Hindi Dubbed available on RareToons"
        if tmdb_enriched.get("year"):
            meta["releaseInfo"] = tmdb_enriched["year"]
        if tmdb_enriched.get("genres"):
            meta["genres"] = tmdb_enriched["genres"]
        if tmdb_enriched.get("rating"):
            meta["imdbRating"] = str(tmdb_enriched["rating"])
        if tmdb_enriched.get("tmdb_id"):
            meta["_tmdb_id"] = tmdb_enriched["tmdb_id"]
    else:
        meta["description"] = f"{display_name} - Hindi Dubbed (RareToonsIndia)"
    if not meta.get("poster"):
        meta["poster"] = local_poster_for(display_name, key)

    meta["_rare_key"] = key
    return meta

def build_full_meta(key, display_name, type_hint, base_id, tmdb_enriched=None, api_key=None, use_network=True, season_filter=None):
    preview = build_meta_preview(key, display_name, type_hint, tmdb_enriched, api_key, use_network=use_network)
    if type_hint == "series" and season_filter is not None:
        season_info = (
            SHOW_SEASON_META.get((key, season_filter))
            or SHOW_SEASON_META.get((key, 0))
        )
        # Apply the season poster before episode cards inherit it as their
        # thumbnail value.
        if season_info and season_info.get("poster"):
            preview["poster"] = season_info["poster"]
    rare_key = preview.pop("_rare_key", key)
    preview.pop("_tmdb_id", None)

    full = dict(preview)
    full["id"] = base_id

    asset_data = tmdb_enriched or _tmdb_cache_get(f"enrich:{type_hint}:{key}")
    image_match = None
    tmdb_id = (asset_data or {}).get("tmdb_id")
    if not tmdb_id:
        image_match = _tmdb_image_match(display_name, type_hint)
        tmdb_id = (image_match or {}).get("id")
    if tmdb_id:
        # TMDB key is used here for the title logo only
        logo = tmdb_media_logo(type_hint, tmdb_id)
        if logo:
            full["logo"] = logo

    if type_hint == "series":
        episodes = gather_all_episodes_for_key(rare_key)
        if season_filter is not None:
            episodes = [
                item for item in episodes
                if (item[0] or 1) == season_filter
            ]
        videos = []
        seen_se = set()
        episode_base_id = re.sub(r"__season_\d+$", "", base_id)
        for season, ep_num, row in episodes:
            if ep_num == 0:
                continue
            se_key = (season, ep_num)
            if se_key in seen_se:
                continue
            seen_se.add(se_key)
            vid_id = f"{episode_base_id}:{season}:{ep_num}"
            ep_title = (row.get("ep_title") or "").strip()
            title = (f"Episode {ep_num:02d} – {ep_title}"
                     if ep_title else f"Episode {ep_num:02d}")
            videos.append({
                "id": vid_id,
                "title": title,
                "season": season if season else 1,
                "episode": ep_num,
                # Keep episode cards aligned with the series/season artwork.
                "thumbnail": full.get("poster"),
                "overview": ep_title,
                "released": f"{full.get('releaseInfo', '2020')}-01-01T00:00:00.000Z"
            })
        videos.sort(key=lambda v: (v["season"], v["episode"]))
        # Episode thumbnails are intentionally NOT fetched from TMDB.
        full["videos"] = videos

    return full


def _series_catalog(search, skip, api_key=None):
    """Return one searchable catalog card per indexed season."""
    entries = []
    for (key, season), rows in SERIES.items():
        if not rows:
            continue
        # Seasonless fallback rows are merged into a real Season 1 card when
        # one exists; never emit two cards with the same season id.
        if season == 0 and (key, 1) in SERIES:
            continue
        info = SHOW_SEASON_META.get((key, season), {})
        name = info.get("name") or _season_card_title(
            SHOW_DISPLAY.get(key, key.title()), season or 1, key
        )
        entries.append({
            "key": key,
            "season": season or 1,
            "name": name,
            "poster": info.get("poster"),
            "count": len(rows),
        })

    if search:
        query = search
        scored = []
        for entry in entries:
            score = max(
                _catalog_query_score(query, entry["key"]),
                _catalog_query_score(query, entry["name"]),
            )
            if search.lower() in entry["name"].lower():
                score = max(score, 0.9)
            if score >= 0.80:
                scored.append((score, entry))
        scored.sort(key=lambda item: (
            -item[0], -item[1]["season"], -item[1]["count"],
            item[1]["name"].lower(),
        ))
        entries = [entry for _, entry in scored]
    else:
        entries.sort(key=lambda entry: (
            -entry["count"], entry["key"], -entry["season"]
        ))

    try:
        skip_i = max(0, int(skip)) if skip else 0
    except (TypeError, ValueError):
        skip_i = 0
    page_entries = entries[skip_i:skip_i + 100]
    metas = []
    for entry in page_entries:
        meta = build_meta_preview_fast(entry["key"], entry["name"], "series")
        meta["id"] = _season_catalog_id(entry["key"], entry["season"])
        meta["name"] = entry["name"]
        if entry["poster"]:
            meta["poster"] = entry["poster"]
        meta.pop("_rare_key", None)
        meta.pop("_tmdb_id", None)
        metas.append(meta)
    return {"metas": metas}


def handle_catalog_request(catalog_type, catalog_id, search, skip, api_key):
    """Fast catalog: no network unless search. Search uses single TMDB query."""
    if catalog_type == "series":
        return _series_catalog(search, skip, api_key=api_key)

    if catalog_type == "movie":
        if catalog_id == CURATED_MOVIE_CATALOG_ID:
            all_keys = [
                key for key in CURATED_MOVIE_CATALOG_KEYS if key in MOVIES
            ]
        else:
            all_keys = list(MOVIES.keys())
    else:
        all_keys = list(set(k for k, _ in SERIES.keys()) | set(FALLBACK.keys()))

    tmdb_results_map = {}  # matching TMDB enrichment for local catalog keys

    if search:
        # The local index is authoritative: external search may enrich a local
        # result, but must never create, rename, or suppress catalog matches.
        display_map = MOVIE_DISPLAY if catalog_type == "movie" else SHOW_DISPLAY
        query = search
        scored = []
        for key in all_keys:
            display = display_map.get(key, SHOW_DISPLAY.get(key, key))
            score = max(
                _catalog_query_score(query, key),
                _catalog_query_score(query, display),
            )
            if search.lower() in display.lower():
                score = max(score, 0.85)
            if score >= 0.80:
                scored.append((score, key))
        scored.sort(key=lambda item: (-item[0], -SHOW_EP_COUNT.get(item[1], 0)))
        filtered_keys = [key for _, key in scored]

        # Attach TMDB metadata only when its title independently matches one
        # of the already-selected local titles.
        tmdb_data = None
        try:
            if catalog_type == "movie":
                tmdb_data = tmdb_search_movie(search)
            else:
                tmdb_data = tmdb_search_tv(search)
                if not (tmdb_data or {}).get("results"):
                    tmdb_data = tmdb_search_multi(search)
        except Exception:
            tmdb_data = None

        for res in (tmdb_data or {}).get("results", [])[:20]:
            title = res.get("name") or res.get("title")
            if not title:
                continue
            best_key, best_score = None, 0.0
            for key in filtered_keys:
                display = display_map.get(key, SHOW_DISPLAY.get(key, key))
                score = max(_normalized_title_similarity(title, key),
                            _normalized_title_similarity(title, display))
                if score > best_score:
                    best_key, best_score = key, score
            if not best_key or best_score < 0.88 or best_key in tmdb_results_map:
                continue

            poster_path = res.get("poster_path")
            backdrop_path = res.get("backdrop_path")
            enriched = {
                "tmdb_id": res.get("id"),
                "imdb_id": None,
                "name": title,
                "poster": None,
                "background": f"{TMDB_BG_BASE}{backdrop_path}" if backdrop_path else None,
                "overview": res.get("overview"),
                "year": (res.get("first_air_date") or res.get("release_date") or "")[:4],
                "genres": [],
                "rating": res.get("vote_average"),
            }
            if poster_path or backdrop_path:
                _tmdb_cache_set(
                    f"enrich:{catalog_type}:{best_key}", enriched,
                    ttl=TMDB_CACHE_TTL,
                )
            tmdb_results_map[best_key] = enriched
    else:
        filtered_keys = sorted(all_keys, key=lambda k: -SHOW_EP_COUNT.get(k, 0))

    try:
        skip_i = max(0, int(skip)) if skip else 0
    except ValueError:
        skip_i = 0
    slice_keys = filtered_keys[skip_i:skip_i+100]

    metas = []
    for k in slice_keys:
        display_map = MOVIE_DISPLAY if catalog_type == "movie" else SHOW_DISPLAY
        disp = display_map.get(k, SHOW_DISPLAY.get(k, k.title()))
        th = "movie" if catalog_type == "movie" else "series"
        if k in tmdb_results_map:
            # use TMDB result we already have
            m = build_meta_preview(k, disp, th, tmdb_enriched=tmdb_results_map[k], use_network=False)
        else:
            # fast path, cache only
            m = build_meta_preview_fast(k, disp, th)
        m["name"] = disp
        if catalog_type == "movie":
            _, poster = _poster_match(disp, k)
            if poster:
                m["poster"] = poster
        m.pop("_rare_key", None)
        m.pop("_tmdb_id", None)
        metas.append(m)

    return {"metas": metas}


def _best_local_title_match(name, type_hint):
    display_map = MOVIE_DISPLAY if type_hint == "movie" else SHOW_DISPLAY
    for alias_key in _external_alias_keys(name):
        if alias_key in display_map:
            return alias_key, 1.0
    query = show_key(name)
    best_key = None
    best_score = 0.0
    for key, display in display_map.items():
        score = max(
            match_score(query, key),
            match_score(query, show_key(display)),
        )
        if score > best_score:
            best_key, best_score = key, score
    return best_key, best_score


def _cinemeta_only_meta(meta_type, meta_id, source):
    """Return useful Cinemeta metadata when a title is not in our stream index."""
    meta = {
        "id": meta_id,
        "type": meta_type,
        "name": source.get("name") or meta_id,
    }
    for source_key, target_key in (
        ("poster", "poster"),
        ("background", "background"),
        ("description", "description"),
        ("year", "releaseInfo"),
        ("genres", "genres"),
        ("imdbRating", "imdbRating"),
    ):
        value = source.get(source_key)
        if value:
            meta[target_key] = value
    meta["posterShape"] = "landscape"
    if meta_type == "series":
        meta["videos"] = []
    return meta


def handle_meta_request(meta_type, meta_id, api_key):
    key = None
    display_name = None
    tmdb_enriched = None
    type_hint = meta_type
    season_filter = None

    if meta_id.startswith("raretoons:"):
        safe = meta_id[len("raretoons:"):]
        season_match = re.search(r"__season_(\d+)$", safe)
        if season_match:
            season_filter = int(season_match.group(1))
            safe = safe[:season_match.start()]
        candidates = []
        for k in SHOW_DISPLAY.keys():
            sk = re.sub(r"[^a-z0-9]+", "_", k)[:80].strip("_")
            if sk == safe:
                key = k
                break
            if safe in sk or sk in safe:
                candidates.append(k)
        if not key and candidates:
            key = candidates[0]
        if key:
            display_map = MOVIE_DISPLAY if meta_type == "movie" else SHOW_DISPLAY
            display_name = display_map.get(key, SHOW_DISPLAY.get(key, key.title()))
            if season_filter is not None:
                season_info = (
                    SHOW_SEASON_META.get((key, season_filter))
                    or SHOW_SEASON_META.get((key, 0))
                )
                if season_info:
                    display_name = season_info.get("name") or display_name
            # try network enrichment for meta (single show, ok to network)
            tmdb_enriched = enrich_show_from_tmdb(display_name, type_hint, api_key_override=api_key, use_network=True)
        else:
            return None

    elif meta_id.startswith("tt"):
        if api_key:
            _tl.tmdb_key = api_key
        try:
            tmdb_info = get_tmdb_from_imdb(meta_id)
            if tmdb_info:
                t_type, t_id, t_data = tmdb_info
                if t_type == "movie":
                    details = tmdb_movie_details(t_id)
                else:
                    details = tmdb_tv_details(t_id)
                name = None
                if details:
                    name = details.get("title") or details.get("name") or t_data.get("title") or t_data.get("name")
                else:
                    name = t_data.get("title") or t_data.get("name")
                if name:
                    display_name = name
                    best_key, best_score = _best_local_title_match(
                        name, type_hint
                    )
                    if best_score >= 0.6:
                        key = best_key
                    else:
                        tmdb_enriched = enrich_show_from_tmdb(name, type_hint, api_key_override=api_key, use_network=True)
                        if not tmdb_enriched:
                            backdrop_path = (details.get("backdrop_path") if details else None) or t_data.get("backdrop_path")
                            tmdb_enriched = {
                                "tmdb_id": t_id,
                                "imdb_id": meta_id,
                                "name": name,
                                "poster": None,   # TMDB is not used for posters
                                "background": f"{TMDB_BG_BASE}{backdrop_path}" if backdrop_path else None,
                                "overview": (details.get("overview") if details else "") or t_data.get("overview"),
                                "year": ((details.get("release_date") or details.get("first_air_date") or "")[:4] if details else ""),
                                "genres": [g["name"] for g in details.get("genres", [])] if details and details.get("genres") else [],
                                "rating": details.get("vote_average") if details else None,
                            }
                        if not key:
                            full = {
                                "id": meta_id,
                                "type": type_hint,
                                "name": tmdb_enriched.get("name") or display_name,
                                "poster": (
                                    non_tmdb_poster(tmdb_enriched.get("poster"))
                                    or _cinemeta_poster(type_hint, meta_id)
                                ),
                                "background": tmdb_enriched.get("background"),
                                "description": tmdb_enriched.get("overview") or f"{display_name} - via TMDB",
                                "releaseInfo": tmdb_enriched.get("year"),
                                "genres": tmdb_enriched.get("genres"),
                                "posterShape": "landscape",
                            }
                            if type_hint == "series":
                                full["videos"] = []
                            return full
                    if key:
                        display_map = (
                            MOVIE_DISPLAY if type_hint == "movie"
                            else SHOW_DISPLAY
                        )
                        display_name = display_map.get(key, display_name)
                        tmdb_enriched = (
                            enrich_show_from_tmdb(
                                display_name, type_hint,
                                api_key_override=api_key, use_network=True,
                            )
                            or tmdb_enriched
                        )
            else:
                # Keep cached TMDB matches working, then use Cinemeta as the
                # no-key metadata source for standard Stremio/IMDb IDs.
                for ck, (exp, val) in list(_tmdb_cache.items()):
                    if exp > time.time() and isinstance(val, dict) and val.get("imdb_id") == meta_id:
                        name = val.get("name")
                        if name:
                            display_name = name
                            best_key, best_score = _best_local_title_match(
                                name, type_hint
                            )
                            if best_score >= 0.6:
                                key = best_key
                                display_map = (
                                    MOVIE_DISPLAY if type_hint == "movie"
                                    else SHOW_DISPLAY
                                )
                                display_name = display_map.get(key, display_name)
                                tmdb_enriched = val
                        break
                if not key:
                    cinema_meta = cinemeta_meta(type_hint, meta_id)
                    if cinema_meta:
                        display_name = cinema_meta.get("name") or meta_id
                        best_key, best_score = _best_local_title_match(
                            display_name, type_hint
                        )
                        if best_key and best_score >= 0.6:
                            key = best_key
                            display_map = (
                                MOVIE_DISPLAY if type_hint == "movie"
                                else SHOW_DISPLAY
                            )
                            display_name = display_map.get(key, display_name)
                            tmdb_enriched = _cinemeta_enrichment(
                                cinema_meta, meta_id
                            )
                        else:
                            return _cinemeta_only_meta(
                                type_hint, meta_id, cinema_meta
                            )
                if not key:
                    return None
        finally:
            if api_key:
                try:
                    delattr(_tl, 'tmdb_key')
                except AttributeError:
                    pass
    else:
        if meta_id.isdigit():
            try:
                tmdb_id = int(meta_id)
                if type_hint == "movie":
                    details = tmdb_movie_details(tmdb_id)
                    if details:
                        name = details.get("title")
                        display_name = name
                        q = show_key(name) if name else ""
                        best_key = None
                        best_score = 0
                        for k in SHOW_DISPLAY.keys():
                            sc = match_score(q, k)
                            if sc > best_score:
                                best_score = sc
                                best_key = k
                        if best_score >= 0.6:
                            key = best_key
                            tmdb_enriched = enrich_show_from_tmdb(display_name, type_hint, api_key_override=api_key, use_network=True)
                        else:
                            backdrop_path = details.get("backdrop_path")
                            return {
                                "id": meta_id,
                                "type": type_hint,
                                "name": name,
                                "poster": _cinemeta_poster(
                                    type_hint,
                                    get_imdb_from_tmdb(type_hint, tmdb_id),
                                ),
                                "background": f"{TMDB_BG_BASE}{backdrop_path}" if backdrop_path else None,
                                "description": details.get("overview"),
                                "releaseInfo": (details.get("release_date") or "")[:4],
                                "genres": [g["name"] for g in details.get("genres", [])],
                            }
                else:
                    details = tmdb_tv_details(tmdb_id)
                    if details:
                        name = details.get("name")
                        display_name = name
                        q = show_key(name) if name else ""
                        best_key = None
                        best_score = 0
                        for k in SHOW_DISPLAY.keys():
                            sc = match_score(q, k)
                            if sc > best_score:
                                best_score = sc
                                best_key = k
                        if best_score >= 0.6:
                            key = best_key
                            tmdb_enriched = enrich_show_from_tmdb(display_name, type_hint, api_key_override=api_key, use_network=True)
                        else:
                            backdrop_path = details.get("backdrop_path")
                            return {
                                "id": meta_id,
                                "type": type_hint,
                                "name": name,
                                "poster": _cinemeta_poster(
                                    type_hint,
                                    get_imdb_from_tmdb(type_hint, tmdb_id),
                                ),
                                "background": f"{TMDB_BG_BASE}{backdrop_path}" if backdrop_path else None,
                                "description": details.get("overview"),
                                "releaseInfo": (details.get("first_air_date") or "")[:4],
                                "genres": [g["name"] for g in details.get("genres", [])],
                                "videos": []
                            }
            except Exception:
                pass
        safe = meta_id
        for k in SHOW_DISPLAY.keys():
            sk = re.sub(r"[^a-z0-9]+", "_", k)[:80].strip("_")
            if sk == safe:
                key = k
                display_name = SHOW_DISPLAY.get(k)
                break

    if not key:
        return None
    if not display_name:
        display_name = SHOW_DISPLAY.get(key, key.title())

    full = build_full_meta(
        key, display_name, type_hint, meta_id, tmdb_enriched, api_key,
        use_network=True, season_filter=season_filter,
    )
    if season_filter is not None:
        season_info = (
            SHOW_SEASON_META.get((key, season_filter))
            or SHOW_SEASON_META.get((key, 0))
        )
        if season_info:
            full["name"] = season_info.get("name") or display_name
            if season_info.get("poster"):
                full["poster"] = season_info["poster"]
    return full

def parse_stream_id(stream_id):
    season = None
    episode = None
    base_id = stream_id

    if stream_id.startswith("raretoons:"):
        rest = stream_id[len("raretoons:"):]
        parts = rest.split(":")
        if len(parts) >= 3:
            try:
                s = int(parts[-2])
                e = int(parts[-1])
                season = s
                episode = e
                base_id = f"raretoons:{':'.join(parts[:-2])}"
                return base_id, season, episode
            except ValueError:
                pass
        if len(parts) >= 2:
            try:
                s = int(parts[-2])
                e = int(parts[-1])
                season = s
                episode = e
                base_id = f"raretoons:{':'.join(parts[:-2])}"
                return base_id, season, episode
            except ValueError:
                try:
                    e = int(parts[-1])
                    if len(parts) == 2:
                        episode = e
                        base_id = f"raretoons:{parts[0]}"
                        return base_id, season, episode
                except ValueError:
                    pass
        return base_id, None, None
    else:
        parts = stream_id.split(":")
        if len(parts) >= 3:
            try:
                season = int(parts[-2])
                episode = int(parts[-1])
                base_id = ":".join(parts[:-2])
                return base_id, season, episode
            except ValueError:
                pass
        elif len(parts) == 2:
            try:
                e = int(parts[1])
                base_id = parts[0]
                episode = e
                return base_id, season, episode
            except ValueError:
                pass
        return base_id, None, None

_SEASON_CARD_SUFFIX_RE = re.compile(r"__season_\d+$")


def _safe_catalog_key(key):
    return re.sub(r"[^a-z0-9]+", "_", key or "")[:80].strip("_")


def resolve_name_from_stream_base(base_id, api_key, type_hint=None):
    if base_id.startswith("raretoons:"):
        # Series catalog ids carry the season card suffix (``<key>__season_N``);
        # strip it before matching so a show whose key CONTAINS another show's
        # key is not mis-resolved (e.g. "boruto naruto next generations" must
        # not become "naruto"). Matching below is token-boundary based for the
        # same reason, and prefers the longest match.
        # Return the catalog KEY (not the display title): the caller looks the
        # rows up with show_key(name), and a display title can normalize to a
        # different key ("... Crunchyroll", "... Jio Cinema" posts), which used
        # to end in an empty stream list for those shows.
        safe = _SEASON_CARD_SUFFIX_RE.sub("", base_id[len("raretoons:"):])
        display_map = MOVIE_DISPLAY if type_hint == "movie" else SHOW_DISPLAY
        for k in display_map.keys():
            if _safe_catalog_key(k) == safe:
                return k
        best = None
        for k in display_map.keys():
            sk = _safe_catalog_key(k)
            if sk and (safe.startswith(sk + "_") or safe.endswith("_" + sk)):
                if best is None or len(sk) > len(_safe_catalog_key(best)):
                    best = k
        return best
    elif base_id.startswith("tt"):
        # Cinemeta is the default metadata source for Stremio IMDb IDs and
        # needs no TMDB key. Use it before the optional TMDB fallback.
        cinema_meta = cinemeta_meta(type_hint or "series", base_id)
        if cinema_meta and cinema_meta.get("name"):
            return cinema_meta["name"]
        # Try TMDB first
        if api_key:
            _tl.tmdb_key = api_key
        try:
            info = get_tmdb_from_imdb(base_id)
            if info:
                _, _, t_data = info
                name = t_data.get("title") or t_data.get("name")
                if name:
                    return name
        except Exception:
            pass
        finally:
            if api_key:
                try:
                    delattr(_tl, 'tmdb_key')
                except AttributeError:
                    pass
        # Fallback: check if we have a cached enrich that maps this IMDB to a show
        for ck, (exp, val) in list(_tmdb_cache.items()):
            if exp > time.time() and isinstance(val, dict) and val.get("imdb_id") == base_id:
                name = val.get("name")
                if name:
                    return name
        return None
    elif base_id.isdigit():
        if api_key:
            _tl.tmdb_key = api_key
        try:
            d = tmdb_tv_details(int(base_id))
            if d:
                return d.get("name")
            d = tmdb_movie_details(int(base_id))
            if d:
                return d.get("title")
        finally:
            if api_key:
                try:
                    delattr(_tl, 'tmdb_key')
                except AttributeError:
                    pass
        return None
    return None

# --------------------------------------------------------------------------
# manifest with TMDB
# --------------------------------------------------------------------------
def get_manifest(api_key=None, base_url=None):
    metadata_note = (
        "TMDB enrichment enabled." if api_key
        else "Cinemeta IMDb metadata enabled; TMDB enrichment is optional."
    )
    return {
        "id": "community.raretoons.stremio",
        "version": ADDON_VERSION,
        "name": "RareToons (Hindi / Tamil / Telugu)",
        "description": ("WatchMultQuality streams are served as in-app adaptive "
                        "HLS for every content row, proxied through the addon. "
                        f"{metadata_note}"),
        # Keep the logo on the addon host instead of depending on the old
        # RareAnimes image host. Stremio accepts the absolute same-origin URL
        # and this keeps the branding available when that host is unavailable.
        "logo": f"{base_url.rstrip('/')}/assets/logo.png" if base_url else "/assets/logo.png",
        "background": SITE_ROOT + "/wp-content/uploads/2024/08/bg2024.webp",
        "types": ["series", "movie"],
        "catalogs": [
            {
                "type": "series",
                "id": "raretoons_series",
                "name": "RareToons Hindi Dubbed",
                "extra": [
                    {"name": "search", "isRequired": False},
                    {"name": "skip", "isRequired": False}
                ]
            },
            {
                "type": "movie",
                "id": "raretoons_movies",
                "name": "RareToons Movies Hindi",
                "extra": [
                    {"name": "search", "isRequired": False},
                    {"name": "skip", "isRequired": False}
                ]
            },
            {
                "type": "movie",
                "id": CURATED_MOVIE_CATALOG_ID,
                "name": "Doraemon & Shin-chan Movies",
                "extra": [
                    {"name": "search", "isRequired": False},
                    {"name": "skip", "isRequired": False}
                ]
            }
        ],
        "resources": [
            {"name": "catalog", "types": ["series", "movie"], "idPrefixes": ["raretoons", "tt"]},
            {"name": "meta", "types": ["series", "movie"], "idPrefixes": ["raretoons", "tt"]},
            {"name": "stream", "types": ["series", "movie"], "idPrefixes": ["tt", "raretoons"]},
        ],
        "idPrefixes": ["tt", "raretoons"],
        "behaviorHints": {"configurable": False, "configurationRequired": False,
                          "adult": False, "p2p": False},
    }

# --------------------------------------------------------------------------
# http handler
# --------------------------------------------------------------------------
def _diagnose_upstream():
    """What can THIS host's IP reach? Open /diag on the deployed addon.

    For each upstream it reports the status a plain `requests` client gets
    and the status a Chrome-impersonated client gets. 403/503 on `plain`
    with 200 on `chrome` means the host's IP is accepted but the TLS
    fingerprint is not (fixed by curl_cffi); 403 on both means the host's IP
    range itself is blocked by the upstream's Cloudflare."""
    targets = {
        "rareanimes": SITE_ROOT + "/",
        "animetoonhindi": "https://animetoonhindi.com/",
        "player": "https://argon.razorshell.space/",
    }
    out = {"version": ADDON_VERSION,
           "curl_cffi": _curl_requests is not None,
           "public_url": PUBLIC_URL or None,
           "mq_inapp_hls": MQ_INAPP_HLS,
           "python": sys.version.split()[0], "checks": {}}
    try:
        out["egress_ip"] = requests.get("https://api.ipify.org", timeout=6).text.strip()
    except Exception as e:
        out["egress_ip"] = f"unavailable ({type(e).__name__})"
    for name, url in targets.items():
        row = {}
        try:
            row["plain"] = requests.get(url, headers={"User-Agent": UA},
                                        timeout=8).status_code
        except Exception as e:
            row["plain"] = f"{type(e).__name__}"
        imp = _impersonated_get(url, timeout=8)
        row["chrome"] = imp.status_code if imp is not None else None
        out["checks"][name] = row
    return out


class Handler(BaseHTTPRequestHandler):
    server_version = "RareToonsAddon/2.35.1"
    protocol_version = "HTTP/1.1"

    def end_headers(self):
        self._headers_sent = True
        return super().end_headers()

    def log_message(self, fmt, *args):
        # Keep-alive pings arrive every few minutes; don't drown the real log.
        if args and isinstance(args[0], str):
            parts = args[0].split(" ")          # "GET /health?ka=1 HTTP/1.1"
            if len(parts) > 1 and _is_health_path(parts[1]):
                return
        sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

    def _send_diag(self):
        """GET /diag - shows how this deployment sees itself and whether it
        can reach the upstream hosts (the usual reason /hls spins forever)."""
        out = {"version": ADDON_VERSION,
               "public_base_detected": self._public_base(),
               "PUBLIC_URL_env": PUBLIC_URL or None,
               "curl_cffi_chrome_impersonation": _curl_requests is not None,
               "durable_storage": {
                   "enabled": bool(_durable_store_enabled()),
                   "github": bool(os.environ.get("CATALOG_GH_TOKEN")
                                  and os.environ.get("CATALOG_GH_REPO")),
                   "s3": bool(os.environ.get("CATALOG_S3_BUCKET")),
                   "shows_in_memory": len(SHOWS)},
               "headers_seen": {k: self.headers.get(k) for k in (
                   "Host", "X-Forwarded-Host", "X-Forwarded-Proto",
                   "X-Original-Host", "Forwarded") if self.headers.get(k)},
               "upstream": {}}
        targets = {"rareanimes": SITE_ROOT + "/",
                   "animetoonhindi": "https://animetoonhindi.com/",
                   "animetoonhindi_store": "https://store.animetoonhindi.com/"}
        def probe(name, url):
            t0 = time.time()
            try:
                r = _impersonated_get(url, timeout=8) if _curl_requests else None
                how = "chrome-tls"
                if r is None:
                    r = requests.get(url, timeout=8, headers={"User-Agent": UA})
                    how = "requests"
                out["upstream"][name] = {"status": r.status_code, "via": how,
                                         "seconds": round(time.time() - t0, 2)}
                r.close()
            except Exception as e:
                out["upstream"][name] = {"error": type(e).__name__ + ": " + str(e)[:120],
                                         "seconds": round(time.time() - t0, 2)}
        ths = [threading.Thread(target=probe, args=a, daemon=True) for a in targets.items()]
        for t in ths: t.start()
        for t in ths: t.join(12)
        self._send(out)

    def _send_hold(self):
        """/health?hold=1 - a deliberately slow response that trickles a byte
        every 20s for up to HOLD seconds. The keep-alive thread keeps one of
        these open through the public URL: Fly's autostop stops a machine that
        has no active connections, and short pings every few minutes do not
        count as one."""
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        deadline = time.time() + _env_int("KEEPALIVE_HOLD_SECONDS", 300)
        try:
            while time.time() < deadline:
                self.wfile.write(b" \n")
                self.wfile.flush()
                time.sleep(20)
        except Exception:
            pass
        self.close_connection = True

    def _send_health(self):
        """Tiny liveness endpoint used by the self-ping (and by any external
        uptime monitor). Touches no TMDB / resolver / session-pool state, so it
        can never slow down or interfere with stream resolution."""
        body = json.dumps({
            "ok": True, "addon": "RareToons", "version": ADDON_VERSION,
            "uptime_s": int(time.time() - _START_TS),
            "keepalive": _keepalive_status(),
            "index_refresh": _index_refresh_status(),
            "link_heal": _link_heal_status(),
            "chrome_impersonation": _curl_requests is not None,
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not getattr(self, "_is_head", False):
            self.wfile.write(body)

    def _send(self, obj, code=200, cache_control="max-age=60"):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Cache-Control", cache_control)
        if cache_control == "no-store":
            self.send_header("X-Accel-Expires", "0")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not getattr(self, "_is_head", False):
            self.wfile.write(body)

    def do_HEAD(self):
        # Android/ExoPlayer, VLC and Stremio's server probe with HEAD before
        # they start playback; answering it correctly avoids "stream not
        # available" on players that treat a failed HEAD as fatal.
        self._is_head = True
        try:
            self.do_GET()
        finally:
            self._is_head = False

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.end_headers()

    def _forwarded_host(self):
        """Public host as seen by the client, across the proxy header
        variants used by Fly, Render, AntiDeploy, Cloudflare, nginx..."""
        hdr = self.headers
        for name in ("X-Forwarded-Host", "X-Original-Host", "X-Forwarded-Server"):
            v = (hdr.get(name) or "").split(",")[0].strip()
            if v:
                return v
        fwd = hdr.get("Forwarded") or ""            # RFC 7239: host=example.com
        m = re.search(r'(?i)(?:^|[;,\s])host="?([^;,"\s]+)', fwd)
        if m:
            return m.group(1)
        return (hdr.get("Host") or "").strip()

    def _public_base(self):
        """Public base URL (scheme://host) of this addon instance.

        Streams must be emitted as same-origin /mq|/hls URLs (the
        upstream signed URLs are IP-locked and fail in Stremio), so use the
        configured PUBLIC_URL first, then the request headers, then the host
        learned from an earlier public request."""
        if PUBLIC_URL:
            return PUBLIC_URL.rstrip("/")
        configured = _ka_auto_url or None
        host = self._forwarded_host()
        if not host:
            return configured
        h = host.split(":")[0].lower()
        if (h in ("localhost", "0.0.0.0", "::1", "[::1]")
                or h.startswith(("127.", "10.", "167.222.", "192.168."))
                or re.match(r"^172\.(1[6-9]|2\d|3[01])\.", h)
                or h.endswith((".local", ".internal", ".flycast"))):
            # Platform health checks / internal hops arrive with a private
            # Host. Use the configured/learned public URL instead of dropping
            # to raw (non-native) upstream links.
            return configured
        proto = (self.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip().lower()
        if proto not in ("http", "https"):
            m = re.search(r"(?i)proto=(https?)", self.headers.get("Forwarded") or "")
            proto = m.group(1).lower() if m else ""
        if proto not in ("http", "https"):
            if (self.headers.get("X-Forwarded-Ssl") or "").lower() == "on" \
                    or (self.headers.get("Front-End-Https") or "").lower() == "on":
                proto = "https"
        if proto not in ("http", "https"):
            # No proxy hint: a managed *.app/*.dev/*.io host is always HTTPS;
            # only plain host:port self-hosting falls back to http.
            port = host.split(":")[1] if ":" in host else ""
            proto = "http" if port and port not in ("443", "8443") else "https"
        return f"{proto}://{host}"

    def _extract_api_key(self, raw_path):
        parsed = urlparse(raw_path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        api_key = None

        for k in ("tmdbApiKey", "tmdb_api_key", "api_key", "tmdbKey"):
            if k in qs and qs[k]:
                api_key = qs[k][0].strip()
                break

        parts = path.strip("/").split("/")
        if parts and len(parts[0]) >= 20 and re.fullmatch(r"[A-Za-z0-9]{20,64}", parts[0]):
            if len(parts) > 1 and parts[1] in ("manifest.json", "catalog", "meta",
                                               "stream", "hls", "assets", ""):
                if not api_key:
                    api_key = parts[0]
                path = "/" + "/".join(parts[1:])
                if path == "/":
                    path = "/"

        effective_key = api_key or _get_effective_tmdb_key()
        return effective_key, path, qs

    @staticmethod
    def _parse_byte_range(rng, total=None):
        """'bytes=a-b' | 'bytes=a-' | 'bytes=-n' -> (start, end|None) or None.

        A suffix range ('bytes=-n', which MKV/MP4 players send to read the
        index at the end of the file) needs `total` to become absolute.
        """
        m = re.match(r"^\s*bytes=(\d*)-(\d*)\s*(?:,.*)?$", rng or "")
        if not m or (not m.group(1) and not m.group(2)):
            return None
        if not m.group(1):                       # suffix range
            if not total:
                return None
            n = min(int(m.group(2)), total)
            return total - n, total - 1
        start = int(m.group(1))
        end = int(m.group(2)) if m.group(2) else None
        if end is not None and end < start:
            return None
        return start, end

    # Order matters with `u` in the path: the master route is matched first.
    # A child may carry a container extension (`.ts`, `.m3u8`, `.bin`, ...)
    # appended by _rewrite_hls_manifest so players keep the segment type.
    _HLS_MASTER_RE = re.compile(r"^/hls/([A-Za-z0-9_\-]+)(?:\.m3u8?)?$")
    _HLS_RESOURCE_RE = re.compile(r"^/hls/([A-Za-z0-9_\-]+)/u/([A-Za-z0-9_\-]+)(?:\.[A-Za-z0-9]{1,5})?$")

    def _send_segment_bytes(self, data, ctype, client_range, is_head):
        """Send a fully buffered segment with correct Range/206 semantics."""
        total = len(data)
        status, body, extra = 200, data, []
        if client_range:
            p = self._parse_byte_range(client_range, total)
            if p is None or p[0] >= total:
                status, body = 416, b""
                extra.append(("Content-Range", f"bytes */{total}"))
            else:
                start = p[0]
                end = total - 1 if p[1] is None else min(p[1], total - 1)
                status, body = 206, data[start:end + 1]
                extra.append(("Content-Range", f"bytes {start}-{end}/{total}"))
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Expose-Headers", "*")
        self.send_header("Cache-Control", "no-store")
        # BeamUp's shared Nginx enables proxy_buffering and a 2-hour cache for
        # all responses. These opt-outs keep HLS segment bytes flowing to the
        # player immediately and prevent stale segment reuse at the edge.
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Accel-Expires", "0")
        self.send_header("Accept-Ranges", "bytes")
        for k, v in extra:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if not is_head and body:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _stream_hls_manifest(self, url, token, warm_variants=False,
                             send_error=True):
        """Serve one HLS resource through the addon.

        * An HLS playlist (`#EXTM3U`) is rewritten so every child URI
          (variant playlists, media segments, AES keys, EXT-X-MAP) is
          fetched from `/hls/{token}/u/<base64url>` - same-origin, CORS-open,
          Referer handled - which is what lets Stremio Web / Chromecast /
          strict players play the MultiQuality stream adaptively instead of
          opening a browser tab (`/proxy` alone would only proxy the master).
        * Segments and keys are streamed unchanged with their upstream type.
        * HLS CDNs sometimes require the player-page Referer: 401/403 are
          retried with the site's player referers before giving up.
        * Rewritten playlists are cached briefly (VOD text is static), and
          the master warms its variant playlists in the background - desktop
          players fetch every variant before starting, so this keeps the
          start path free of upstream round trips.

        Returns True when something was served, False when the upstream
        fetch failed entirely (the master route then degrades to the site's
        browser player instead of a dead 502).
        """
        is_head = getattr(self, "_is_head", False)
        client_range = (self.headers.get("Range") or "").strip()
        fetch_deadline = time.time() + _env_int("HLS_FETCH_BUDGET", 8)
        # Playlist cache hit: VOD playlists are static, and players refetch
        # them at every start/seek - the rewritten copy is byte-identical.
        # A background warm-up may be fetching this exact playlist right now:
        # joining it beats a second upstream round trip (~1-2 s).
        cached = _hls_playlist_get(token, url) or _hls_playlist_wait(token, url)
        if cached is not None:
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.apple.mpegurl")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "*")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("X-Accel-Expires", "0")
            self.send_header("Content-Length", str(len(cached)))
            self.send_header("Connection", "close")
            self.end_headers()
            if not is_head:
                self.wfile.write(cached)
            return True
        # Known media segment: serve it whole (cached / prefetched / retried)
        # so a seek or a flaky CDN hop never hands the player half a segment.
        if _hls_is_known_segment(url):
            _hls_mark_current(url)
            if (not client_range and not is_head
                    and _hls_seg_cache_get(url) is None
                    and _hls_tee_segment(self, url, token)):
                return True
            got = _hls_fetch_segment(url, token)
            if got is not None:
                self._send_segment_bytes(got[0], got[1], client_range, is_head)
                _hls_prefetch_after(url, token)
                return True
        upstream = None
        # This endpoint only serves HLS-chain resources (a MultiQuality
        # player), and such CDNs often require the player-page Referer for
        # segments/keys as well as playlists. Prefer the exact referer captured
        # during resolve/rewrite (`_hls_chain_referer` for children, the stored
        # per-URL referer for the master), then fall back to the site's
        # player referers.
        chain_ref = None
        with _hls_referers_lock:
            chain_ref = _hls_chain_referer.get(token) or _hls_referers.get(url)
        used_ref = None
        # Plain requests first: it is the fastest reliable path and avoids
        # curl_cffi's multi-second TLS/DNS setup on every new handler thread.
        # Hosts that reject plain clients are remembered, so only the first
        # fetch for such a host pays for Chrome impersonation.
        upstream, used_ref = _fetch_hls_upstream(
            url, referer=chain_ref,
            range_header=client_range or None,
            timeout=RESOLVE_TIMEOUT,
            deadline=fetch_deadline)
        if upstream is None:
            # send_error=False (the /hls master route) leaves the response
            # untouched so the caller can heal the link or degrade cleanly;
            # writing a 502 here made its own fallback append a second
            # response to the same connection.
            if send_error:
                self._send({"error": "hls upstream unavailable"}, 502)
            return False
        code = upstream.status_code
        # Remember the referer that actually worked for this chain so every
        # child of the same token (variants/segments/keys) replays it.
        if used_ref:
            with _hls_referers_lock:
                _hls_chain_referer[token] = used_ref
        try:
            it = upstream.iter_content(chunk_size=256 * 1024)
            first = b""
            for chunk in it:
                first = chunk
                break
            is_playlist = first.lstrip().startswith(b"#EXTM3U")
            proxy_prefix = f"/hls/{token}/u/"
            if is_playlist:
                body = first
                for chunk in it:
                    body += chunk
                text = body.decode("utf-8", "replace")
                payload = _rewrite_hls_manifest(text, url, proxy_prefix).encode("utf-8")
                _hls_playlist_put(token, url, payload)
                try:
                    _segs = _hls_register_segments(text, url)
                    for _u in _segs[:2 if _HLS_PREFETCH else 0]:
                        _hls_seg_pool.submit(_hls_fetch_segment, _u, token, False)
                except Exception:
                    pass
                self.send_response(200)
                self.send_header("Content-Type", "application/vnd.apple.mpegurl")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Access-Control-Expose-Headers", "*")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("X-Accel-Expires", "0")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                if not is_head:
                    self.wfile.write(payload)
                if warm_variants:
                    # Desktop players fetch every variant playlist before
                    # starting: warm them now so the start path stays local.
                    threading.Thread(
                        target=_warm_hls_variants,
                        args=(token, url, payload.decode("utf-8", "replace")),
                        daemon=True, name="hls-variant-warm").start()
                return True
            # Segment / key / init: pass the bytes through. Prefer the real
            # container type inferred from the child URL (`.ts` -> video/mp2t,
            # `.m4s`/`.mp4` -> video/mp4) when the CDN sends a generic type —
            # some players pick the demuxer from the Content-Type.
            ctype = upstream.headers.get("Content-Type") or ""
            if not ctype or "text" in ctype.lower() or "octet-stream" in ctype.lower():
                ctype = CONTENT_TYPES.get(_url_ext(url), "application/octet-stream")
            # Upstream ignored the client's Range (answered a whole 200):
            # slice it here so BYTERANGE players get the 206 they asked for.
            _cl = upstream.headers.get("Content-Length")
            if (client_range and code == 200 and _cl and _cl.isdigit()
                    and int(_cl) <= _HLS_SEG_MAX):
                data = first + b"".join(c for c in it if c)
                self._send_segment_bytes(data, ctype, client_range, is_head)
                return True
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "*")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("X-Accel-Expires", "0")
            self.send_header("Connection", "close")
            # Byte-range passthrough (EXT-X-BYTERANGE segments: the player
            # asks for a slice of one big file and needs the 206 + the
            # Content-Range header to place it).
            crange = upstream.headers.get("Content-Range")
            if crange:
                self.send_header("Content-Range", crange)
            aranges = upstream.headers.get("Accept-Ranges")
            if aranges:
                self.send_header("Accept-Ranges", aranges)
            clen = upstream.headers.get("Content-Length")
            if clen:
                self.send_header("Content-Length", clen)
            # Some HLS CDNs omit Content-Length on fMP4/TS responses. The
            # previous code only ended the headers inside `if clen`, leaving
            # Nuvio TV waiting for headers forever and showing a spinner.
            # HTTP/1.0 closes the connection after the body, so streaming
            # without a length is safe and works for live/chunked upstreams.
            self.end_headers()
            if not is_head:
                if first:
                    self.wfile.write(first)
                for chunk in it:
                    if chunk:
                        self.wfile.write(chunk)
            return True
        except (BrokenPipeError, ConnectionResetError):
            pass          # player seeked / closed the connection - normal
            return True
        except Exception as exc:
            try:
                self._send({"error": f"hls proxy failed: {exc}"}, 502)
            except Exception:
                pass
            return False
        finally:
            try:
                if upstream is not None:
                    upstream.close()
            except Exception:
                pass

    def do_GET(self):
        if _is_health_path(self.path):
            if "hold=1" in (self.path.split("?", 1)[1:] or [""])[0]:
                return self._send_hold()
            return self._send_health()
        if self.path.split("?", 1)[0].rstrip("/") == "/diag":
            return self._send_diag()
        try:                                    # fallback keep-alive URL source
            public_base = self._public_base()
            _note_public_base(public_base)
            _tl.public_base = public_base
        except Exception:
            pass
        effective_key, path, qs = self._extract_api_key(self.path)
        _tl.tmdb_key = effective_key
        try:
            path = path.rstrip("/") or "/"

            # ---- Pentagon direct route (/go/pg): try PixelDrain -> Pentagon
            # -> Magnum -> Phantom, redirect to the working file, proxy as
            # fallback ------------------------------------------------------
            m = re.match(
                rf"^/go/pg/({pentagon_stream._B64_RE})"
                rf"(?:\.[A-Za-z0-9]{{1,5}})?$", path)
            if m:
                pg_url = pentagon_stream.decode_token(m.group(1))
                if not pg_url:
                    self._send({"error": "bad token"}, 400)
                    return
                deadline = time.time() + max(5.0, GO_TOTAL_BUDGET)
                serve_pentagon_go(self, pg_url, deadline=deadline)
                return

            # ---- Stable direct play route (/go): fresh signed CDN URL +
            # 302 redirect, proxy stream fallback when resolution fails -----
            m = re.match(
                rf"^/go/(hc|dlb|mf)/({hc_stream._B64_RE})"
                rf"(?:\.[A-Za-z0-9]{{1,5}})?$", path)
            if m:
                route = m.group(1)
                zipper = hc_stream.decode_token(m.group(2))
                if not zipper:
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                deadline = time.time() + max(5.0, GO_TOTAL_BUDGET)
                if serve_direct_go(self, route, zipper, deadline=deadline):
                    return
                remaining = deadline - time.time()
                if remaining > 2.0:
                    fresh = _heal_zipper_bounded(
                        zipper, min(6.0, remaining - 1.0))
                    if (fresh and fresh != zipper
                            and serve_direct_go(self, route, fresh,
                                                deadline=deadline)):
                        return
                label = {"hc": "HubCloud", "dlb": "DLBeta",
                         "mf": "MediaFire"}[route]
                self._send({"error": f"{label} stream unavailable"}, 502)
                return

            # ---- Pentagon direct-file proxy (used for Multi Audio) --------
            m = re.match(rf"^/pg/({pentagon_stream._B64_RE})"
                         rf"(?:\.[A-Za-z0-9]{{1,5}})?$", path)
            if m:
                pg_url = pentagon_stream.decode_token(m.group(1))
                if not pg_url:
                    self._send({"error": "bad token"}, 400)
                    return
                pg_url = _live_alias(pg_url)
                if not pentagon_stream.serve(self, pg_url):
                    fresh = _heal_zipper_bounded(pg_url, 2.0)
                    if (fresh and fresh != pg_url
                            and pentagon_stream.is_pentagon_url(fresh)
                            and pentagon_stream.serve(self, fresh)):
                        return
                    self._send({"error": "Pentagon stream unavailable"}, 502)
                return

            # ---- HubCloud / DLBeta / MediaFire direct-file proxy ---------
            m = re.match(rf"^/hc/({hc_stream._B64_RE})(?:\.[A-Za-z0-9]{{1,5}})?$",
                         path)
            if m:
                zipper = hc_stream.decode_token(m.group(1))
                if not zipper:
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                if not hc_stream.serve(self, zipper):
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if (fresh and fresh != zipper
                            and hc_stream.serve(self, fresh)):
                        return
                    self._send({"error": "Direct stream unavailable"}, 502)
                return

            # ---- DLBeta direct-file proxy (separate route for clearer errors) ----
            m = re.match(rf"^/dlb/({hc_stream._B64_RE})(?:\.[A-Za-z0-9]{{1,5}})?$",
                         path)
            if m:
                zipper = hc_stream.decode_token(m.group(1))
                if not zipper:
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                if not hc_stream.serve(self, zipper):
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if (fresh and fresh != zipper
                            and hc_stream.serve(self, fresh)):
                        return
                    self._send({"error": "DLBeta stream unavailable"}, 502)
                return

            # ---- MediaFire direct-file proxy (separate route) --------------
            m = re.match(rf"^/mf/({hc_stream._B64_RE})(?:\.[A-Za-z0-9]{{1,5}})?$",
                         path)
            if m:
                zipper = hc_stream.decode_token(m.group(1))
                if not zipper:
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                if not hc_stream.serve(self, zipper):
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if (fresh and fresh != zipper
                            and hc_stream.serve(self, fresh)):
                        return
                    self._send({"error": "MediaFire stream unavailable"}, 502)
                return

            # ---- Mega direct-file proxy (AES-CTR decrypt on the fly) -----
            m = re.match(rf"^/mg/({mega_stream._B64_RE})(?:\.[A-Za-z0-9]{{1,5}})?$",
                         path)
            if m:
                zipper = mega_stream.decode_token(m.group(1))
                if not zipper:
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                if not mega_stream.serve(self, zipper):
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if (fresh and fresh != zipper
                            and mega_stream.serve(self, fresh)):
                        return
                    self._send({"error": "Mega stream unavailable"}, 502)
                return

            # ---- MQ HLS (logic copied 1:1 from the reference addon) --------
            # /mq/<token>.m3u8 resolves a supported zipper (wall -> juicy
            # decode -> HLS master) and rewrites the whole tree same-origin;
            # /mq/<token>/u/<b64>.<ext>[?rt=start-end] serves every variant,
            # segment, key and init slice of that tree.
            m = re.match(rf"^/mq/({mq_stream._B64_RE}+)\.m3u8$", path)
            if m:
                zipper = mq_stream._mq_decode_token(m.group(1))
                if not mq_stream.is_zipper_url(zipper):
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                if not mq_stream._mq_resolve(zipper)[0]:
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if fresh and mq_stream.is_zipper_url(fresh):
                        zipper = fresh
                mq_stream.serve_master(self, zipper)
                return

            m = re.match(rf"^/mq/({mq_stream._B64_RE}+)/u/"
                         rf"({mq_stream._B64_RE}+)(\.[A-Za-z0-9]{{1,5}})?$",
                         path)
            if m:
                zipper = mq_stream._mq_decode_token(m.group(1))
                if not mq_stream.is_zipper_url(zipper):
                    self._send({"error": "bad token"}, 400)
                    return
                zipper = _live_alias(zipper)
                mq_stream.serve_child(self, zipper, m.group(2),
                                      (m.group(3) or ".ts").lower(),
                                      rt=(qs.get("rt", [""])[0]
                                          if qs else ""))
                return

            if path in ("", "/"):
                self._send({"addon": "RareToons", "version": ADDON_VERSION,
                            "manifest": "/manifest.json",
                            "shows_indexed": len(SHOWS),
                            "stream_config": {
                                "multiquality": "hls (in-app, proxied)"
                                                if MQ_INAPP_HLS else "disabled",
                                "hubcloud": "direct file (proxied)",
                                "dlbeta": "direct file (proxied)",
                                "mediafire": "direct file (proxied)",
                                "mega": "direct file (decrypted + proxied)",
                            },
                            "endpoints": {
                                "mq": "/mq/{token}.m3u8 -> MultiQuality master + rewritten chain",
                                "hc": "/hc/{token}.mkv -> HubCloud / DLBeta / MediaFire direct file (proxy)",
                                "mg": "/mg/{token}.mkv -> Mega direct file (decrypt proxy)",
                                "hls": "/hls/{token}.m3u8 -> MultiQuality master + rewritten chain",
                            },
                            "resolver": {
                                "list_budget_s": LIST_BUDGET,
                            },
                            "tmdb_enabled": bool(effective_key),
                            "tmdb_key_configured": bool(effective_key),
                            "catalogs": [
                                "/catalog/series/raretoons_series.json",
                                "/catalog/movie/raretoons_movies.json",
                                f"/catalog/movie/{CURATED_MOVIE_CATALOG_ID}.json",
                            ]})
                return

            if path == "/diag":
                self._send(_diagnose_upstream())
                return

            if path == "/manifest.json":
                manifest = get_manifest(api_key=effective_key, base_url=public_base)
                return self._send(manifest)
            if path == "/assets/logo.png":
                try:
                    body = LOGO_FILE.read_bytes()
                except OSError:
                    return self._send({"error": "logo asset unavailable"}, 404)
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "public, max-age=86400, immutable")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                if not getattr(self, "_is_head", False):
                    self.wfile.write(body)
                return

            if path.startswith("/assets/poster/"):
                token = path.rsplit("/", 1)[-1]
                try:
                    token += "=" * (-len(token) % 4)
                    asset = json.loads(
                        base64.urlsafe_b64decode(token.encode("ascii")).decode("utf-8")
                    )
                except (ValueError, UnicodeError, json.JSONDecodeError):
                    self._send({"error": "invalid poster asset"}, 400)
                    return
                title = asset.get("title")
                media_type = asset.get("type")
                if (not isinstance(title, str) or len(title) > 180
                        or media_type not in ("series", "movie")):
                    self._send({"error": "invalid poster asset"}, 400)
                    return
                display_map = MOVIE_DISPLAY if media_type == "movie" else SHOW_DISPLAY
                allowed_titles = {
                    show_key(value)
                    for pair in display_map.items()
                    for value in pair
                }
                if show_key(title) not in allowed_titles:
                    self._send({"error": "unknown poster title"}, 404)
                    return
                # Legacy route kept for catalogs cached by older versions.
                # Posters are never fetched from TMDB.
                target = None
                if not target:
                    fallback = asset.get("fallback")
                    if not isinstance(fallback, str):
                        fallback = ""
                    parsed_fallback = urlparse(fallback or "")
                    if (parsed_fallback.scheme == "https"
                            and is_rare_site_host(parsed_fallback.hostname)
                            and parsed_fallback.path.startswith("/wp-content/uploads/")):
                        target = fallback
                if not target:
                    self._send({"error": "poster image unavailable"}, 404)
                    return
                self.send_response(302)
                self.send_header("Location", target)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Cache-Control", f"public, max-age={AUTO_REFRESH_SECONDS}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if path.startswith("/catalog/"):
                m = re.match(r"^/catalog/([^/]+)/([^/]+?)(?:/([^/]+))?\.json$", path)
                if not m:
                    m = re.match(r"^/catalog/([^/]+)/([^/]+)/([^/]+)$", path)
                if not m:
                    m2 = re.match(r"^/catalog/([^/]+)/([^/]+)\.json$", path)
                    if m2:
                        ctype, cid = m2.group(1), m2.group(2)
                        search = qs.get("search", [""])[0] if qs else ""
                        skip = qs.get("skip", [""])[0] if qs else ""
                        result = handle_catalog_request(ctype, cid, search, skip, effective_key)
                        self._send(result)
                        self.log_message("catalog %s %s search=%r skip=%s -> %d metas", ctype, cid, search, skip, len(result.get("metas", [])))
                        return
                    self._send({"error": "invalid catalog path"}, 404)
                    return

                ctype = m.group(1)
                cid = m.group(2)
                extra_raw = m.group(3) or ""
                extra_qs = parse_qs(extra_raw) if extra_raw else {}
                search = ""
                skip = ""
                if extra_qs.get("search"):
                    search = extra_qs["search"][0]
                if qs.get("search"):
                    search = qs["search"][0] or search
                if extra_qs.get("skip"):
                    skip = extra_qs["skip"][0]
                if qs.get("skip"):
                    skip = qs["skip"][0] or skip
                if not search and extra_raw and "=" not in extra_raw:
                    search = extra_raw

                result = handle_catalog_request(ctype, cid, search, skip, effective_key)
                self._send(result)
                self.log_message("catalog %s %s search=%r skip=%s -> %d metas", ctype, cid, search, skip, len(result.get("metas", [])))
                return

            if path.startswith("/meta/"):
                m = re.match(r"^/meta/([^/]+)/([^/]+)\.json$", path)
                if not m:
                    self._send({"error": "invalid meta path"}, 404)
                    return
                mtype, mid = m.group(1), m.group(2)
                mid = unquote(mid)
                meta = handle_meta_request(mtype, mid, effective_key)
                if meta:
                    self._send({"meta": meta})
                    self.log_message("meta %s %s -> %s", mtype, mid, meta.get("name"))
                else:
                    self._send({"meta": {}}, 404)
                    self.log_message("meta %s %s -> NOT FOUND", mtype, mid)
                return

            # MultiQuality HLS master: same token scheme, but the playlist
            # (and every child URI it references) is proxied + rewritten.
            m = self._HLS_MASTER_RE.match(path)
            if m:
                tok = m.group(1)
                zipper, idx = decode_watch_token(tok)
                if not mq_stream.is_zipper_url(zipper):
                    self._send({"error": "invalid hls token"}, 400)
                    return
                t0 = time.time()
                # verify_hls=False: the master is fetched (and validated)
                # right below - probing it first costs a full upstream round
                # trip on EVERY playback start, which is the visible
                # "takes forever to start" on desktop players.
                target, is_media = playback_target(zipper, idx, verify_hls=False)
                if not is_media or not _is_hls_url(target):
                    # No HLS master right now -> hand the player only the
                    # upstream browser/player fallback, never a direct file.
                    self.send_response(302)
                    self.send_header("Location", target)
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Access-Control-Expose-Headers", "*")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    self.log_message("hls %s#%d -> %s (%.1fs)", tok[:12], idx,
                                     target[:110], time.time() - t0)
                    return
                ok = self._stream_hls_manifest(target, tok, warm_variants=True,
                                               send_error=False)
                # Only heal while the request is still cheap: after a timeout
                # the CDN is unreachable and a second full ladder would just
                # double the user's wait (the old path could take 35-60 s).
                if ok is False and (time.time() - t0) < _env_int("HLS_HEAL_BUDGET", 5):
                    fresh = _heal_zipper_bounded(zipper, 2.0)
                    if fresh:
                        with _resolver_lock:
                            _pick_cache.pop((zipper, idx), None)
                        target, is_media = playback_target(
                            fresh, idx, verify_hls=False, _heal_attempted=True)
                        if is_media and _is_hls_url(target):
                            ok = self._stream_hls_manifest(
                                target, _token_for(fresh, idx),
                                warm_variants=True, send_error=False)
                            if ok is not False:
                                self.log_message("hls-healed %s#%d -> %s",
                                                 tok[:12], idx, target[:110])
                                return
                if ok is False:
                    # Dead master (expired signatures upstream): degrade to
                    # the site's browser player instead of a dead 502.
                    fallback = zipper
                    self.send_response(302)
                    self.send_header("Location", fallback)
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.send_header("Access-Control-Expose-Headers", "*")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    self.log_message("hls-degraded %s#%d -> %s (%.1fs)",
                                     tok[:12], idx, fallback[:110],
                                     time.time() - t0)
                    return
                self.log_message("hls %s#%d -> %s (%.1fs)", tok[:12], idx,
                                 target[:110], time.time() - t0)
                return

            # A rewritten child of an HLS chain (variant/segment/key/init).
            m = self._HLS_RESOURCE_RE.match(path)
            if m:
                tok, b64 = m.group(1), m.group(2)
                url = _unb64url(b64)
                if not url.lower().startswith(("http://", "https://")):
                    self._send({"error": "invalid hls resource"}, 400)
                    return
                self._stream_hls_manifest(url, tok)
                return

            m = re.match(r"^/stream/(series|movie)/([^/]+)\.json$", path)
            if m:
                stype = m.group(1)
                raw_id = unquote(m.group(2))
                base_id, season_from_id, episode_from_id = parse_stream_id(raw_id)

                name = qs.get("name", [""])[0] if qs else ""
                try:
                    season_q = int(qs.get("season", [""])[0]) if qs and qs.get("season", [""])[0] else None
                except ValueError:
                    season_q = None
                try:
                    episode_q = int(qs.get("episode", [""])[0]) if qs and qs.get("episode", [""])[0] else None
                except ValueError:
                    episode_q = None

                season = season_q if season_q is not None else season_from_id
                episode = episode_q if episode_q is not None else episode_from_id

                if not name:
                    resolved = resolve_name_from_stream_base(
                        base_id, effective_key, type_hint=stype
                    )
                    if resolved:
                        name = resolved
                    else:
                        if base_id.startswith("raretoons:"):
                            safe = _SEASON_CARD_SUFFIX_RE.sub(
                                "", base_id[len("raretoons:"):])
                            display_map = MOVIE_DISPLAY if stype == "movie" else SHOW_DISPLAY
                            for k, disp in display_map.items():
                                if _safe_catalog_key(k) == safe:
                                    name = k
                                    break

                t0 = time.time()
                public_base = self._public_base()
                # One shared deadline for the WHOLE request: listing stays
                # within ~LIST_BUDGET seconds. Direct providers resolve lazily
                # on play through the stable /go/ route (fresh signed URL or
                # addon proxy fallback).
                deadline = t0 + LIST_BUDGET
                streams = []
                if name:
                    if stype == "series":
                        rows = gather_episodes(name, season, episode)
                    else:
                        rows = gather_movies(name)
                    if rows:
                        streams = build_streams(rows, public_base, deadline)

                # If no name resolved from IMDB, try a broader local search
                # by checking if any cached TMDB enrichment maps to this IMDB id
                if not streams and not name and base_id.startswith("tt"):
                    for ck, (exp, val) in list(_tmdb_cache.items()):
                        if exp > time.time() and isinstance(val, dict) and val.get("imdb_id") == base_id:
                            cached_name = val.get("name")
                            if cached_name:
                                name = cached_name
                                if stype == "series":
                                    rows = gather_episodes(name, season, episode)
                                else:
                                    rows = gather_movies(name)
                                if rows:
                                    streams = build_streams(rows, public_base, deadline)
                                break

                # These cards can contain provider-signed URLs, so neither a
                # client nor BeamUp's edge should reuse an old stream list.
                self._send({"streams": streams}, cache_control="no-store")
                self.log_message("stream %s %r (base=%s) s/e=%s/%s name=%r -> %d streams (%.1fs)",
                                 stype, raw_id, base_id, season, episode, name, len(streams), time.time() - t0)
                return

            self._send({"error": "not found"}, 404)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            print(f"[http] {self.command} {self.path.split('?', 1)[0]} "
                  f"failed: {type(exc).__name__}: {exc}", flush=True)
            traceback.print_exc()
            try:
                if not getattr(self, "_headers_sent", False):
                    self._send({"error": "stream request failed"}, 502)
            except Exception:
                pass
        finally:
            try:
                delattr(_tl, 'tmdb_key')
            except AttributeError:
                pass
            try:
                delattr(_tl, 'public_base')
            except AttributeError:
                pass
            if _tmdb_cache_dirty and time.time() % 10 < 1:
                threading.Thread(target=_save_tmdb_cache, daemon=True).start()

# ------------------------------------------------- index auto-refresh -----
INDEX_AUTO_REFRESH = _env_flag("INDEX_AUTO_REFRESH", True)
INDEX_REFRESH_INTERVAL = AUTO_REFRESH_SECONDS
INDEX_REFRESH_FEED_PAGES = max(
    _env_int("INDEX_REFRESH_FEED_PAGES", 1), 1
)
INDEX_REFRESH_REST_PAGES = max(
    _env_int("INDEX_REFRESH_REST_PAGES", 2), 1
)
INDEX_REFRESH_MAX_HUBS = max(
    _env_int("INDEX_REFRESH_MAX_HUBS", 32), 1
)
_INDEX_REFRESH_STOP = threading.Event()
_INDEX_REFRESH_STATUS_LOCK = threading.Lock()
_INDEX_REFRESH_STATUS = {
    "enabled": INDEX_AUTO_REFRESH,
    "status": "not_started",
    "phase": "idle",
    "interval_s": INDEX_REFRESH_INTERVAL,
    "feed_pages": INDEX_REFRESH_FEED_PAGES,
    "rest_pages": INDEX_REFRESH_REST_PAGES,
    "completed_hubs": 0,
    "total_hubs": 0,
    "current_hub": None,
    "current_page": None,
    "priority_hubs": 0,
    "last_started_at": None,
    "last_progress_at": None,
    "last_checkpoint_at": None,
    "last_finished_at": None,
    "last_success_at": None,
    "last_error": None,
    "last_result": None,
}


def _update_index_refresh_status(**updates):
    with _INDEX_REFRESH_STATUS_LOCK:
        _INDEX_REFRESH_STATUS.update(updates)


def _index_refresh_status():
    with _INDEX_REFRESH_STATUS_LOCK:
        status = dict(_INDEX_REFRESH_STATUS)
        if status.get("last_result"):
            status["last_result"] = dict(status["last_result"])
        return status


# ---------------------------------------------------- all-link healing ----
# Every stored hub page is re-crawled on a 30-minute cycle. Changed or
# expired provider links (mq/hc/dlb/mg/mf) replace the old values in
# episodes_index.jsonl, and runtime caches are invalidated so listings and
# playback use the new links immediately.
LINK_HEAL_ENABLED = _env_flag("LINK_HEAL_ENABLED", True)
LINK_HEAL_INTERVAL = max(_env_int("LINK_HEAL_INTERVAL", 30 * 60), 60)
LINK_HEAL_WORKERS = max(_env_int("LINK_HEAL_WORKERS", 6), 1)
LINK_HEAL_START_DELAY = max(_env_int("LINK_HEAL_START_DELAY", 60), 0)
_INDEX_RUN_LOCK = threading.Lock()
_LINK_HEAL_STATUS_LOCK = threading.Lock()
_LINK_HEAL_STATUS = {
    "enabled": LINK_HEAL_ENABLED,
    "interval_s": LINK_HEAL_INTERVAL,
    "status": "not_started",
    "phase": "idle",
    "completed_hubs": 0,
    "total_hubs": 0,
    "last_started_at": None,
    "last_progress_at": None,
    "last_finished_at": None,
    "last_success_at": None,
    "last_error": None,
    "last_result": None,
}


def _update_link_heal_status(**updates):
    with _LINK_HEAL_STATUS_LOCK:
        _LINK_HEAL_STATUS.update(updates)


def _link_heal_status():
    with _LINK_HEAL_STATUS_LOCK:
        status = dict(_LINK_HEAL_STATUS)
        if status.get("last_result"):
            status["last_result"] = dict(status["last_result"])
        return status


def _utc_timestamp():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _reload_index():
    """Recompute the in-memory index from the (refreshed) files."""
    global SERIES, MOVIES, FALLBACK, SHOWS, SHOW_DISPLAY, MOVIE_DISPLAY
    global SHOW_EP_COUNT, SHOW_SEASON_META
    global POSTER_DATA, POSTERS_BY_KEY, _POSTER_DATA_ID
    POSTER_DATA = _load_poster_data()
    POSTERS_BY_KEY = _build_posters_by_key()
    _POSTER_DATA_ID = id(POSTER_DATA)
    (SERIES, MOVIES, FALLBACK, SHOWS,
     SHOW_DISPLAY, MOVIE_DISPLAY, SHOW_EP_COUNT, SHOW_SEASON_META) = load_index()


def _expire_runtime_caches():
    """Make stream links and posters re-check upstream after each cycle.

    Stream entries are only marked expired (not deleted): the resolver then
    serves the old answer instantly and re-resolves it in the background.
    """
    try:
        with _resolver_lock:
            _pick_cache.clear()
        with _hls_playlist_lock:
            _hls_playlist_cache.clear()
        hc_stream.clear_cache()
        mega_stream.clear_cache()
        pentagon_stream.clear_cache()
        _LIVE.expire_all()
        with _tmdb_lock:
            for key in [k for k in _tmdb_cache
                        if k.startswith(("search:", "images:"))
                        or ":images" in k]:
                _tmdb_cache.pop(key, None)
        with _cinemeta_lock:
            _cinemeta_cache.clear()
    except Exception as exc:
        print(f"[refresh] cache expiry failed: {type(exc).__name__}: {exc}",
              flush=True)


def _index_auto_refresh(feed_pages=INDEX_REFRESH_FEED_PAGES,
                        rest_pages=INDEX_REFRESH_REST_PAGES):
    """Pull shows newly uploaded to the site since the last crawl.

    The addon serves from the pre-crawled index, so every show uploaded
    after the last refresh is invisible (Stremio shows it via TMDB but the
    episode list comes back empty). This runs in a daemon thread every
    interval: it scans recent feeds and home links, crawls a small batch of
    new or changed hubs, and reloads only after the index changes. Any failure
    leaves the current index serving.
    """
    started_at = _utc_timestamp()
    _update_index_refresh_status(
        status="running",
        phase="discovering",
        completed_hubs=0,
        total_hubs=0,
        current_hub=None,
        current_page=None,
        priority_hubs=0,
        last_started_at=started_at,
        last_progress_at=started_at,
        last_checkpoint_at=None,
        last_error=None,
    )
    try:
        import refresh_index as _R
        def report_progress(update):
            _update_index_refresh_status(
                **update,
                last_progress_at=_utc_timestamp(),
            )

        def reload_checkpoint(update):
            _reload_index()
            now = _utc_timestamp()
            _update_index_refresh_status(
                **update,
                last_progress_at=now,
                last_checkpoint_at=now,
            )

        with _INDEX_RUN_LOCK:
            n = _R.run(
                feed_pages=feed_pages,
                rest_pages=rest_pages,
                max_hubs=INDEX_REFRESH_MAX_HUBS,
                quiet=True,
                progress_callback=report_progress,
                checkpoint_callback=reload_checkpoint,
            )
        if isinstance(n, dict) and (
                n.get("index_updated") or n.get("posters_updated")):
            _reload_index()
        result = {
            key: n.get(key)
            for key in ("targets", "new_hubs", "new_rows",
                        "new_store_rows", "fails", "shows",
                        "priority_hubs", "pending_hubs", "index_updated",
                        "posters_updated")
        } if isinstance(n, dict) else {}
        has_pending = (result.get("pending_hubs", 0) or 0) > 0
        status = "partial" if result.get("fails") or has_pending else "ok"
        finished_at = _utc_timestamp()
        status_updates = {
            "status": status,
            "phase": "pending" if has_pending else "complete",
            "completed_hubs": result.get("targets", 0) or 0,
            "total_hubs": (
                (result.get("targets", 0) or 0)
                + (result.get("pending_hubs", 0) or 0)
            ),
            "current_hub": None,
            "current_page": None,
            "priority_hubs": result.get("priority_hubs", 0) or 0,
            "last_progress_at": finished_at,
            "last_finished_at": finished_at,
            "last_error": None,
            "last_result": result,
        }
        if status == "ok":
            status_updates["last_success_at"] = finished_at
        _update_index_refresh_status(**status_updates)
        print(f"[refresh] {status}: +{result.get('new_hubs', 0)} hubs, "
              f"+{result.get('new_rows', 0)} episode rows, "
              f"fails={result.get('fails', 0)} "
              f"-> {'index reloaded' if result.get('index_updated') else 'index unchanged'} "
              f"({result.get('shows', len(SHOWS))} shows)", flush=True)
        return n
    except Exception as e:
        finished_at = _utc_timestamp()
        _update_index_refresh_status(
            status="error",
            phase="error",
            current_page=None,
            last_progress_at=finished_at,
            last_finished_at=finished_at,
            last_error=f"{type(e).__name__}: {e}"[:300],
            last_result=None,
        )
        print(f"[refresh] failed (serving the committed index): "
              f"{type(e).__name__}: {e}", flush=True)
        return None


def _index_auto_refresh_loop():
    """Refresh on startup, then on a non-overlapping interval."""
    next_run = time.monotonic()
    while not _INDEX_REFRESH_STOP.is_set():
        delay = max(0.0, next_run - time.monotonic())
        if _INDEX_REFRESH_STOP.wait(delay):
            break
        try:
            _index_auto_refresh(
                feed_pages=INDEX_REFRESH_FEED_PAGES,
                rest_pages=INDEX_REFRESH_REST_PAGES,
            )
        except BaseException as exc:      # never let the scheduler thread die
            print(f"[refresh] loop error: {type(exc).__name__}: {exc}",
                  flush=True)
        finally:
            _expire_runtime_caches()
        next_run += INDEX_REFRESH_INTERVAL
        now = time.monotonic()
        if next_run <= now:
            # If one scan takes longer than its interval, don't overlap it or
            # spin through missed runs; schedule a full interval from finish.
            next_run = now + INDEX_REFRESH_INTERVAL


def _link_heal_run():
    """Re-crawl every stored hub and replace changed/expired stream links."""
    started_at = _utc_timestamp()
    _update_link_heal_status(
        status="running",
        phase="crawling",
        completed_hubs=0,
        total_hubs=0,
        last_started_at=started_at,
        last_progress_at=started_at,
        last_error=None,
    )
    try:
        import refresh_index as _R

        def report_progress(update):
            _update_link_heal_status(
                completed_hubs=update.get("completed_hubs", 0),
                total_hubs=update.get("total_hubs", 0),
                last_progress_at=_utc_timestamp(),
            )

        def reload_checkpoint(update):
            _reload_index()
            _expire_runtime_caches()
            _update_link_heal_status(
                completed_hubs=update.get("completed_hubs", 0),
                total_hubs=update.get("total_hubs", 0),
                last_progress_at=_utc_timestamp(),
            )

        with _INDEX_RUN_LOCK:
            n = _R.run(
                feed_pages=INDEX_REFRESH_FEED_PAGES,
                rest_pages=INDEX_REFRESH_REST_PAGES,
                max_hubs=0,
                quiet=True,
                progress_callback=report_progress,
                checkpoint_callback=reload_checkpoint,
                force_all=True,
                workers=LINK_HEAL_WORKERS,
            )
        if isinstance(n, dict) and n.get("index_updated"):
            _reload_index()
        _expire_runtime_caches()
        result = {
            key: n.get(key)
            for key in ("targets", "new_hubs", "new_rows", "fails",
                        "shows", "index_updated", "posters_updated")
        } if isinstance(n, dict) else {}
        finished_at = _utc_timestamp()
        status = "partial" if result.get("fails") else "ok"
        updates = {
            "status": status,
            "phase": "complete",
            "completed_hubs": result.get("targets", 0) or 0,
            "total_hubs": result.get("targets", 0) or 0,
            "last_progress_at": finished_at,
            "last_finished_at": finished_at,
            "last_error": None,
            "last_result": result,
        }
        if status == "ok":
            updates["last_success_at"] = finished_at
        _update_link_heal_status(**updates)
        print(f"[heal] {status}: {result.get('targets', 0) or 0} hubs, "
              f"+{result.get('new_hubs', 0) or 0} new hubs, "
              f"+{result.get('new_rows', 0) or 0} rows, "
              f"posters={result.get('posters_updated', 0) or 0}, "
              f"fails={result.get('fails', 0) or 0} -> "
              f"{'index reloaded' if result.get('index_updated') else 'index unchanged'}",
              flush=True)
        return n
    except Exception as e:
        finished_at = _utc_timestamp()
        _update_link_heal_status(
            status="error",
            phase="error",
            last_progress_at=finished_at,
            last_finished_at=finished_at,
            last_error=f"{type(e).__name__}: {e}"[:300],
            last_result=None,
        )
        print(f"[heal] failed (serving the current index): "
              f"{type(e).__name__}: {e}", flush=True)
        return None


def _link_heal_loop():
    """Full link-healing cycle every LINK_HEAL_INTERVAL (30 min)."""
    if LINK_HEAL_START_DELAY:
        if _INDEX_REFRESH_STOP.wait(LINK_HEAL_START_DELAY):
            return
    while not _INDEX_REFRESH_STOP.is_set():
        try:
            _link_heal_run()
        except BaseException as exc:
            print(f"[heal] loop error: {type(exc).__name__}: {exc}",
                  flush=True)
        if _INDEX_REFRESH_STOP.wait(LINK_HEAL_INTERVAL):
            break


# ------------------------------------------------- keep-alive (anti-sleep) -----
# Free hosts spin an instance down after ~15 min without INBOUND traffic
# (Render free web services). A ping to localhost never leaves the box, so it
# doesn't count: the request has to come back in through the public URL. This
# thread pings our own public /health every few minutes, exactly like Movie Box.
#
# The public base prefers PUBLIC_URL / RARE_PUBLIC_URL, then the current public
# request host, then RENDER_EXTERNAL_URL or a host learned from earlier traffic.
# The ping is a plain `requests.get` on its own: it never touches the resolver
# session pool, the TMDB cache or any stream state.
ADDON_VERSION = "2.35.1"
_START_TS = time.time()
KEEPALIVE = _env_flag("KEEPALIVE", True)
# Must stay well under the host's idle limit (15 min on Render free).
KEEPALIVE_INTERVAL = min(max(_env_int("KEEPALIVE_INTERVAL", 120), 60), 600)


def _norm_public_url(u):
    u = (u or "").strip().rstrip("/")
    if u and not u.startswith(("http://", "https://")):
        u = "https://" + u
    return u


PUBLIC_URL = _norm_public_url(os.environ.get("PUBLIC_URL")
                              or os.environ.get("RARE_PUBLIC_URL")
                              or os.environ.get("RENDER_EXTERNAL_URL"))
_ka_lock = threading.Lock()
_ka_auto_url = None                 # learned from a Host header
_ka_stats = {"pings": 0, "fails": 0, "last_ok_ts": None, "last_error": None}


def _is_health_path(raw_path):
    p = (raw_path or "").split("?", 1)[0].rstrip("/")
    return p in ("/health", "/healthz", "/ping")


def _note_public_base(base):
    """Remember the first public-looking Host so we can ping ourselves even
    when no env var is set. `_public_base()` already returns None for
    localhost / private addresses."""
    global _ka_auto_url
    if not KEEPALIVE or PUBLIC_URL or not base or _ka_auto_url:
        return
    with _ka_lock:
        if not _ka_auto_url:
            _ka_auto_url = base.rstrip("/")
            print(f"[keepalive] armed from Host header: {_ka_auto_url}", flush=True)


def _keepalive_status():
    url = PUBLIC_URL or _ka_auto_url
    return {"enabled": KEEPALIVE, "url": url or None,
            "source": ("env" if PUBLIC_URL else "host-header" if url else None),
            "interval_s": KEEPALIVE_INTERVAL, **_ka_stats}


def _keepalive_once(url):
    """One self-ping. True only if the reply really came from this addon."""
    r = requests.get(url + "/health", params={"ka": int(time.time())},
                     headers={"User-Agent": "RareToons-keepalive",
                              "Accept": "application/json",
                              "Cache-Control": "no-cache"},
                     timeout=20)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")
    if (r.json() or {}).get("addon") != "RareToons":
        raise RuntimeError("reply was not from this addon")
    return True


KEEPALIVE_HOLD = _env_flag("KEEPALIVE_HOLD", True)


def _keepalive_hold_loop():
    """Keep ONE long-lived request open through the public URL so the host
    never sees the app as idle. Reconnects forever; never raises."""
    time.sleep(25)
    while True:
        url = PUBLIC_URL or _ka_auto_url
        if not url:
            time.sleep(10)
            continue
        try:
            with requests.get(url + "/health", params={"hold": 1},
                              stream=True, timeout=(10, 75),
                              headers={"User-Agent": "RareToons-keepalive"}) as r:
                for _ in r.iter_content(chunk_size=1):
                    pass
            time.sleep(1)
        except Exception:
            time.sleep(15)


def _keepalive_loop():
    """Never exits, never raises: a failed ping just waits for the next one."""
    global _ka_auto_url
    if KEEPALIVE_HOLD:
        threading.Thread(target=_keepalive_hold_loop, name="keepalive-hold",
                         daemon=True).start()
    time.sleep(20)                                  # let the server come up
    was_ok = None
    while True:
        url = PUBLIC_URL or _ka_auto_url
        if url:
            try:
                _keepalive_once(url)
                _ka_stats["pings"] += 1
                _ka_stats["last_ok_ts"] = int(time.time())
                _ka_stats["last_error"] = None
                if was_ok is not True:              # log transitions only
                    print(f"[keepalive] ok -> {url} every {KEEPALIVE_INTERVAL}s",
                          flush=True)
                was_ok = True
            except Exception as e:
                _ka_stats["fails"] += 1
                _ka_stats["last_error"] = f"{type(e).__name__}: {e}"[:200]
                if was_ok is not False:
                    print(f"[keepalive] ping failed ({url}): "
                          f"{_ka_stats['last_error']}", flush=True)
                was_ok = False
                if not PUBLIC_URL:                  # bad/spoofed Host: re-learn
                    with _ka_lock:
                        _ka_auto_url = None
        time.sleep(KEEPALIVE_INTERVAL)


def main():
    print(f"[addon] index: {len(SHOWS)} shows, "
          f"{sum(len(v) for v in SERIES.values())} season-ep buckets, "
          f"{len(MOVIES)} movie keys", flush=True)
    print(f"[addon] chrome TLS impersonation (curl_cffi): "
          f"{'enabled' if _curl_requests is not None else 'MISSING - MultiQuality native HLS will not play'}",
          flush=True)
    print(f"[addon] TMDB API: {'configured' if TMDB_API_KEY else 'not configured'}",
          flush=True)
    print(f"[addon] tmdb cache: {len(_tmdb_cache)} entries", flush=True)
    print(f"[addon] durable catalog storage: "
          f"{'enabled' if _durable_store_enabled() else 'local only'}",
          flush=True)
    print(f"[addon] latency budget: {LIST_BUDGET:.1f}s per /stream",
          flush=True)
    _stop_early_listener()              # free the port for the real server
    class _ThreadedHTTPServer(ThreadingHTTPServer):
        request_queue_size = 128
        daemon_threads = True
    httpd = _ThreadedHTTPServer((HOST, PORT), Handler)
    httpd.daemon_threads = True
    httpd.daemon_threads = True
    _READY.set()                        # waiting requests get their 307 now
    if INDEX_AUTO_REFRESH:
        threading.Thread(target=_index_auto_refresh_loop, name="index-refresh",
                         daemon=True).start()
        print(f"[addon] index auto-refresh: every "
              f"{INDEX_REFRESH_INTERVAL}s, up to {INDEX_REFRESH_MAX_HUBS} hubs, "
              f"{INDEX_REFRESH_FEED_PAGES} feed pages, "
              f"{INDEX_REFRESH_REST_PAGES} WordPress REST pages "
              f"(first run immediately)",
              flush=True)
    if LINK_HEAL_ENABLED:
        threading.Thread(target=_link_heal_loop, name="link-heal",
                         daemon=True).start()
        print(f"[heal] all-stream link healing: every {LINK_HEAL_INTERVAL}s, "
              f"{LINK_HEAL_WORKERS} workers, start delay "
              f"{LINK_HEAL_START_DELAY}s", flush=True)
    if KEEPALIVE:
        threading.Thread(target=_keepalive_loop, name="keepalive",
                         daemon=True).start()
        print(f"[addon] keep-alive: every {KEEPALIVE_INTERVAL}s -> "
              f"{PUBLIC_URL or 'auto (learned from first public request)'}",
              flush=True)
    print(f"[addon] listening on {HOST}:{PORT}", flush=True)
    import signal

    def _graceful_stop(signum, frame):
        # Fly/Heroku send SIGINT/SIGTERM when stopping a machine; exit cleanly
        # instead of dumping a KeyboardInterrupt traceback.
        raise SystemExit(0)

    for _sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(_sig, _graceful_stop)
        except (ValueError, OSError):
            pass
    try:
        httpd.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        print("[addon] shutting down", flush=True)
    finally:
        _INDEX_REFRESH_STOP.set()
        _save_tmdb_cache()

if __name__ == "__main__":
    main()
