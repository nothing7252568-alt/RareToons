#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MQ (WatchMultiQuality) stream pipeline.

The play path is copied 1:1 from the RareToons 3.4.2 addon (the fast one) so
every MQ stream in this project plays exactly like that addon:

    1. Provider zipper links may use a legacy data-href wall or the current
       StreamBeta page-issued `mq.embedUrl` config. Legacy wall hops use one
       cookie session (throttled to avoid parallel upstream walks).
    2. The Argon embed at https://argon.razorshell.space/embed/<id> carries
       _juicycodes("<blob>"): a symbol-map cipher (ported below)
       decoding to the JWPlayer config whose sources.file is the
       1080p/720p/360p HLS master (groovy.monster, JUICYCODES).
    3. /mq/... proxies rewrite the whole HLS tree same-origin.  The site's
       MQ variant playlists are #EXT-X-BYTERANGE slices of ONE resource -
       exploded to ?rt=start-end so no player ever downloads the whole
       file (the old "full download" bug).  Content is single-video +
       single-audio TS by site encoding.

Card naming/titles stay the project's own (addon.py builds them); this module
only resolves and serves the stream.
"""

import base64
import concurrent.futures as cf
import json
import os
import re
import threading
import time
from urllib.parse import urljoin, urlparse

# Chrome-TLS impersonation: the juicy.codes CDN validates the client's TLS
# fingerprint and answers plain requests with 403 "Invalid signature".
try:
    from curl_cffi import requests as creq
    _IMPERSONATE = {"impersonate": "chrome"}
except Exception:                                # not installed
    import requests as creq                       # type: ignore
    _IMPERSONATE = {}


# Keep the CDN TCP/TLS connection alive across the many playlist and segment
# requests made by one HLS playback.  Calling curl_cffi.get() directly creates
# a fresh easy handle for every segment; on groovy/juicy this turns each 4-8s
# segment into another TLS + DNS round trip and presents as player buffering.
_SESSION_POOL = []
_SESSION_POOL_LOCK = threading.Lock()
_SESSION_POOL_MAX = 8


def _new_session():
    try:
        return creq.Session(**_IMPERSONATE)
    except Exception:
        return None


def _checkout_session():
    with _SESSION_POOL_LOCK:
        if _SESSION_POOL:
            return _SESSION_POOL.pop()
    return _new_session()


def _checkin_session(session):
    if session is None:
        return
    with _SESSION_POOL_LOCK:
        if len(_SESSION_POOL) < _SESSION_POOL_MAX:
            _SESSION_POOL.append(session)
            return
    try:
        session.close()
    except Exception:
        pass


def _close_stream_response(response):
    """Close a streamed response and return its reusable session to the pool."""
    if response is None:
        return
    session = getattr(response, "_mq_session", None)
    try:
        response.close()
    finally:
        _checkin_session(session)


# --------------------------------------------------------------- config ---
def _env_int(key, default):
    try:
        return int(os.environ.get(key) or default)
    except Exception:
        return default


RESOLVE_TIMEOUT = _env_int("RESOLVE_TIMEOUT", 8)   # per upstream fetch, s
WALK_HOPS = _env_int("WALK_HOPS", 5)               # wall hops incl. final
WALK_BUDGET = _env_int("WALK_BUDGET", 10)          # per zipper, s
HLS_TTL = _env_int("HLS_TTL", 1800)                # zipper -> master URL
NEG_TTL = _env_int("NEG_TTL", 60)                  # failed resolve cache

SITE = "https://www.rareanimes.mov/"
ARGON = "https://argon.razorshell.space/"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

CONTENT_TYPES = {
    ".m3u8": "application/vnd.apple.mpegurl",
    ".ts": "video/mp2t",
    ".mp4": "video/mp4",
    ".vtt": "text/vtt",
    ".key": "application/octet-stream",
    ".png": "image/png",
    ".bin": "application/octet-stream",
}


CURRENT_PROVIDER_HOSTS = frozenset({
    "animetoonhindi.com", "www.animetoonhindi.com",
})
LEGACY_CACHED_PROVIDER_HOSTS = frozenset({
    "codedew.com", "www.codedew.com",
})
SUPPORTED_PROVIDER_HOSTS = CURRENT_PROVIDER_HOSTS | LEGACY_CACHED_PROVIDER_HOSTS


def is_provider_url(url):
    """Validate current-provider pages and old URLs still present in the cache."""
    try:
        parsed = urlparse(url or "")
        host = (parsed.hostname or "").lower().rstrip(".")
        return (parsed.scheme.lower() == "https"
                and host in SUPPORTED_PROVIDER_HOSTS
                and not parsed.username and not parsed.password
                and parsed.port in (None, 443))
    except Exception:
        return False


def normalize_provider_url(url):
    """Route legacy cached provider URLs to the current host, preserving path/query."""
    try:
        parsed = urlparse(url or "")
        host = (parsed.hostname or "").lower().rstrip(".")
        if (parsed.scheme.lower() != "https"
                or host not in LEGACY_CACHED_PROVIDER_HOSTS
                or parsed.username or parsed.password
                or parsed.port not in (None, 443)):
            return url
        current = ("animetoonhindi.com" if host == "codedew.com"
                   else "www.animetoonhindi.com")
        return parsed._replace(netloc=current).geturl()
    except Exception:
        return url


def is_zipper_url(url):
    """Validate zipper URLs, including legacy links during cache backfill."""
    try:
        return (is_provider_url(url)
                and (urlparse(url or "").path or "").rstrip("/").lower()
                == "/zipper")
    except Exception:
        return False


# ------------------------------------------------------------------ http ---
def upstream_get(url, referer=None, timeout=RESOLVE_TIMEOUT):
    """Cloudflare-fronted hosts need the impersonating client."""
    headers = {"User-Agent": UA, "Accept": "*/*",
               "Accept-Language": "en-US,en;q=0.9"}
    if referer:
        headers["Referer"] = referer
    session = _checkout_session()
    if session is None:
        return creq.get(url, headers=headers, timeout=timeout,
                        allow_redirects=True, **_IMPERSONATE)
    try:
        response = session.get(url, headers=headers, timeout=timeout,
                               allow_redirects=True)
        # Non-streaming responses have been consumed, so the connection can
        # safely go back into the pool before the caller inspects .text.
        _checkin_session(session)
        return response
    except Exception:
        _checkin_session(session)
        raise


def upstream_stream(url, referer=None, rng=None, timeout=30):
    """Streaming variant for /mq child proxying."""
    headers = {"User-Agent": UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    if rng:
        headers["Range"] = rng
    session = _checkout_session()
    if session is None:
        return creq.get(url, headers=headers, timeout=timeout, stream=True,
                        allow_redirects=True, **_IMPERSONATE)
    try:
        response = session.get(url, headers=headers, timeout=timeout,
                               stream=True, allow_redirects=True)
        # The handler owns the response for the duration of _pump(). It will
        # close it and return this session in serve_child's finally block.
        response._mq_session = session
        return response
    except Exception:
        _checkin_session(session)
        raise


# ------------------------------------------------------- MQ-HLS resolver ---
_JUICY_SYMBOLS = ["`", "%", "-", "+", "*", "$", "!", "_", "^", "="]


def _juicy_decode(blob):
    """Port of the site's _juicycodes(): base64 -> symbol-map digits ->
    4-digit groups -> chr(group % 1000 - salt); salt = last 3 chars
    (each ord()-100).  Returns the JWPlayer config JS/JSON."""
    salt = int("".join(str(ord(c) - 100) for c in blob[-3:]))
    body = blob[:-3]
    # site JS: replace(/_/g,"+").replace(/-/g,"/") then a base64 loop on
    # the STANDARD alphabet that simply skips characters outside it.
    t = re.sub(r"[^A-Za-z0-9+/=]", "",
               body.replace("-", "+").replace("_", "/"))
    s = base64.b64decode(t + "=" * (-len(t) % 4)).decode("latin-1")
    digits = "".join(
        str(_JUICY_SYMBOLS.index(c)) if c in _JUICY_SYMBOLS else "0"
        for c in s)
    return "".join(chr(int(digits[i:i + 4]) % 1000 - salt)
                   for i in range(0, len(digits) // 4 * 4, 4))


_EMB_RE    = re.compile(r'<iframe[^>]+src="([^"]*argon\.razorshell\.space[^"]*)"')
_BLOB_RE   = re.compile(r'_juicycodes\(\s*((?:"[A-Za-z0-9+/=_-]{1,}"\s*\+\s*)+'
                        r'"[A-Za-z0-9+/=_-]{1,}")\s*\)')
_MASTER_RE = re.compile(r'"file":"(https:[^"]+\.m3u8)"')
_WALL_RE   = re.compile(r'data-href="([^"]+)"')

_WALK_SEM    = threading.Semaphore(3)   # bound parallel provider walks
_hls_cache   = {}                       # zipper -> (expires, master, embed)
_hls_lock    = threading.Lock()
_MASTER_RES_RE = re.compile(r"RESOLUTION=\d+x(\d+)", re.I)


def _master_quality(master):
    """Highest variant height of an MQ master playlist, cached 6 h.
    Only called inside an already-paid time window (card resolve /
    play rewrite) so cards never wait an extra second for it."""
    q = ""
    try:
        r = upstream_get(master, referer=ARGON, timeout=5)
        if r.status_code == 200:
            hs = [int(h) for h in _MASTER_RES_RE.findall(r.text or "")]
            if hs:
                q = f"{max(hs)}p"
    except Exception:
        q = ""
    return q


# ---- stale-while-revalidate infra -----------------------------------------
# Cards must ALWAYS show: a transient upstream failure may never remove a
# previously-playable card.  So caches keep their last-good value forever;
# reads past the fresh window serve the stale value instantly and refresh
# in the background (deduped).  Play time (/mq/...) still re-resolves in
# the fresh window, so the player never gets an expired signed master.
_bg_lock     = threading.Lock()
_bg_inflight = set()


def _bg_once(key, fn):
    """Run fn() in a daemon thread, deduped per key while running."""
    with _bg_lock:
        if key in _bg_inflight:
            return
        _bg_inflight.add(key)

    def _wrap():
        try:
            fn()
        except Exception:
            pass
        finally:
            with _bg_lock:
                _bg_inflight.discard(key)

    threading.Thread(target=_wrap, daemon=True).start()


def _streambeta_mq_embed(text):
    """Extract a trusted Argon embed from the page-issued StreamBeta MQ config."""
    if not text:
        return None
    marker = "window.STREAMBETA_PLAYER_CONFIG"
    marker_at = text.find(marker)
    if marker_at < 0:
        return None
    equals_at = text.find("=", marker_at + len(marker))
    if equals_at < 0:
        return None
    try:
        config, _ = json.JSONDecoder().raw_decode(
            text[equals_at + 1:].lstrip())
    except (ValueError, json.JSONDecodeError):
        return None
    if not isinstance(config, dict):
        return None
    mq = config.get("mq")
    if not isinstance(mq, dict) or mq.get("enabled") is False \
            or mq.get("available") is False:
        return None

    candidates = [mq.get("embedUrl")]
    sources = mq.get("sources")
    if isinstance(sources, list):
        candidates.extend(source.get("embedUrl") for source in sources
                          if isinstance(source, dict))
    for candidate in candidates:
        if not isinstance(candidate, str) or len(candidate) > 2048:
            continue
        try:
            parsed = urlparse(candidate)
            port = parsed.port
        except ValueError:
            continue
        if (parsed.scheme.lower() == "https"
                and (parsed.hostname or "").lower() == "argon.razorshell.space"
                and port in (None, 443)
                and not parsed.username and not parsed.password
                and parsed.path.startswith("/embed/")
                and parsed.path.rstrip("/") != "/embed"
                and not parsed.fragment):
            return candidate
    return None


def _zipper_walk(zipper, deadline):
    """Follow legacy zipper walls or read the current StreamBeta MQ config.

    Legacy wall hops need one cookie Session. Returns
    (final_text, argon_embed_or_None, player_page_url).
    """
    zipper = normalize_provider_url(zipper)
    sess = creq.Session(**_IMPERSONATE)
    prev, url, text, player_page = SITE, zipper, "", zipper
    for _ in range(WALK_HOPS):
        if deadline and time.monotonic() > deadline:
            return text, None, player_page
        with _WALK_SEM:                     # global throttle: ONE fetch per hop
            r = sess.get(url, headers={"User-Agent": UA, "Accept": "*/*",
                                       "Accept-Language": "en-US,en;q=0.9",
                                       "Referer": prev},
                         timeout=RESOLVE_TIMEOUT, allow_redirects=True)
        player_page = str(getattr(r, "url", None) or url)
        text = r.text or ""
        m = _EMB_RE.search(text)
        if m:
            return text, m.group(1), player_page
        # Current StreamBeta pages expose the Argon URL in their page-issued
        # MQ config instead of rendering it as a static iframe.
        embed = _streambeta_mq_embed(text)
        if embed:
            return text, embed, player_page
        hop = _WALL_RE.search(text)
        if not hop:
            return text, None, player_page  # e.g. hubcloud download drive
        prev = player_page
        url = urljoin(player_page, hop.group(1).replace("&amp;", "&"))
    return text, None, player_page


def _mq_resolve(zipper, stale_ok=False):
    """zipper -> (master_m3u8_url, embed_url).  Wall -> argon iframe ->
    embed page -> juicy blob -> JWPlayer config.

    stale_ok=False (PLAY time): fresh window only (HLS_TTL, 30 min) - a
    signed master past its window is re-walked so the player never gets
    an expired URL.  stale_ok=True (CARD LISTING): any last-good master
    is served instantly and refreshed in the background; a fresh-walk
    failure keeps the stale value instead of negative-caching it, so an
    existing card can never disappear because of a transient error."""
    zipper = normalize_provider_url(zipper)
    now = time.time()
    with _hls_lock:
        hit = _hls_cache.get(zipper)
    if hit:
        exp, master, embed = hit
        if master and (exp > now or stale_ok):
            if exp <= now:                       # stale serve -> refresh
                _bg_once(("mq", zipper),
                         lambda: _mq_resolve(zipper))
            return master, embed
        if not master and exp > now:
            return None, None                    # inside negative window
    embed = master = None
    deadline = time.monotonic() + WALK_BUDGET
    try:
        _, embed, player_page = _zipper_walk(zipper, deadline)
        if embed and time.monotonic() < deadline:
            # Argon generates the HLS signature from the actual provider
            # player-page request context, not from the original zipper URL.
            ep = upstream_get(embed, referer=player_page or zipper).text or ""
            b = _BLOB_RE.search(ep)
            if b:
                blob = "".join(re.findall(r'"([A-Za-z0-9+/=_-]*)"', b.group(1)))
                mm = _MASTER_RE.search(_juicy_decode(blob))
                if mm:
                    master = mm.group(1).replace("\\/", "/")
    except Exception:
        pass
    if master:
        with _hls_lock:
            _hls_cache[zipper] = (now + HLS_TTL, master, embed)
        return master, embed
    if hit and hit[1]:                           # keep the card alive
        _bg_once(("mq", zipper), lambda: _mq_resolve(zipper))
        return hit[1], hit[2]
    with _hls_lock:
        _hls_cache[zipper] = (now + NEG_TTL, None, None)
    return None, None


def _mq_token(zipper):
    return base64.urlsafe_b64encode(zipper.encode()).decode().rstrip("=")


def _mq_decode_token(token):
    try:
        return base64.urlsafe_b64decode(
            token + "=" * (-len(token) % 4)).decode()
    except Exception:
        return ""


def hls_url(base, zipper):
    """Same-origin /mq master URL - the play URL every MQ stream uses."""
    if not base or not zipper:
        return None
    return f"{base}/mq/{_mq_token(zipper)}.m3u8"


def prefetch(zipper):
    """Warm resolve + master/variant playlists before the play tap."""
    if zipper:
        _bg_once(("mq-chain", zipper), lambda: _mq_warm_playlist_chain(zipper))


# ---------------------------------------------------- /mq HLS rewriter -----
_B64_RE = r"[A-Za-z0-9_\-]"
_URL_ATTR_RE = re.compile(r'URI="([^"]+)"')


def _u64(text):
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


def _u64d(text):
    try:
        return base64.urlsafe_b64decode(
            text + "=" * (-len(text) % 4)).decode()
    except Exception:
        return ""


def _rewrite_m3u8(text, base_url, proxy_prefix):
    """Rewrite every URI in an HLS playlist to same-origin /mq/u/<b64>:
    absolute + relative URLs, variant lines, segment lines, URI="..."
    attributes.  #EXT-X-BYTERANGE is EXPLODED into the segment URL
    (?rt=start-end) so a player that ignores the tag never downloads the
    whole origin resource (the "full download" bug)."""
    out, br, last_end = [], None, 0
    for line in text.splitlines():
        ls = line.strip()
        if not ls:
            continue
        if ls.startswith("#EXT-X-BYTERANGE"):
            mb = re.match(r"#EXT-X-BYTERANGE:(\d+)(?:@(\d+))?", ls)
            if mb:
                ln = int(mb.group(1))
                st = int(mb.group(2)) if mb.group(2) is not None else last_end
                br = (st, st + ln - 1)
                last_end = st + ln
            continue
        if ls.startswith(("#EXT-X-KEY", "#EXT-X-MAP", "#EXT-X-MEDIA",
                          "#EXT-X-I-FRAME")):
            def _attr(mm):
                u = urljoin(base_url, mm.group(1))
                ext = ".key" if "KEY" in ls[:12] else ".bin"
                return f'URI="{proxy_prefix}/u/{_u64(u)}{ext}"'
            out.append(_URL_ATTR_RE.sub(_attr, ls))
        elif ls.startswith("#"):
            out.append(ls)
        else:
            u = urljoin(base_url, ls)
            ext = ".m3u8" if ".m3u8" in u.lower() else ".ts"
            seg = f"{proxy_prefix}/u/{_u64(u)}{ext}"
            if br:
                seg += f"?rt={br[0]}-{br[1]}"
                br = None
            out.append(seg)
    return "\n".join(out) + "\n"


_HTML_HEADS = (b"<!DO", b"<htm")

# MQ segment read-ahead: after the player asks for a segment, fetch the next
# two playlist entries in the background. Byte-range resources are prefetched
# only when the CDN honors the exact Range request (206); this avoids silently
# downloading the full combined media file from origins that ignore Range.
MQ_PREFETCH = max(0, min(_env_int("MQ_PREFETCH", 4), 6))
MQ_SEG_CACHE_BYTES = max(8, _env_int("MQ_SEG_CACHE_MB", 96)) * 1024 * 1024
MQ_SEG_MAX_BYTES = max(1, _env_int("MQ_SEG_MAX_MB", 16)) * 1024 * 1024
MQ_SEG_CACHE_TTL = max(60, _env_int("MQ_SEG_CACHE_TTL", 600))
MQ_SEG_JOIN_MS = max(200, _env_int("MQ_SEG_JOIN_MS", 6000))
MQ_PLAYLIST_TTL = max(30, _env_int("MQ_PLAYLIST_TTL", 300))
MQ_PLAYLIST_MAX = max(8, _env_int("MQ_PLAYLIST_MAX", 96))
MQ_SEG_WORKERS = max(2, min(_env_int("MQ_SEG_WORKERS", 4), 8))
_mq_seg_cache = {}       # (url, range) -> (expiry, body, content-type)
_mq_seg_cache_bytes = [0]
_mq_seg_order = {}       # (url, range) -> (ordered keys, index)
_mq_seg_inflight = {}    # (url, range) -> threading.Event
_mq_seg_lock = threading.Lock()
_mq_seg_pool = cf.ThreadPoolExecutor(max_workers=MQ_SEG_WORKERS,
                                     thread_name_prefix="mq-seg-warm")
_mq_playlist_cache = {}  # key -> (expiry, upstream playlist text)
_mq_playlist_lock = threading.Lock()


def _mq_pl_key(kind, zipper, target=""):
    return (kind, zipper, target)


def _mq_pl_get(key):
    with _mq_playlist_lock:
        ent = _mq_playlist_cache.get(key)
        if not ent:
            return None
        if ent[0] <= time.time():
            _mq_playlist_cache.pop(key, None)
            return None
        return ent[1]


def _mq_pl_put(key, text):
    if not text:
        return
    with _mq_playlist_lock:
        _mq_playlist_cache[key] = (time.time() + MQ_PLAYLIST_TTL, text)
        while len(_mq_playlist_cache) > MQ_PLAYLIST_MAX:
            _mq_playlist_cache.pop(next(iter(_mq_playlist_cache)))


def _mq_pl_drop(zipper):
    with _mq_playlist_lock:
        for key in [k for k in _mq_playlist_cache if k[1] == zipper]:
            _mq_playlist_cache.pop(key, None)


def _mq_master_variants(text, master_url):
    urls = []
    for line in (text or "").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        if ".m3u8" not in s.lower():
            continue
        u = urljoin(master_url, s)
        if u not in urls:
            urls.append(u)
    return urls


def _mq_warm_variants(zipper, master_text, master_url):
    """Warm every variant playlist into the playlist cache (small files)."""
    for vurl in _mq_master_variants(master_text, master_url):
        vkey = _mq_pl_key("variant", zipper, vurl)
        if _mq_pl_get(vkey) is not None:
            continue
        try:
            r = upstream_get(vurl, referer=ARGON, timeout=20)
        except Exception:
            continue
        if r is not None and r.status_code == 200:
            _mq_pl_put(vkey, r.text or "")


def _mq_warm_playlist_chain(zipper):
    """Resolve the zipper and cache master + variant playlists ahead of play."""
    master, _ = _mq_resolve(zipper)
    if not master:
        return False
    mkey = _mq_pl_key("master", zipper)
    text = _mq_pl_get(mkey)
    if text is None:
        try:
            r = upstream_get(master, referer=ARGON, timeout=RESOLVE_TIMEOUT)
        except Exception:
            return False
        if r is None or r.status_code != 200:
            return False
        text = r.text or ""
        _mq_pl_put(mkey, text)
    _mq_warm_variants(zipper, text, master)
    return True


def _mq_seg_key(url, rng=None):
    return url, rng or ""


def _mq_register_segments(text, base_url):
    """Remember media-playlist order, preserving expanded byte ranges."""
    if "#EXT-X-STREAM-INF" in text:
        return []
    keys, byte_range, last_end = [], None, 0
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith("#EXT-X-BYTERANGE:"):
            m = re.match(r"#EXT-X-BYTERANGE:(\d+)(?:@(\d+))?", s)
            if m:
                length = int(m.group(1))
                start = int(m.group(2)) if m.group(2) is not None else last_end
                byte_range = f"bytes={start}-{start + length - 1}"
                last_end = start + length
            continue
        if s.startswith("#"):
            continue
        key = _mq_seg_key(urljoin(base_url, s), byte_range)
        keys.append(key)
        byte_range = None
    if keys:
        with _mq_seg_lock:
            for i, key in enumerate(keys):
                _mq_seg_order[key] = (keys, i)
            while len(_mq_seg_order) > 20000:
                _mq_seg_order.pop(next(iter(_mq_seg_order)))
    return keys


def _mq_cache_get(key):
    with _mq_seg_lock:
        item = _mq_seg_cache.get(key)
        if not item:
            return None
        if item[0] <= time.time():
            _mq_seg_cache.pop(key, None)
            _mq_seg_cache_bytes[0] -= len(item[1])
            return None
        return item[1], item[2]


def _mq_cache_put(key, body, ctype):
    if not body or len(body) > MQ_SEG_MAX_BYTES:
        return
    with _mq_seg_lock:
        old = _mq_seg_cache.pop(key, None)
        if old:
            _mq_seg_cache_bytes[0] -= len(old[1])
        _mq_seg_cache[key] = (time.time() + MQ_SEG_CACHE_TTL, body, ctype)
        _mq_seg_cache_bytes[0] += len(body)
        while _mq_seg_cache_bytes[0] > MQ_SEG_CACHE_BYTES and _mq_seg_cache:
            oldest = next(iter(_mq_seg_cache))
            _mq_seg_cache_bytes[0] -= len(_mq_seg_cache.pop(oldest)[1])


def _mq_fetch_for_cache(key):
    url, rng = key
    response = None
    try:
        response = upstream_stream(url, referer=ARGON, rng=rng or None,
                                   timeout=30)
        if rng:
            # Never let a range-ignoring CDN make a prefetch download the
            # entire packed video; the normal playback path handles that case.
            if response.status_code != 206:
                return
            m = re.match(r"bytes=(\d+)-(\d+)", rng)
            expected = int(m.group(2)) - int(m.group(1)) + 1 if m else 0
        else:
            if response.status_code != 200:
                return
            expected = 0
        content_length = response.headers.get("Content-Length", "")
        if content_length.isdigit() and int(content_length) > MQ_SEG_MAX_BYTES:
            return
        body = bytearray()
        for chunk in response.iter_content(64 * 1024):
            if not chunk:
                continue
            body.extend(chunk)
            if len(body) > MQ_SEG_MAX_BYTES:
                return
        if expected and len(body) != expected:
            return
        if content_length.isdigit() and len(body) != int(content_length):
            return
        ctype = response.headers.get("Content-Type") or ""
        if not ctype or "text" in ctype.lower() or "octet-stream" in ctype.lower():
            ctype = CONTENT_TYPES.get(".ts", "video/mp2t")
        _mq_cache_put(key, bytes(body), ctype)
    except Exception:
        return
    finally:
        _close_stream_response(response)


def _mq_prefetch_after(key):
    if not MQ_PREFETCH:
        return
    with _mq_seg_lock:
        order = _mq_seg_order.get(key)
        if not order:
            return
        keys, index = order
        upcoming = keys[index + 1:index + 1 + MQ_PREFETCH]
        for candidate in upcoming:
            cached = _mq_seg_cache.get(candidate)
            if cached and cached[0] > time.time():
                continue
            if candidate in _mq_seg_inflight:
                continue
            ev = threading.Event()
            _mq_seg_inflight[candidate] = ev
            try:
                _mq_seg_pool.submit(_mq_prefetch_worker, candidate)
            except RuntimeError:
                _mq_seg_inflight.pop(candidate, None)
                ev.set()


def _mq_prefetch_worker(key):
    try:
        _mq_fetch_for_cache(key)
    finally:
        with _mq_seg_lock:
            ev = _mq_seg_inflight.pop(key, None)
        if ev is not None:
            ev.set()


def _mq_wait_inflight(key):
    """If a prefetch already owns this segment, wait for it and use its bytes.

    The player often asks for the next 2-3 segments right after the first
    one. Without this join, the prefetch worker and the player both downloaded
    the same slice from the CDN, doubling upstream load and causing stalls.
    """
    with _mq_seg_lock:
        ev = _mq_seg_inflight.get(key)
    if ev is None:
        return None
    ev.wait(MQ_SEG_JOIN_MS / 1000.0)
    return _mq_cache_get(key)


def _mq_send_cached(handler, body, ctype, forced=False):
    handler.send_response(200)
    handler.send_header("Content-Type", ctype)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Accept-Ranges", "bytes")
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Access-Control-Expose-Headers",
                        "Content-Length, Content-Range, Accept-Ranges")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("X-Accel-Expires", "0")
    handler.send_header("Connection", "close")
    handler.end_headers()
    if not _is_head(handler):
        handler.wfile.write(body)


def _pump(handler, response, length=None, skip=0):
    """Stream the upstream body to the client, guarding against the
    origin slipping in an HTML page instead of media."""
    first = True
    written = 0
    # Smaller chunks let the player start consuming bytes sooner instead of
    # waiting for a quarter-megabyte block from a slow or bursty CDN.
    for chunk in response.iter_content(64 * 1024):
        if not chunk:
            continue
        if first:
            if chunk.lstrip()[:4] in _HTML_HEADS:
                return False
            first = False
        if skip:
            if len(chunk) <= skip:
                skip -= len(chunk)
                continue
            chunk, skip = chunk[skip:], 0
        if length is not None and written + len(chunk) > length:
            chunk = chunk[:length - written]
        handler.wfile.write(chunk)
        written += len(chunk)
        if length is not None and written >= length:
            break
    return True


def _is_head(handler):
    return bool(getattr(handler, "_is_head", False))


def _send_json(handler, obj, code=200):
    body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    handler.send_response(code)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    if not _is_head(handler):
        handler.wfile.write(body)


def _send_raw(handler, body, ctype, code=200):
    handler.send_response(code)
    handler.send_header("Content-Type", ctype)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("X-Accel-Expires", "0")
    handler.end_headers()
    if not _is_head(handler):
        handler.wfile.write(body)


def serve_master(handler, zipper):
    """GET /mq/<token>.m3u8 - resolve, then serve the rewritten master."""
    master, _ = _mq_resolve(zipper)
    if not master:
        _send_json(handler, {"error": "MQ stream unavailable - try again"}, 502)
        return
    try:
        mkey = _mq_pl_key("master", zipper)
        playlist = _mq_pl_get(mkey)
        if playlist is not None:
            body = _rewrite_m3u8(playlist, master,
                                 f"/mq/{_mq_token(zipper)}").encode()
            _send_raw(handler, body, CONTENT_TYPES[".m3u8"])
            _bg_once(("mqvars", zipper),
                     lambda: _mq_warm_variants(zipper, playlist, master))
            return
        # the site's video host (groovy) sometimes hangs at connect
        # level during load spikes - one bounded retry rides out blips
        r = None
        for attempt in (1, 2):
            try:
                r = upstream_get(master, referer=ARGON,
                                 timeout=RESOLVE_TIMEOUT)
                break
            except Exception:
                if attempt == 2:
                    raise
        if r is None or r.status_code != 200:
            # signed URL may have expired - refresh the resolve once
            _mq_pl_drop(zipper)
            with _hls_lock:
                _hls_cache.pop(zipper, None)
            master, _ = _mq_resolve(zipper)
            if not master:
                _send_json(handler, {"error": "MQ expired"}, 502)
                return
            r = upstream_get(master, referer=ARGON)
            if r.status_code != 200:
                _send_json(handler, {"error": f"master {r.status_code}"}, 502)
                return
        playlist = r.text or ""
        _mq_pl_put(mkey, playlist)
        _mq_register_segments(playlist, master)
        body = _rewrite_m3u8(playlist, master,
                             f"/mq/{_mq_token(zipper)}").encode()
        _send_raw(handler, body, CONTENT_TYPES[".m3u8"])
        _bg_once(("mqvars", zipper),
                 lambda: _mq_warm_variants(zipper, playlist, master))
    except Exception as exc:
        _send_json(handler, {"error": f"master: {exc}"}, 502)


def serve_child(handler, zipper, b64url, ext, rt=""):
    """GET /mq/<token>/u/<b64>.<ext>[?rt=start-end] - variant, segment, key."""
    target = _u64d(b64url)
    if not target.startswith("http"):
        _send_json(handler, {"error": "bad child"}, 400)
        return
    proxy_prefix = f"/mq/{_mq_token(zipper)}"
    rng = handler.headers.get("Range")
    forced = None
    if rt:
        mr = re.match(r"(\d+)-(\d+)", rt)
        if mr:
            forced = f"bytes={mr.group(1)}-{mr.group(2)}"
            rng = forced                # the segment IS this byte slice
    cache_key = (_mq_seg_key(target, forced) if forced else
                 (_mq_seg_key(target) if not rng else None))
    if cache_key:
        cached = _mq_cache_get(cache_key)
        if cached:
            _mq_prefetch_after(cache_key)
            _mq_send_cached(handler, cached[0], cached[1],
                            forced=bool(forced))
            return
        cached = _mq_wait_inflight(cache_key)
        if cached:
            _mq_prefetch_after(cache_key)
            _mq_send_cached(handler, cached[0], cached[1],
                            forced=bool(forced))
            return
    try:
        # Variant/media playlists must be REWRITTEN too; media streams.
        if ext == ".m3u8":
            vkey = _mq_pl_key("variant", zipper, target)
            playlist = _mq_pl_get(vkey)
            if playlist is None:
                r = None
                for attempt in (1, 2):
                    try:
                        r = upstream_get(target, referer=ARGON, timeout=20)
                        if r.status_code == 200 or attempt == 2:
                            break
                    except Exception:
                        if attempt == 2:
                            raise
                    time.sleep(0.15)
                if r.status_code != 200:
                    _send_json(handler, {"error": f"playlist {r.status_code}"}, 502)
                    return
                playlist = r.text or ""
                _mq_pl_put(vkey, playlist)
            _mq_register_segments(playlist, target)
            body = _rewrite_m3u8(playlist, target, proxy_prefix).encode()
            _send_raw(handler, body, CONTENT_TYPES[".m3u8"])
            return

        # A CDN can occasionally reset an idle keep-alive connection. Retry
        # before sending headers; once bytes are sent, retrying would corrupt
        # the segment and make the player request it again anyway.
        up = None
        for attempt in (1, 2):
            try:
                up = upstream_stream(target, referer=ARGON, rng=rng, timeout=30)
                if up.status_code in (200, 206, 416) or attempt == 2:
                    break
                _close_stream_response(up)
                up = None
            except Exception:
                if attempt == 2:
                    raise
            time.sleep(0.15)
        code = up.status_code
        if code not in (200, 206, 416):
            _send_json(handler, {"error": f"child {code}"}, 502)
            return
        ctype = up.headers.get("Content-Type")
        if not ctype or "text/html" in ctype.lower():
            ctype = CONTENT_TYPES.get(ext, "application/octet-stream")
        total_s = up.headers.get("Content-Length") or ""
        total = int(total_s) if total_s.isdigit() else 0
        crange = up.headers.get("Content-Range")

        def _headers(cl, crng=None):
            handler.send_response(206 if crng else code)
            handler.send_header("Content-Type", ctype)
            if crng:
                handler.send_header("Content-Range", crng)
            # Content-Length is MANDATORY: without it HTTP/1.1 clients
            # stall until socket close (that was the broken seeking).
            if cl:
                handler.send_header("Content-Length", str(cl))
            handler.send_header("Accept-Ranges", "bytes")
            handler.send_header("Access-Control-Allow-Origin", "*")
            handler.send_header("Access-Control-Expose-Headers",
                                "Content-Length, Content-Range, "
                                "Accept-Ranges")
            handler.send_header("Cache-Control", "no-store")
            handler.send_header("X-Accel-Buffering", "no")
            handler.send_header("X-Accel-Expires", "0")
            handler.send_header("Connection", "close")
            handler.end_headers()

        # normalizer: the client's requested slice is ALWAYS what goes
        # out, whatever the origin does:
        #   200 + full body        (googleusercontent) -> skip=start
        #   206 but open-ended     (google honours start, not end)
        #   206 exact              (R2, groovy)         -> pass through
        if rng and total > 0 and code in (200, 206):
            m2 = re.match(r"\s*bytes=(\d*)-(\d*)", rng)
            if m2 and (m2.group(1) or m2.group(2)):
                start = int(m2.group(1)) if m2.group(1) else 0
                end = int(m2.group(2)) if m2.group(2) else total - 1
                if start < total:
                    end = min(end, total - 1)
                    need = end - start + 1
                    cr_start = 0
                    if code == 206 and crange:
                        mc = re.match(r"\s*bytes\s+(\d+)-(\d+)/", crange)
                        if mc:
                            cr_start = int(mc.group(1))
                    skip = max(0, start - cr_start)
                    _headers(need, f"bytes {start}-{end}/{total}")
                    if cache_key:
                        _mq_prefetch_after(cache_key)
                    if not _is_head(handler):
                        _pump(handler, up, length=need, skip=skip)
                    return

        if forced:
            # exploded standalone segment: plain 200 + exact body
            handler.send_response(200)
            handler.send_header("Content-Type", ctype)
            if total:
                handler.send_header("Content-Length", str(total))
            handler.send_header("Accept-Ranges", "bytes")
            handler.send_header("Access-Control-Allow-Origin", "*")
            handler.send_header("Access-Control-Expose-Headers",
                                "Content-Length, Accept-Ranges")
            handler.send_header("Cache-Control", "no-store")
            handler.send_header("X-Accel-Buffering", "no")
            handler.send_header("X-Accel-Expires", "0")
            handler.send_header("Connection", "close")
            handler.end_headers()
            if cache_key:
                _mq_prefetch_after(cache_key)
            if not _is_head(handler):
                _pump(handler, up)
            return

        _headers(total or None, crange)
        if cache_key:
            _mq_prefetch_after(cache_key)
        if not _is_head(handler):
            _pump(handler, up)
    except (BrokenPipeError, ConnectionResetError):
        pass
    except Exception as exc:
        try:
            _send_json(handler, {"error": f"child: {exc}"}, 502)
        except Exception:
            pass
    finally:
        _close_stream_response(locals().get("up"))
