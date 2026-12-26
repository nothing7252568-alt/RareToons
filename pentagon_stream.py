#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Pentagon direct-file stream pipeline.

Hub pages carry ``https://animetoonhindi.com/pentagon/?url=<code>`` links.
Each Pentagon page lists six download servers. Only four are supported, in
this fallback order:

    1. Pentagon    (page label "Pentagon",    API srv="pentagon")
    2. Magnum      (page label "Magnum",      API srv="gofile")
    3. PixelDrain  (page label "PixelDrain",  API srv="pixeldrain")
    4. Phantom     (page label "Phantom",     API srv="buzzheavier")

Telegram and VikingFile are never used. A server is accepted only after a
real media byte-range probe succeeds; a dead or HTML answer falls through
to the next server in the list.
"""

import base64
import concurrent.futures as cf
import json
import os
import re
import threading
import time
from urllib.parse import parse_qs, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter

import mq_stream

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
RESOLVE_TIMEOUT = 12
RESOLVE_BUDGET = 10.0
SERVE_BUDGET = 8.0
CACHE_TTL = 1800
NEG_TTL = 15
_B64_RE = r"[A-Za-z0-9_\-]+"

# Page labels/API server order: Pentagon -> Magnum -> PixelDrain -> Phantom.
SERVERS = ("pentagon", "gofile", "pixeldrain", "buzzheavier")
SERVER_NAMES = {
    "gofile": "Magnum",
    "pixeldrain": "PixelDrain",
    "pentagon": "Pentagon",
    "buzzheavier": "Phantom",
}

VIDEO_TYPES = {
    ".mkv": "video/x-matroska",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".mov": "video/quicktime",
    ".avi": "video/x-msvideo",
    ".m4v": "video/x-m4v",
    ".ts": "video/mp2t",
}
VIDEO_EXT_RE = re.compile(r"\.(mkv|mp4|webm|mov|avi|m4v|ts)(?:\?|$)", re.I)
_CFG_RE = re.compile(r"window\.PENTAGON_DL\s*=\s*")
_CHUNK = 32 * 1024

_cache = {}          # pentagon URL -> (expires, direct_url, filename)
_neg_cache = {}      # pentagon URL -> expires
_inflight = {}
_lock = threading.Lock()


def _env_float(key, default):
    try:
        return float(os.environ.get(key) or default)
    except Exception:
        return default


def _env_int(key, default):
    try:
        return int(os.environ.get(key) or default)
    except Exception:
        return default


RESOLVE_BUDGET = max(4.0, _env_float("PG_RESOLVE_BUDGET", RESOLVE_BUDGET))
SERVE_BUDGET = max(4.0, _env_float("PG_SERVE_BUDGET", SERVE_BUDGET))
CACHE_TTL = max(30.0, _env_float("PG_CACHE_TTL", CACHE_TTL))

# Warm the first bytes so playback opens fast, like HubCloud.
PREFIX_BYTES = max(0, _env_int("PG_PREFIX_KB", 128)) * 1024
PREFIX_MAX = max(4, _env_int("PG_PREFIX_MAX", 64))
_PG_CHUNK = 32 * 1024
_pg_prefetching = set()
_pg_prefetch_lock = threading.Lock()
_prefix_cache = {}
_prefix_lock = threading.Lock()

# The Pentagon page rate-limits bursts of action=go requests. Space requests
# and retry 429 / "Too many download requests" answers instead of treating
# the server as dead.
MIN_API_INTERVAL = max(0.0, _env_float("PG_MIN_INTERVAL", 0.5))
RATE_LIMIT_WAIT = max(0.0, _env_float("PG_RATE_LIMIT_WAIT", 2.0))
# After a server fails (500 or network error), skip it for a short time so
# later links do not each wait on the same broken server.
SERVER_COOLDOWN = max(0.0, _env_float("PG_SERVER_COOLDOWN", 60.0))
_api_lock = threading.Lock()
_last_api_at = [0.0]
_rate_limited_until = 0.0
_server_cooldown_until = {}
_server_lock = threading.Lock()
_RATE_LIMITED = object()


# ------------------------------------------------------------- session pool --
_sessions = []
_sessions_lock = threading.Lock()
_SESSIONS_MAX = 8


def _new_session():
    session = requests.Session()
    session.headers.update({"User-Agent": UA})
    adapter = HTTPAdapter(pool_connections=4, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _checkout_session():
    with _sessions_lock:
        if _sessions:
            return _sessions.pop()
    return _new_session()


def _checkin_session(session):
    if session is None:
        return
    with _sessions_lock:
        if len(_sessions) < _SESSIONS_MAX:
            _sessions.append(session)
            return
    try:
        session.close()
    except Exception:
        pass


def _close_response(resp):
    if resp is None:
        return
    session = getattr(resp, "_pg_session", None)
    try:
        resp.close()
    finally:
        if session is not None:
            _checkin_session(session)


# ------------------------------------------------------------------- URLs ---
def normalize_pentagon_url(url):
    return mq_stream.normalize_provider_url(str(url or "").strip())


def is_pentagon_url(url):
    """True only for current-provider /pentagon/?url=<code> pages."""
    try:
        parsed = urlparse(normalize_pentagon_url(url))
        host = (parsed.hostname or "").lower().rstrip(".")
        path = (parsed.path or "").rstrip("/").lower()
        code = (parse_qs(parsed.query).get("url") or [""])[0].strip()
        return (parsed.scheme.lower() == "https"
                and host in mq_stream.CURRENT_PROVIDER_HOSTS
                and path == "/pentagon"
                and not parsed.username and not parsed.password
                and parsed.port in (None, 443)
                and bool(re.fullmatch(r"[A-Za-z0-9_.-]+", code)))
    except Exception:
        return False


def encode_token(url):
    return base64.urlsafe_b64encode(str(url or "").encode()).decode().rstrip("=")


def decode_token(tok):
    try:
        url = base64.urlsafe_b64decode(
            (tok + "=" * (-len(tok) % 4)).encode()).decode("utf-8")
    except Exception:
        return ""
    url = normalize_pentagon_url(url)
    return url if is_pentagon_url(url) else ""


# --------------------------------------------------------------- resolution --
def _media_headers(pentagon_url, extra=None):
    headers = {
        "User-Agent": UA,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": pentagon_url or "https://animetoonhindi.com/",
    }
    if extra:
        headers.update(extra)
    return headers


def _page_config(session, pentagon_url, deadline):
    remaining = deadline - time.time()
    if remaining <= 0.3:
        return None
    try:
        r = session.get(
            pentagon_url, headers=_media_headers("https://animetoonhindi.com/"),
            timeout=max(1.0, min(RESOLVE_TIMEOUT, remaining)),
            allow_redirects=True)
    except Exception:
        return None
    if r.status_code != 200 or not r.text:
        return None
    m = _CFG_RE.search(r.text)
    if not m:
        return None
    try:
        cfg, _ = json.JSONDecoder().raw_decode(r.text[m.end():].lstrip())
    except Exception:
        return None
    if not isinstance(cfg, dict) or not cfg.get("code"):
        return None
    endpoint = urljoin(pentagon_url, str(cfg.get("endpoint") or
                                         "/pentagon/download.php"))
    host = (urlparse(endpoint).hostname or "").lower()
    if host not in mq_stream.CURRENT_PROVIDER_HOSTS:
        return None
    cfg["_endpoint"] = endpoint
    return cfg


def _pace_api():
    if MIN_API_INTERVAL <= 0:
        return
    with _api_lock:
        wait = _last_api_at[0] + MIN_API_INTERVAL - time.time()
        if wait > 0:
            time.sleep(wait)
        _last_api_at[0] = time.time()


def _server_available(srv):
    with _server_lock:
        return time.time() >= _server_cooldown_until.get(srv, 0.0)


def _cooldown_server(srv):
    if SERVER_COOLDOWN <= 0:
        return
    with _server_lock:
        _server_cooldown_until[srv] = time.time() + SERVER_COOLDOWN


def _post_api(session, url, payload, headers, deadline):
    """POST to the Pentagon endpoint with rate-limit healing.

    Returns (data, rate_limited, server_failed). HTTP 429 and the site's
    JSON "Too many download requests" error are retried after a short
    cooldown. A 500 or network error is reported as server_failed so the
    caller can cool that server down and fall through at once.
    """
    global _rate_limited_until
    limited = False
    for attempt in range(4):
        remaining = deadline - time.time()
        if remaining <= 0.3:
            return None, limited, False
        _pace_api()
        remaining = deadline - time.time()
        if remaining <= 0.3:
            return None, limited, False
        try:
            r = session.post(
                url, json=payload, headers=headers,
                timeout=max(1.0, min(RESOLVE_TIMEOUT, remaining)))
        except Exception:
            return None, limited, True
        status = int(getattr(r, "status_code", 200) or 200)
        data = None
        try:
            data = r.json()
        except Exception:
            data = None
        err = str((data or {}).get("error") or "").lower() \
            if isinstance(data, dict) else ""
        if status == 429 or "too many" in err or status == 503:
            limited = True
            wait = RATE_LIMIT_WAIT * (attempt + 1)
            _rate_limited_until = time.time() + wait
            remaining = deadline - time.time()
            if remaining <= 1.0:
                return None, True, False
            sleep_for = min(wait, max(0.0, remaining - 1.0))
            if sleep_for > 0:
                time.sleep(sleep_for)
            continue
        if isinstance(data, dict):
            return data, limited, False
        # A broken/500 server must fall through to the next server at once;
        # retrying it would burn the resolve budget before fallback.
        return None, limited, status >= 500 or status == 200
    return None, limited or True, False


def _fresh_token(session, cfg, pentagon_url, deadline):
    data, _, _ = _post_api(
        session,
        cfg["_endpoint"] + "?action=fresh_token",
        {"id": cfg.get("code")},
        _media_headers(pentagon_url, {"Content-Type": "application/json"}),
        deadline)
    if (isinstance(data, dict) and data.get("ok") and data.get("ts")
            and data.get("tok")):
        return data["ts"], data["tok"]
    return None


def _request_server_url(session, cfg, pentagon_url, srv, deadline):
    remaining = deadline - time.time()
    if remaining <= 0.3:
        return ""
    payload = {
        "id": cfg.get("code"),
        "srv": srv,
        "purpose": "download",
        "refresh": False,
        "ts": cfg.get("ts"),
        "tok": cfg.get("tok"),
        "cf_token": "",
    }
    data, limited, failed = _post_api(
        session, cfg["_endpoint"] + "?action=go", payload,
        _media_headers(pentagon_url, {"Content-Type": "application/json"}),
        deadline)
    if failed:
        _cooldown_server(srv)
    if not isinstance(data, dict):
        return _RATE_LIMITED if limited else ""
    if not data.get("ok"):
        code = str(data.get("code") or "").lower()
        err = str(data.get("error") or "").lower()
        if "too many" in err:
            return _RATE_LIMITED
        if code == "token_expired" or "session expired" in err:
            fresh = _fresh_token(session, cfg, pentagon_url, deadline)
            if fresh:
                cfg["ts"], cfg["tok"] = fresh
                return _request_server_url(session, cfg, pentagon_url,
                                           srv, deadline)
        return _RATE_LIMITED if limited else ""
    url = data.get("url")
    if not isinstance(url, str) or not url.startswith(("http://", "https://")):
        return ""
    return url


def _is_media_ctype(ctype):
    ctype = (ctype or "").lower()
    if not ctype:
        return True
    if "text/html" in ctype or "application/xhtml" in ctype:
        return False
    if "zip" in ctype or "rar" in ctype:
        return False
    return ("video/" in ctype or "octet-stream" in ctype
            or "matroska" in ctype or "mp4" in ctype)


_PIXELDRAIN_PAGE_RE = re.compile(r"^/(?:u|file)/([A-Za-z0-9_-]+)/?$")


def _normalize_media_url(url):
    """Turn a Pixeldrain file page (/u/<id>) into its direct file URL."""
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        m = _PIXELDRAIN_PAGE_RE.match(parsed.path or "")
        if host in ("pixeldrain.com", "www.pixeldrain.com") and m:
            return f"https://pixeldrain.com/api/file/{m.group(1)}?download"
    except Exception:
        pass
    return url


def _probe_media(session, url, deadline):
    """Return the working direct media URL, or "" when the probe fails.

    Redirects are followed manually so a Pixeldrain /u/<id> page can be
    rewritten to /api/file/<id>?download before the page request. Some
    networks reset the /u/<id> page connection even though the API file works.
    """
    current = _normalize_media_url(url)
    for _ in range(5):
        remaining = deadline - time.time()
        if remaining <= 0.3:
            return ""
        resp = None
        try:
            resp = session.get(
                current,
                headers={"User-Agent": UA, "Accept": "*/*",
                         "Referer": "https://animetoonhindi.com/",
                         "Range": "bytes=0-1023"},
                timeout=max(1.0, min(RESOLVE_TIMEOUT, remaining)),
                allow_redirects=False, stream=True)
            status = resp.status_code
            headers = resp.headers or {}
            ctype = headers.get("Content-Type") or ""
            if status in (301, 302, 303, 307, 308):
                location = (headers.get("Location") or "").strip()
                if not location:
                    return ""
                nxt = _normalize_media_url(urljoin(current, location))
                if nxt == current:
                    return ""
                current = nxt
                continue
            if status not in (206,):
                return ""
            if not _is_media_ctype(ctype):
                return ""
            return current
        except Exception:
            return ""
        finally:
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
    return ""


def _probe(session, url, deadline):
    """True when the URL answers a real media byte range (not HTML/error)."""
    return bool(_probe_media(session, url, deadline))


def _resolve_job(pentagon_url, deadline):
    if not is_pentagon_url(pentagon_url):
        return "", ""
    session = requests.Session()
    session.headers.update({"User-Agent": UA, "Accept": "*/*"})
    try:
        cfg = _page_config(session, pentagon_url, deadline)
        if not cfg:
            return "", ""
        filename = re.sub(r"\s+", " ",
                          str(cfg.get("title") or "")).strip()
        if filename.lower().endswith((".zip", ".rar")):
            return "", ""
        # Pentagon -> Magnum -> PixelDrain -> Phantom. Only these four.
        for srv in SERVERS:
            if time.time() >= deadline - 0.3:
                break
            if not _server_available(srv):
                continue
            url = _request_server_url(session, cfg, pentagon_url, srv,
                                      deadline)
            if url is _RATE_LIMITED:
                # All four servers share the site's rate limit; stop trying
                # other servers and let a later play heal the link.
                break
            if not url:
                continue
            direct_url = _probe_media(session, url, deadline)
            if direct_url:
                return direct_url, filename
        return "", ""
    finally:
        try:
            session.close()
        except Exception:
            pass


def resolve(pentagon_url, refresh=False, deadline=None):
    """(direct_url, filename) from the first working supported server."""
    pentagon_url = normalize_pentagon_url(pentagon_url)
    if not is_pentagon_url(pentagon_url):
        return "", ""
    now = time.time()
    if deadline is None:
        deadline = now + RESOLVE_BUDGET
    owner = True
    ev = None
    if not refresh:
        while True:
            now = time.time()
            with _lock:
                hit = _cache.get(pentagon_url)
                if hit and hit[0] > now:
                    return hit[1], hit[2]
                neg = _neg_cache.get(pentagon_url)
                if neg and neg > now:
                    return "", ""
                ev = _inflight.get(pentagon_url)
                if ev is None:
                    ev = threading.Event()
                    _inflight[pentagon_url] = ev
                    owner = True
                    break
                owner = False
            remaining = deadline - time.time()
            if remaining <= 0.05:
                return "", ""
            ev.wait(min(10.0, remaining))
            if time.time() >= deadline:
                return "", ""
    try:
        url, filename = _resolve_job(pentagon_url, deadline)
    except Exception:
        url, filename = "", ""
    now = time.time()
    with _lock:
        if url:
            _cache[pentagon_url] = (now + CACHE_TTL, url, filename)
            _neg_cache.pop(pentagon_url, None)
            if len(_cache) > 1000:
                for k in [k for k, v in _cache.items() if v[0] <= now]:
                    _cache.pop(k, None)
        elif time.time() < _rate_limited_until:
            # A rate limit is temporary; do not remember the link as dead.
            _neg_cache.pop(pentagon_url, None)
        else:
            _neg_cache[pentagon_url] = now + NEG_TTL
            if len(_neg_cache) > 2000:
                for k, t in list(_neg_cache.items()):
                    if t <= now:
                        _neg_cache.pop(k, None)
    if owner and ev is not None:
        with _lock:
            _inflight.pop(pentagon_url, None)
        ev.set()
    return url, filename


def clear_cache():
    with _lock:
        _cache.clear()
        _neg_cache.clear()
        for ev in _inflight.values():
            try:
                ev.set()
            except Exception:
                pass
        _inflight.clear()
    with _server_lock:
        _server_cooldown_until.clear()
    with _prefix_lock:
        _prefix_cache.clear()


_prefetch_pool = cf.ThreadPoolExecutor(max_workers=8,
                                       thread_name_prefix="pg-warm")


def _prefetch_job(pentagon_url):
    try:
        if PREFIX_BYTES > 0 and _prefix_get(pentagon_url) is not None:
            return
        url, filename = resolve(pentagon_url)
        if not url:
            return
        if PREFIX_BYTES <= 0:
            return
        resp = None
        try:
            headers = _pg_stream_headers(url, f"bytes=0-{PREFIX_BYTES - 1}")
            resp = _stream_get(url, headers)
            ctype_raw = (resp.headers.get("Content-Type") or "").lower()
            if resp.status_code not in (200, 206) or "text/html" in ctype_raw:
                return
            total = 0
            crange = resp.headers.get("Content-Range") or ""
            m = re.search(r"/(\d+)\s*$", crange)
            if m:
                total = int(m.group(1))
            else:
                cl = resp.headers.get("Content-Length") or ""
                if cl.isdigit():
                    total = int(cl)
            body_ctype = _content_type(resp.headers.get("Content-Type"), filename)
            data = bytearray()
            for chunk in resp.iter_content(_PG_CHUNK):
                if not chunk:
                    continue
                data.extend(chunk)
                if len(data) > PREFIX_BYTES:
                    del data[PREFIX_BYTES:]
                _prefix_put(pentagon_url, {
                    "expires": time.time() + CACHE_TTL,
                    "data": bytes(data),
                    "total": total or len(data),
                    "ctype": body_ctype,
                    "url": url,
                    "filename": filename,
                })
                if len(data) >= PREFIX_BYTES:
                    break
            if not data:
                return
        except Exception:
            return
        finally:
            _close_response(resp)
            with _pg_prefetch_lock:
                _pg_prefetching.discard(pentagon_url)
    except Exception:
        return
    finally:
        with _pg_prefetch_lock:
            _pg_prefetching.discard(pentagon_url)


def prefetch(pentagon_url):
    """Warm the resolved direct URL and first bytes in the background."""
    pentagon_url = normalize_pentagon_url(pentagon_url or "")
    if not is_pentagon_url(pentagon_url):
        return None
    with _pg_prefetch_lock:
        if pentagon_url in _pg_prefetching:
            return None
        _pg_prefetching.add(pentagon_url)
    try:
        _prefetch_pool.submit(_prefetch_job, pentagon_url)
    except RuntimeError:
        with _pg_prefetch_lock:
            _pg_prefetching.discard(pentagon_url)
    return None


# ----------------------------------------------------------------- playback --
def _content_type(upstream_type, filename):
    ctype = (upstream_type or "").strip()
    if ctype and "octet-stream" not in ctype.lower():
        return ctype
    ext = ""
    if filename and "." in filename:
        ext = "." + filename.rsplit(".", 1)[-1].lower()
    return VIDEO_TYPES.get(ext) or ctype or "application/octet-stream"


def _stream_get(url, headers):
    session = _checkout_session()
    try:
        resp = session.get(url, headers=headers, stream=True,
                           timeout=(5, 25), allow_redirects=True)
        resp._pg_session = session
        return resp
    except Exception:
        _checkin_session(session)
        raise


_CONTENT_RANGE_RE = re.compile(
    r"bytes\s+(\d+)-(\d+)/(\d+|\*)", re.I)


def _send_upstream(handler, upstream, filename, url="", base_headers=None):
    handler.send_response(upstream.status_code)
    handler.send_header("Content-Type",
                        _content_type(upstream.headers.get("Content-Type"),
                                      filename))
    for name in ("Content-Length", "Content-Range"):
        value = upstream.headers.get(name)
        if value:
            handler.send_header(name, value)
    handler.send_header("Accept-Ranges",
                        upstream.headers.get("Accept-Ranges") or "bytes")
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Access-Control-Allow-Headers", "*")
    handler.send_header(
        "Access-Control-Expose-Headers",
        "Content-Range, Content-Length, Accept-Ranges")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Vary", "Range")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("X-Accel-Expires", "0")
    handler.end_headers()
    if getattr(handler, "_is_head", False):
        return
    crange = upstream.headers.get("Content-Range") or ""
    m = _CONTENT_RANGE_RE.match(crange)
    if m:
        pos = int(m.group(1))
        end = int(m.group(2))
    else:
        pos = 0
        cl = upstream.headers.get("Content-Length") or ""
        end = int(cl) - 1 if cl.isdigit() else -1
    resp = upstream
    first = True
    for attempt in range(4):
        failed = False
        try:
            for chunk in resp.iter_content(_CHUNK):
                if not chunk:
                    continue
                if end >= 0 and pos + len(chunk) > end + 1:
                    chunk = chunk[:end + 1 - pos]
                if not chunk:
                    break
                handler.wfile.write(chunk)
                pos += len(chunk)
                if first:
                    try:
                        handler.wfile.flush()
                    except Exception:
                        pass
                    first = False
                if end >= 0 and pos > end:
                    break
        except (BrokenPipeError, ConnectionResetError):
            if resp is not upstream:
                _close_response(resp)
            return
        except Exception:
            failed = True
        if end >= 0 and pos > end:
            if resp is not upstream:
                _close_response(resp)
            return
        if not url or not base_headers or attempt >= 3:
            if resp is not upstream:
                _close_response(resp)
            return
        # Upstream stalled or closed early. Reconnect at the next byte and
        # keep sending the same response so playback does not stop mid-file.
        hdrs = dict(base_headers)
        hdrs["Range"] = (f"bytes={pos}-{end}" if end >= 0
                         else f"bytes={pos}-")
        nxt = None
        try:
            nxt = _stream_get(url, hdrs)
            ncr = nxt.headers.get("Content-Range") or ""
            nm = _CONTENT_RANGE_RE.match(ncr)
            if nxt.status_code != 206 or not nm or int(nm.group(1)) != pos:
                _close_response(nxt)
                if resp is not upstream:
                    _close_response(resp)
                return
        except Exception:
            if nxt is not None:
                _close_response(nxt)
            time.sleep(0.3 * (attempt + 1))
            continue
        if failed:
            print(f"[pg] stream resumed at {pos}", flush=True)
        if resp is not upstream:
            _close_response(resp)
        resp = nxt


def _pg_stream_headers(url, rng=None):
    headers = {"User-Agent": UA, "Accept": "*/*",
               "Referer": "https://animetoonhindi.com/"}
    if rng:
        headers["Range"] = rng
    return headers


def _prefix_get(pentagon_url):
    now = time.time()
    with _prefix_lock:
        entry = _prefix_cache.get(pentagon_url)
        if not entry:
            return None
        if entry["expires"] <= now:
            _prefix_cache.pop(pentagon_url, None)
            return None
        return entry


def _prefix_put(pentagon_url, entry):
    with _prefix_lock:
        _prefix_cache.pop(pentagon_url, None)
        _prefix_cache[pentagon_url] = entry
        while len(_prefix_cache) > PREFIX_MAX:
            _prefix_cache.pop(next(iter(_prefix_cache)))


def _pump_continuation_pg(handler, url, next_offset, end):
    resp = None
    try:
        headers = _pg_stream_headers(url, f"bytes={next_offset}-{end}")
        resp = _stream_get(url, headers)
        if resp.status_code not in (206, 200):
            return
        if resp.status_code == 200 and next_offset > 0:
            return
        remaining = end - next_offset + 1
        first = True
        for chunk in resp.iter_content(_PG_CHUNK):
            if not chunk:
                continue
            if len(chunk) > remaining:
                chunk = chunk[:remaining]
            handler.wfile.write(chunk)
            if first:
                try:
                    handler.wfile.flush()
                except Exception:
                    pass
                first = False
            remaining -= len(chunk)
            if remaining <= 0:
                break
    except (BrokenPipeError, ConnectionResetError):
        pass
    except Exception:
        pass
    finally:
        _close_response(resp)


def _serve_prefix(handler, pentagon_url, rng):
    entry = _prefix_get(pentagon_url)
    if not entry:
        return False
    data = entry["data"]
    total = entry["total"]
    if not data or total <= 0:
        return False
    m = re.match(r"\s*bytes=(\d*)-(\d*)\s*$", rng or "")
    if rng and not m:
        return False
    if m and not m.group(1) and m.group(2):
        return False
    if m:
        start = int(m.group(1) or 0)
        end = int(m.group(2)) if m.group(2) else total - 1
    else:
        start, end = 0, total - 1
    if start >= total:
        handler.send_response(416)
        handler.send_header("Content-Range", f"bytes */{total}")
        handler.send_header("Content-Length", "0")
        handler.send_header("Access-Control-Allow-Origin", "*")
        handler.end_headers()
        return True
    end = min(end, total - 1)
    if start >= len(data):
        return False
    handler.send_response(206 if rng else 200)
    handler.send_header("Content-Type", entry["ctype"])
    if rng:
        handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
    handler.send_header("Content-Length", str(end - start + 1))
    handler.send_header("Accept-Ranges", "bytes")
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Access-Control-Allow-Headers", "*")
    handler.send_header(
        "Access-Control-Expose-Headers",
        "Content-Range, Content-Length, Accept-Ranges")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Vary", "Range")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("X-Accel-Expires", "0")
    handler.end_headers()
    if getattr(handler, "_is_head", False):
        return True
    try:
        first_end = min(end + 1, len(data))
        handler.wfile.write(data[start:first_end])
        try:
            handler.wfile.flush()
        except Exception:
            pass
        if end + 1 > len(data):
            _pump_continuation_pg(handler, entry["url"], len(data), end)
    except (BrokenPipeError, ConnectionResetError):
        pass
    return True


def serve(handler, pentagon_url, deadline=None):
    """Proxy the Pentagon direct file for one /go/pg or /pg request.

    Returns True when a response was sent, False when every supported server
    failed so the caller can answer 502.
    """
    pentagon_url = normalize_pentagon_url(pentagon_url)
    if not is_pentagon_url(pentagon_url):
        handler._send({"error": "bad token"}, 400)
        return True
    if deadline is None:
        deadline = time.time() + SERVE_BUDGET
    rng = (handler.headers.get("Range") or "").strip()
    try:
        if _serve_prefix(handler, pentagon_url, rng):
            return True
    except Exception:
        pass
    for attempt in (0, 1):
        if time.time() >= deadline - 0.2:
            break
        url, filename = resolve(pentagon_url, refresh=attempt > 0,
                                deadline=deadline)
        if not url:
            continue
        headers = _pg_stream_headers(url, rng or None)
        if rng and "Range" not in headers:
            headers["Range"] = rng
        upstream = None
        try:
            upstream = _stream_get(url, headers)
            ctype = upstream.headers.get("Content-Type") or ""
            if (upstream.status_code not in (200, 206)
                    or not _is_media_ctype(ctype)):
                _close_response(upstream)
                upstream = None
                with _lock:
                    _cache.pop(pentagon_url, None)
                continue
            _send_upstream(handler, upstream, filename or "stream.mkv",
                           url=url, base_headers=headers)
            _close_response(upstream)
            return True
        except (BrokenPipeError, ConnectionResetError):
            _close_response(upstream)
            return True
        except Exception:
            _close_response(upstream)
            with _lock:
                _cache.pop(pentagon_url, None)
            continue
    print(f"[pg] no source {pentagon_url[-24:]}", flush=True)
    return False
