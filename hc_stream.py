"""HubCloud direct-file stream pipeline.

HubCloud zipper links come from the same RareToonsIndia \"HubCloud\" button as
WatchMultQuality.  Resolution:

  1. animetoonhindi.com/zipper -> step pages (`var nextHref = ...`)
  2. hubcloud.mov/drive/<id> page -> "Generate Direct Download Link" target
  3. gamerxyt.com/hubcloud.php page -> direct server links (FSL/R2, Pixel)

The addon proxies the selected direct file same-origin (`/hc/<token>.mkv`) so
Stremio Web / Chromecast / Android / TV get CORS, byte-range seeking and the
correct video Content-Type.  Resolved links are cached briefly because the
signed R2 URLs expire.
"""
import base64
import concurrent.futures as cf
import html as html_mod
import os
import re
import threading
import time
from urllib.parse import urljoin, urlparse

import requests
try:
    from curl_cffi import requests as _curl_requests
except Exception:  # pragma: no cover
    _curl_requests = None
from bs4 import BeautifulSoup

import mq_stream

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
RESOLVE_TIMEOUT = 10
RESOLVE_BUDGET = 10.0
SERVE_BUDGET = 8.0
NEG_TTL = 15.0
CACHE_TTL = 300
_B64_RE = r"[A-Za-z0-9_\-]+"


def _env_int(key, default):
    try:
        return int(os.environ.get(key) or default)
    except Exception:
        return default


def _env_float(key, default):
    try:
        return float(os.environ.get(key) or default)
    except Exception:
        return default


RESOLVE_BUDGET = max(2.0, _env_float("HC_RESOLVE_BUDGET", RESOLVE_BUDGET))
SERVE_BUDGET = max(2.0, _env_float("HC_SERVE_BUDGET", SERVE_BUDGET))
NEG_TTL = max(1.0, _env_float("HC_NEG_TTL", NEG_TTL))


# Direct files (especially pixeldrain) have ~1.5 s time-to-first-byte. Warm
# the first bytes while the user is still choosing a stream, then serve the
# initial Range requests from memory and continue the rest from upstream.
PREFIX_BYTES = max(0, _env_int("HC_PREFIX_KB", 128)) * 1024
PREFIX_MAX = max(4, _env_int("HC_PREFIX_MAX", 64))
HC_STREAM_TIMEOUT = (_env_int("HC_CONNECT_TIMEOUT", 4),
                     _env_int("HC_READ_TIMEOUT", 10))
_HC_CHUNK = 32 * 1024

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
SKIP_HOST_RE = re.compile(
    r"(?:^|\.)(?:t\.me|telegram\.org|tinyurl\.com|google\.com|winexch\.com|"
    r"one\.one\.one\.one|a-ads\.com)$|play4u\.pages\.dev", re.I)

_cache = {}
_neg_cache = {}
_resolve_inflight = {}
_lock = threading.Lock()
_direct_cache = {}          # zipper -> (expires, (direct_url, filename))
_direct_inflight = {}
_direct_lock = threading.Lock()
_direct_pool = cf.ThreadPoolExecutor(max_workers=16,
                                     thread_name_prefix="hc-direct")
DIRECT_NEG_TTL = 15
_prefix_cache = {}          # zipper -> dict(expires, data, total, ctype, url, filename)
_prefix_lock = threading.Lock()
_prefetch_pool = cf.ThreadPoolExecutor(max_workers=8,
                                       thread_name_prefix="hc-warm")
_prefetch_lock = threading.Lock()
_prefetching = set()


# Upstream connection pool: players issue many Range requests (startup, seek,
# buffering). Reusing TLS connections avoids a fresh handshake per range.
_hc_sessions = []
_hc_sessions_lock = threading.Lock()
_HC_SESSIONS_MAX = 8


def _new_hc_session():
    if _curl_requests is not None:
        s = _curl_requests.Session(impersonate="chrome124")
        s.headers.update({"User-Agent": UA})
        return s
    s = requests.Session()
    s.headers.update({"User-Agent": UA})
    adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def _checkout_hc_session():
    with _hc_sessions_lock:
        if _hc_sessions:
            return _hc_sessions.pop()
    return _new_hc_session()


def _checkin_hc_session(session):
    if session is None:
        return
    with _hc_sessions_lock:
        if len(_hc_sessions) < _HC_SESSIONS_MAX:
            _hc_sessions.append(session)
            return
    try:
        session.close()
    except Exception:
        pass


def _hc_stream_get(url, headers):
    """GET with a pooled session; response owns its session until closed."""
    session = _checkout_hc_session()
    try:
        resp = session.get(url, headers=headers, stream=True,
                           timeout=HC_STREAM_TIMEOUT, allow_redirects=True)
        resp._hc_session = session
        return resp
    except Exception:
        _checkin_hc_session(session)
        raise


def _close_hc_response(resp):
    if resp is None:
        return
    session = getattr(resp, "_hc_session", None)
    try:
        resp.close()
    finally:
        _checkin_hc_session(session)


# ------------------------------------------------------------------ tokens --
def encode_token(zipper):
    return base64.urlsafe_b64encode(str(zipper or "").encode()).decode().rstrip("=")


def decode_token(tok):
    try:
        pad = "=" * (-len(tok) % 4)
        zipper = base64.urlsafe_b64decode((tok + pad).encode()).decode("utf-8")
    except Exception:
        return ""
    zipper = mq_stream.normalize_provider_url(zipper)
    return zipper if mq_stream.is_zipper_url(zipper) else ""


# ----------------------------------------------------------- page parsing ---
def _next_hop(html):
    """Next URL from the zipper step pages (`var nextHref = \"...\"`)."""
    m = re.search(r'\bnextHref\s*=\s*"([^"]+)"', html or "")
    if not m:
        m = re.search(
            r'http-equiv=["\']refresh["\'][^>]*url=([^"\'>\s]+)',
            html or "", re.I)
    if not m:
        return ""
    raw = html_mod.unescape(m.group(1))
    raw = (raw.replace("\\u0026", "&").replace("\\/", "/")
              .replace("\\u003d", "=").strip())
    while raw.endswith("\\"):
        raw = raw[:-1]
    return raw.strip()


def _hubcloud_download_link(html, base_url=""):
    """The 'Generate Direct Download Link' target on a HubCloud page."""
    soup = BeautifulSoup(html or "", "lxml")
    a = soup.find("a", id="download", href=True)
    if a and a["href"].startswith("http"):
        return urljoin(base_url, html_mod.unescape(a["href"].strip()))
    for a in soup.find_all("a", href=True):
        href = html_mod.unescape(a["href"].strip())
        label = a.get_text(" ", strip=True).lower()
        if "download" in label and ("hubcloud.php" in href or "gamerxyt" in href):
            return urljoin(base_url, href)
    m = re.search(r"var\s+url\s*=\s*['\"](https?://[^'\"]+)['\"]", html or "")
    if m:
        return html_mod.unescape(m.group(1))
    return ""


def _filename_from_html(html):
    m = re.search(r"<title>(.*?)</title>", html or "", re.S | re.I)
    title = html_mod.unescape(m.group(1).strip()) if m else ""
    title = re.sub(r"\s+", " ", title).strip()
    if title.lower().startswith("hubcloud"):
        return ""
    return title if VIDEO_EXT_RE.search(title) else ""


def _score_candidate(label, href):
    host = (urlparse(href).hostname or "").lower()
    path = urlparse(href).path or ""
    if ("pixeldrain" in host):
        return 2
    if (host.endswith("cloudflarestorage.com") or "r2.dev" in host
            or host.endswith("amazonaws.com") or "googleusercontent" in host
            or VIDEO_EXT_RE.search(path)):
        return 0
    if "download" in label.lower():
        return 1
    return 3


_PIXEL_PLACEHOLDER = "negn6f"
_PIXEL_RE = re.compile(
    r"https?://pixeldrain\.(?:dev|com|net)/(?:u|d|api/file|api/filesystem)/"
    r"([A-Za-z0-9]+)", re.I)
_PLAY4U_B64_RE = re.compile(r"[?&]u=([A-Za-z0-9_\-=]+)")
_SCRIPT_URL_RE = re.compile(r'https?://[^\s"\'<>\\]+')
_DIRECT_HOST_RE = re.compile(
    r"(?:cloudflarestorage\.com|r2\.dev|workers\.dev|amazonaws\.com|"
    r"googleusercontent\.com)$", re.I)


def _pixeldrain_api(file_id):
    return f"https://pixeldrain.com/api/file/{file_id}?download"


def _decode_play4u(url):
    """Direct media URL wrapped in a play4u.pages.dev/?u=<base64> link."""
    m = _PLAY4U_B64_RE.search(url or "")
    if not m:
        return ""
    raw = m.group(1)
    try:
        pad = "=" * (-len(raw) % 4)
        inner = base64.urlsafe_b64decode(raw + pad).decode("utf-8")
    except Exception:
        try:
            pad = "=" * (-len(m.group(1)) % 4)
            inner = base64.b64decode(m.group(1) + pad).decode("utf-8")
        except Exception:
            return ""
    return inner if inner.startswith(("http://", "https://")) else ""


def _media_candidates(html, base_url=""):
    """Ordered direct media URLs from the HubCloud download page.

    Sources on the page: FSL server (direct R2/worker), PixelServer (the real
    pixeldrain id is set by an inline script; the href is a dead placeholder)
    and Watch Online (play4u wrapper around the same direct file).
    """
    text = html or ""
    soup = BeautifulSoup(text, "lxml")
    found = []
    seen = set()

    def add(href, label="", score=None):
        href = html_mod.unescape(str(href or "").strip())
        href = href.replace("\\/", "/")
        if not href.startswith(("http://", "https://")):
            return
        host = (urlparse(href).hostname or "").lower()
        if SKIP_HOST_RE.search(host):
            return
        low = href.lower()
        if ("telegram" in label.lower() or "t.me/" in low
                or "hubcloud.mov/tg" in low):
            return
        # ZIP archives are not playable media; skip them so the real video
        # (usually Pixeldrain) is chosen instead.
        if low.endswith(".zip") or ".zip?" in low or ".zip/" in low:
            return
        # HubCloud intermediate pages (10Gbps / TBOX) are not direct media:
        # TBOX is a ZIP archive and the 10Gbps page needs a JS/API flow.
        if "hubcloud" in host or "gamerxyt" in host:
            return
        if "pixeldrain" in host:
            m = _PIXEL_RE.search(href)
            if not m:
                return
            file_id = m.group(1)
            if file_id.lower() == _PIXEL_PLACEHOLDER:
                return                # dead placeholder on the page
            href = _pixeldrain_api(file_id)
        if score is None:
            score = _score_candidate(label, href)
        if href in seen:
            return
        seen.add(href)
        found.append((score, len(found), label, href))

    for a in soup.find_all("a", href=True):
        raw = html_mod.unescape(a["href"].strip())
        label = " ".join(a.get_text(" ", strip=True).split())
        if not raw.startswith(("http://", "https://")):
            continue
        href = urljoin(base_url, raw)
        host = (urlparse(href).hostname or "").lower()
        if "play4u" in host:
            add(_decode_play4u(href), label)
            continue
        if not ("download" in label.lower() or "server" in label.lower()
                or VIDEO_EXT_RE.search(urlparse(href).path or "")
                or _DIRECT_HOST_RE.search(host)):
            continue
        add(href, label)

    # DLBeta's watchbeta page keeps its Pixeldrain link in an onclick handler
    # (`openLink('https://pixeldrain.net/u/...?download')`) instead of href.
    for tag in soup.find_all(onclick=True):
        oc = html_mod.unescape(tag.get("onclick") or "")
        for m in _SCRIPT_URL_RE.finditer(oc):
            raw = m.group(0).rstrip(".,;)\"'")
            raw = raw.replace(chr(92) + "/", "/")
            host = (urlparse(raw).hostname or "").lower()
            if "pixeldrain" in host or _DIRECT_HOST_RE.search(host) or \
                    VIDEO_EXT_RE.search(urlparse(raw).path or ""):
                label = tag.get_text(" ", strip=True) or "download"
                add(raw, label)

    # Inline scripts set real server URLs (pixeldrain `var pxl = ...`, other
    # direct links) after page load; scan them too.
    for script in soup.find_all("script"):
        body = script.string or script.get_text() or ""
        if not body:
            continue
        for m in _SCRIPT_URL_RE.finditer(body):
            url = m.group(0).rstrip(".,;)")
            host = (urlparse(url).hostname or "").lower()
            if not (_DIRECT_HOST_RE.search(host) or "pixeldrain" in host
                    or VIDEO_EXT_RE.search(urlparse(url).path or "")):
                continue
            add(url, "script")

    found.sort(key=lambda item: (item[0], item[1]))
    return [item[3] for item in found]


def _resolve_blazer_page(session, html, final_url, deadline=None):
    """Target URL behind a blazer.raretoonsindia.com link-shortener page."""
    soup = BeautifulSoup(html or "", "lxml")
    form = soup.find("form")
    if not form or not form.get("action"):
        return ""
    action = urljoin(final_url, form.get("action"))
    fields = {}
    for inp in form.find_all("input"):
        name = inp.get("name")
        if name:
            fields[name] = inp.get("value") or ""
    headers = {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9",
               "Referer": final_url,
               "X-Requested-With": "XMLHttpRequest",
               "Accept": "application/json, text/javascript, */*; q=0.01"}
    # The link page enforces its 3-second counter on the server too.
    for wait in (3.15, 0.6):
        if deadline is not None:
            remaining = deadline - time.time()
            if remaining <= 0.3:
                break
            wait = min(wait, remaining)
        time.sleep(wait)
        try:
            timeout = 20
            if deadline is not None:
                remaining = deadline - time.time()
                if remaining <= 0.3:
                    break
                timeout = max(1.0, min(timeout, remaining))
            res = session.post(action, data=fields, headers=headers,
                               timeout=timeout)
            data = res.json()
        except Exception:
            continue
        target = (data or {}).get("url") or ""
        if target:
            return target
    return ""


def _resolve_mediafire_page(html, final_url):
    """(direct download URL, filename) from a MediaFire file page."""
    soup = BeautifulSoup(html or "", "lxml")
    href = ""
    a = soup.find("a", id="downloadButton", href=True)
    if a:
        href = html_mod.unescape(a["href"].strip())
    if not href:
        a = soup.find("a", attrs={"aria-label": re.compile(r"^Download file", re.I)},
                     href=True)
        if a:
            href = html_mod.unescape(a["href"].strip())
    if not href:
        m = re.search(r'https://download\d*\.mediafire\.com/[^"\'\s<>]+',
                      html or "")
        if m:
            href = html_mod.unescape(m.group(0))
    if not href.startswith(("http://", "https://")):
        return [], ""
    filename = ""
    fn = soup.find(class_="filename")
    if fn:
        filename = " ".join(fn.get_text(" ", strip=True).split())
    if not filename:
        og = soup.find("meta", property="og:title")
        if og:
            filename = (og.get("content") or "").strip()
    if not filename:
        filename = _filename_from_html(html)
    if not filename:
        parts = [p for p in urlparse(final_url).path.split("/") if p]
        if len(parts) >= 2:
            filename = parts[1]
    return [href], filename


def _resolve_candidates(zipper, deadline=None):
    """(ordered direct media URLs, filename) for one HubCloud zipper."""
    if not mq_stream.is_zipper_url(zipper):
        return [], ""
    url = mq_stream.normalize_provider_url(zipper)
    if _curl_requests is not None:
        session = _curl_requests.Session(impersonate="chrome124")
    else:
        session = requests.Session()
    session.headers.update({"Accept-Language": "en-US,en;q=0.9"})
    session.cookies.set("xla", "s4t")
    headers = {"User-Agent": UA,
               "Accept": "text/html,application/xhtml+xml,*/*;q=0.8"}
    filename = ""
    visited = set()
    try:
        for _ in range(6):
            if not url or url in visited:
                break
            if deadline is not None and time.time() >= deadline - 0.2:
                break
            visited.add(url)
            timeout = RESOLVE_TIMEOUT
            if deadline is not None:
                timeout = max(0.5, min(timeout, deadline - time.time()))
            try:
                # curl_cffi raises its own RequestException class, which does
                # not inherit requests.RequestException. Catch everything here
                # so one dead/reset host cannot crash the request thread and
                # turn into a host-level 502.
                r = session.get(url, headers=headers, timeout=timeout,
                                allow_redirects=True)
            except Exception:
                break
            try:
                if r.status_code >= 400 or not r.text:
                    break
                final_url = r.url or url
                host = (urlparse(final_url).hostname or "").lower()
                text = r.text
                if "hubcloud" in host and "hubcloud.php" not in final_url:
                    filename = _filename_from_html(text) or filename
                    dl = _hubcloud_download_link(text, final_url)
                    if dl:
                        url = dl
                        continue
                if "blazer." in host or "linkblazer" in text[:4000].lower():
                    dl = _resolve_blazer_page(session, text, final_url,
                                              deadline=deadline)
                    if dl:
                        url = dl
                        continue
                if (host == "mediafire.com"
                        or host.endswith(".mediafire.com")) \
                        and "download" not in host:
                    cands, mf_name = _resolve_mediafire_page(text, final_url)
                    if cands:
                        return cands, mf_name or filename
                cands = _media_candidates(text, final_url)
                # Keep only real media/server links here; the gamerxyt
                # download page is the normal place where they appear.
                if cands and ("hubcloud.php" in final_url
                              or "gamerxyt" in host):
                    return cands, filename
                nxt = _next_hop(text)
                if nxt:
                    url = urljoin(final_url, nxt)
                    continue
                if cands:
                    return cands, filename
                break
            except Exception:
                break
    finally:
        try:
            session.close()
        except Exception:
            pass
    return [], filename


def resolve_candidates(zipper, refresh=False, deadline=None):
    now = time.time()
    if deadline is None:
        deadline = now + RESOLVE_BUDGET
    owner = True
    ev = None
    if not refresh:
        while True:
            now = time.time()
            with _lock:
                hit = _cache.get(zipper)
                if hit and hit[0] > now:
                    return hit[1], hit[2]
                neg = _neg_cache.get(zipper)
                if neg and neg > now:
                    return [], ""
                ev = _resolve_inflight.get(zipper)
                if ev is None:
                    ev = threading.Event()
                    _resolve_inflight[zipper] = ev
                    owner = True
                    break
                owner = False
            remaining = deadline - time.time()
            if remaining <= 0.05:
                return [], ""
            ev.wait(min(10.0, remaining))
            if time.time() >= deadline:
                return [], ""
    try:
        cands, filename = _resolve_candidates(zipper, deadline=deadline)
        now = time.time()
        with _lock:
            if cands:
                _cache[zipper] = (now + CACHE_TTL, cands, filename)
                _neg_cache.pop(zipper, None)
                if len(_cache) > 1000:
                    for k in [k for k, v in _cache.items() if v[0] <= now]:
                        _cache.pop(k, None)
            else:
                _neg_cache[zipper] = now + NEG_TTL
                if len(_neg_cache) > 2000:
                    for k in [k for k, t in _neg_cache.items() if t <= now]:
                        _neg_cache.pop(k, None)
        return cands, filename
    finally:
        if owner and ev is not None:
            with _lock:
                _resolve_inflight.pop(zipper, None)
            ev.set()


def clear_cache():
    with _lock:
        _cache.clear()
        _neg_cache.clear()
    with _prefix_lock:
        _prefix_cache.clear()
    with _direct_lock:
        _direct_cache.clear()


def _probe_direct_url(url):
    """True when the URL answers a real byte-range request (MovieLinkBD
    style 206 proof); HTML wrapper pages are rejected."""
    resp = None
    try:
        resp = _hc_stream_get(url, _stream_headers(url, "bytes=0-1023"))
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "text/html" in ctype or "zip" in ctype:
            return False
        if url.lower().endswith(".zip") or ".zip?" in url.lower():
            return False
        if resp.status_code == 200:
            return bool(resp.headers.get("Content-Length")
                        or resp.headers.get("Content-Type"))
        if resp.status_code == 206:
            cr = resp.headers.get("Content-Range") or ""
            return bool(re.match(r"bytes\s+0-\d+/\d+", cr, re.I))
        return False
    except Exception:
        return False
    finally:
        _close_hc_response(resp)


def _resolve_direct_job(zipper, refresh=False):
    try:
        # resolve_candidates applies its own bounded deadline when none is
        # given; keep the two-argument call for test/back-compat mocks.
        cands, filename = resolve_candidates(zipper, refresh=refresh)
    except Exception:
        cands, filename = [], ""
    for url in cands[:4]:
        if _probe_direct_url(url):
            now = time.time()
            result = (url, filename or "")
            with _lock:
                ent = _cache.get(zipper)
                if ent:
                    ordered = [url] + [u for u in ent[1] if u != url]
                    _cache[zipper] = (max(ent[0], now + CACHE_TTL),
                                      ordered, ent[2])
            with _direct_lock:
                _direct_cache[zipper] = (now + CACHE_TTL, now, result)
                while len(_direct_cache) > 1000:
                    _direct_cache.pop(next(iter(_direct_cache)))
            return result
    # Not verified (connection reset, expired URL, ...): fail fast so /go can
    # fall back to the addon proxy stream without another full resolve.
    now = time.time()
    with _direct_lock:
        _direct_cache[zipper] = (now + DIRECT_NEG_TTL, now, ("", ""))
    return ("", "")


def start_direct(zipper):
    """Start (or reuse) background resolve+206 probe for a direct URL."""
    if not zipper or not mq_stream.is_zipper_url(zipper):
        return None
    now = time.time()
    with _direct_lock:
        hit = _direct_cache.get(zipper)
        if hit and hit[0] > now:
            return None
        fut = _direct_inflight.get(zipper)
        if fut is None or fut.done():
            fut = _direct_pool.submit(_resolve_direct_job, zipper, False)
            _direct_inflight[zipper] = fut
        return fut


def resolve_direct(zipper, deadline=None, max_age=None, refresh=False):
    """Resolved + range-verified direct media URL for a zipper.

    Returns (direct_url, filename), or ('', '') when resolution fails or the
    deadline expires. `max_age` rejects a cached URL older than that many
    seconds (so an expiring signed URL is re-probed/refreshed); `refresh`
    forces a fresh resolve that also retries with refreshed candidates.
    """
    if not zipper or not mq_stream.is_zipper_url(zipper):
        return "", ""
    now = time.time()
    with _direct_lock:
        hit = _direct_cache.get(zipper)
        if (hit and hit[0] > now and not refresh
                and (max_age is None or now - hit[1] <= max_age)):
            return hit[2]
        fut = _direct_inflight.get(zipper)
        if fut is None or fut.done() or refresh:
            fut = _direct_pool.submit(_resolve_direct_job, zipper, refresh)
            _direct_inflight[zipper] = fut
    timeout = None
    if deadline is not None:
        timeout = max(0.05, deadline - time.time())
    try:
        res = fut.result(timeout=timeout) if timeout is not None else fut.result()
    except Exception:
        return "", ""
    return res or ("", "")


def _prefix_get(zipper):
    now = time.time()
    with _prefix_lock:
        entry = _prefix_cache.get(zipper)
        if not entry:
            return None
        if entry["expires"] <= now:
            _prefix_cache.pop(zipper, None)
            return None
        return entry


def _prefix_put(zipper, entry):
    with _prefix_lock:
        _prefix_cache.pop(zipper, None)
        _prefix_cache[zipper] = entry
        while len(_prefix_cache) > PREFIX_MAX:
            _prefix_cache.pop(next(iter(_prefix_cache)))


def prefetch(zipper):
    """Resolve + warm the first bytes in the background before playback."""
    if not zipper or not mq_stream.is_zipper_url(zipper):
        return
    with _prefetch_lock:
        if zipper in _prefetching:
            return
        _prefetching.add(zipper)
    try:
        _prefetch_pool.submit(_prefetch_job, zipper)
    except RuntimeError:
        with _prefetch_lock:
            _prefetching.discard(zipper)


def _stream_headers(url, rng=None):
    """Upstream headers per host; MediaFire resets on foreign Referers."""
    host = (urlparse(url).hostname or "").lower()
    headers = {"User-Agent": UA, "Accept": "*/*"}
    if not host.endswith("mediafire.com"):
        headers["Referer"] = "https://animetoonhindi.com/"
    if rng:
        headers["Range"] = rng
    return headers


def _prefetch_job(zipper):
    try:
        if PREFIX_BYTES > 0 and _prefix_get(zipper) is not None:
            return
        cands, filename = resolve_candidates(zipper)
        if not cands:
            return
        if PREFIX_BYTES <= 0:
            return
        for url in cands[:3]:
            resp = None
            try:
                base_headers = _stream_headers(
                    url, f"bytes=0-{PREFIX_BYTES - 1}")
                resp = _hc_stream_get(url, base_headers)
                ctype_raw = (resp.headers.get("Content-Type") or "").lower()
                if resp.status_code not in (200, 206) or "text/html" in ctype_raw:
                    continue
                total = 0
                crange = resp.headers.get("Content-Range") or ""
                m = re.search(r"/(\d+)\s*$", crange)
                if m:
                    total = int(m.group(1))
                else:
                    cl = resp.headers.get("Content-Length") or ""
                    if cl.isdigit():
                        total = int(cl)
                body_ctype = _content_type(
                    resp.headers.get("Content-Type"), filename)
                data = bytearray()
                for chunk in resp.iter_content(_HC_CHUNK):
                    if not chunk:
                        continue
                    data.extend(chunk)
                    if len(data) > PREFIX_BYTES:
                        del data[PREFIX_BYTES:]
                    # Publish each chunk immediately so a fast click can use
                    # the already-downloaded prefix while the rest arrives.
                    _prefix_put(zipper, {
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
                    continue
                # Reorder the candidate cache so the working host is first.
                with _lock:
                    ent = _cache.get(zipper)
                    if ent:
                        ordered = [url] + [u for u in ent[1] if u != url]
                        _cache[zipper] = (ent[0], ordered, ent[2])
                return
            except Exception:
                continue
            finally:
                _close_hc_response(resp)
    finally:
        with _prefetch_lock:
            _prefetching.discard(zipper)


# --------------------------------------------------------------- playback ---
def _content_type(upstream_type, filename):
    ctype = (upstream_type or "").strip()
    if ctype and "octet-stream" not in ctype.lower():
        return ctype
    ext = ""
    if filename and "." in filename:
        ext = "." + filename.rsplit(".", 1)[-1].lower()
    return VIDEO_TYPES.get(ext) or ctype or "application/octet-stream"


_CONTENT_RANGE_RE = re.compile(
    r"bytes\s+(\d+)-(\d+)/(\d+|\*)", re.I)


def _send_upstream(handler, upstream, filename, url=""):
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
            for chunk in resp.iter_content(_HC_CHUNK):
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
                _close_hc_response(resp)
            return
        except Exception:
            failed = True
        if end >= 0 and pos > end:
            if resp is not upstream:
                _close_hc_response(resp)
            return
        if not url or attempt >= 3:
            if resp is not upstream:
                _close_hc_response(resp)
            return
        # Upstream stalled or closed early (for example Pixeldrain reset a
        # slow connection). Reconnect at the next byte and keep the same
        # response open instead of ending playback after a few seconds.
        rng = f"bytes={pos}-{end}" if end >= 0 else f"bytes={pos}-"
        nxt = None
        try:
            nxt = _hc_stream_get(url, _stream_headers(url, rng))
            ncr = nxt.headers.get("Content-Range") or ""
            nm = _CONTENT_RANGE_RE.match(ncr)
            if nxt.status_code != 206 or not nm or int(nm.group(1)) != pos:
                _close_hc_response(nxt)
                if resp is not upstream:
                    _close_hc_response(resp)
                return
        except Exception:
            if nxt is not None:
                _close_hc_response(nxt)
            time.sleep(0.3 * (attempt + 1))
            continue
        if failed:
            print(f"[hc] stream resumed at {pos}", flush=True)
        if resp is not upstream:
            _close_hc_response(resp)
        resp = nxt


def _pump_continuation(handler, url, next_offset, end):
    """Fetch the remainder of a Range after the cached prefix."""
    resp = None
    try:
        headers = _stream_headers(url, f"bytes={next_offset}-{end}")
        resp = _hc_stream_get(url, headers)
        if resp.status_code not in (206, 200):
            return
        if resp.status_code == 200 and next_offset > 0:
            return                     # origin ignored the Range: stop cleanly
        remaining = end - next_offset + 1
        first = True
        for chunk in resp.iter_content(_HC_CHUNK):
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
        _close_hc_response(resp)


def _serve_prefix(handler, zipper, rng):
    """Serve the requested range from warm prefix bytes; continue upstream
    for any bytes beyond the prefix. Returns True when handled."""
    entry = _prefix_get(zipper)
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
        return False                    # suffix range: use direct upstream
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
            _pump_continuation(handler, entry["url"], len(data), end)
    except (BrokenPipeError, ConnectionResetError):
        pass
    return True


def serve(handler, zipper, deadline=None):
    """Proxy the HubCloud direct file for one /hc/<token> request.

    Returns True when a response was sent, False when every source failed so
    the caller can fall back to MultiQuality.  Resolution and upstream
    attempts are bounded so a dead/slow host cannot hold the request open
    until the deployment proxy shows a 502 host error.
    """
    if not mq_stream.is_zipper_url(zipper):
        handler._send({"error": "bad token"}, 400)
        return True
    if deadline is None:
        deadline = time.time() + SERVE_BUDGET
    rng = (handler.headers.get("Range") or "").strip()
    try:
        if _serve_prefix(handler, zipper, rng):
            return True
    except Exception:
        pass
    reasons = []
    for attempt in (0, 1):
        if time.time() >= deadline - 0.2:
            reasons.append("deadline")
            break
        try:
            cands, filename = resolve_candidates(
                zipper, refresh=attempt > 0, deadline=deadline)
        except Exception as exc:
            reasons.append(f"resolve {type(exc).__name__}")
            continue
        if not cands:
            reasons.append("no direct source")
            continue
        for url in cands:
            if time.time() >= deadline - 0.2:
                reasons.append("deadline")
                break
            upstream = None
            try:
                headers = _stream_headers(url, rng or None)
                upstream = _hc_stream_get(url, headers)
                ctype = (upstream.headers.get("Content-Type") or "").lower()
                if upstream.status_code not in (200, 206):
                    reasons.append(f"{upstream.status_code} "
                                   f"{urlparse(url).hostname}")
                    _close_hc_response(upstream)
                    upstream = None
                    continue
                if "text/html" in ctype or "zip" in ctype:
                    reasons.append(f"{'zip' if 'zip' in ctype else 'html'} {urlparse(url).hostname}")
                    _close_hc_response(upstream)
                    upstream = None
                    continue
                if url.lower().endswith(".zip") or ".zip?" in url.lower():
                    reasons.append(f"zip {urlparse(url).hostname}")
                    _close_hc_response(upstream)
                    upstream = None
                    continue
                try:
                    _send_upstream(handler, upstream, filename, url=url)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                except Exception as exc:
                    # Headers may already be sent; never retry on the same
                    # connection after starting the body.
                    print(f"[hc] stream interrupted: {type(exc).__name__}",
                          flush=True)
                return True
            except (BrokenPipeError, ConnectionResetError):
                return True
            except Exception as exc:
                reasons.append(f"err {type(exc).__name__}")
                continue
            finally:
                if upstream is not None:
                    _close_hc_response(upstream)
    print(f"[hc] no source {zipper[-20:]}: {'; '.join(reasons[:4])}",
          flush=True)
    return False
