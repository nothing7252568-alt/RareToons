"""Mega.nz direct-file stream pipeline.

Mega "Mega" buttons on RareToonsIndia hubs resolve through the same zipper
step pages to a mega.nz file link (`mega.nz/#!ID!KEY` or `/file/ID#KEY`).
Mega files are AES-CTR encrypted client-side.  The addon asks Mega's public
API for a temporary download URL, streams the requested byte range, and
decrypts it on the fly, so Stremio gets a normal seek-safe HTTP media file
under `/mg/<token>.mkv`.

Resolution info is cached briefly because the temporary download URL expires.
"""
import base64
import concurrent.futures as cf
import html as html_mod
import json
import os
import re
import threading
import time
from urllib.parse import urljoin, urlparse

import requests

import mq_stream

try:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    HAS_CRYPTO = True
except Exception:                                     # pragma: no cover
    Cipher = algorithms = modes = None
    HAS_CRYPTO = False

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
RESOLVE_TIMEOUT = 15
CACHE_TTL = 300

_MEGA_SESSION = None
_MEGA_SESSION_LOCK = threading.Lock()


def _mega_session():
    """Shared pooled session for Mega API and download requests."""
    global _MEGA_SESSION
    with _MEGA_SESSION_LOCK:
        if _MEGA_SESSION is None:
            s = requests.Session()
            adapter = requests.adapters.HTTPAdapter(
                pool_connections=8, pool_maxsize=16)
            s.mount("https://", adapter)
            s.mount("http://", adapter)
            s.headers.update({"User-Agent": UA})
            _MEGA_SESSION = s
        return _MEGA_SESSION
_CHUNK = 32 * 1024
_B64_RE = r"[A-Za-z0-9_\-]+"
_API_URL = "https://g.api.mega.co.nz/cs"

_VIDEO_TYPES = {
    ".mkv": "video/x-matroska",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".mov": "video/quicktime",
    ".avi": "video/x-msvideo",
    ".m4v": "video/x-m4v",
    ".ts": "video/mp2t",
}

_cache = {}                 # zipper -> (expires, info)
_lock = threading.Lock()
_inflight = {}              # zipper -> Event
_prefetch_pool = cf.ThreadPoolExecutor(max_workers=3,
                                       thread_name_prefix="mega-warm")
_prefetching = set()
_prefetch_lock = threading.Lock()
_seq = 0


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


# --------------------------------------------------------------- resolving --
def _next_hop(html):
    m = re.search(r'\bnextHref\s*=\s*"([^"]+)"', html or "")
    if not m:
        return ""
    raw = html_mod.unescape(m.group(1))
    raw = (raw.replace("\\u0026", "&").replace("\\/", "/")
              .replace("\\u003d", "=").strip())
    while raw.endswith("\\"):
        raw = raw[:-1]
    return raw.strip()


def _parse_mega_link(url):
    """(file_id, base64 key) from an old or new Mega file link."""
    m = re.search(
        r"mega\.nz/(?:#!|file/)([A-Za-z0-9_-]+)[!#]([A-Za-z0-9_,\-]+)",
        url or "", re.I)
    if m:
        return m.group(1), m.group(2)
    m = re.search(r"[!#]([A-Za-z0-9_-]{6,12})!([A-Za-z0-9_-]{20,})", url or "")
    if m:
        return m.group(1), m.group(2)
    return "", ""


def _resolve_mega_link(zipper):
    session = _mega_session()
    headers = {"User-Agent": UA,
               "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
               "Referer": "https://www.rareanimes.foo/",
               "Cookie": "xla=s4t"}
    url = mq_stream.normalize_provider_url(zipper)
    visited = set()
    for _ in range(8):
        if not url or url in visited:
            break
        visited.add(url)
        try:
            r = session.get(url, headers=headers, timeout=RESOLVE_TIMEOUT,
                            allow_redirects=True)
        except requests.RequestException:
            break
        if r.status_code >= 400 or not r.text:
            break
        final_url = r.url or url
        host = (urlparse(final_url).hostname or "").lower()
        if "mega.nz" in host:
            fid, key = _parse_mega_link(final_url)
            if fid and key:
                return fid, key
        text = r.text
        # LinkBlazer shortener pages (blazer.raretoonsindia.com) gate the
        # real target behind a timed form POST, like the HubCloud resolver.
        if "blazer" in host or "linkblazer" in text[:4000].lower():
            try:
                import hc_stream
                target = hc_stream._resolve_blazer_page(session, text, final_url)
            except Exception:
                target = ""
            if target:
                fid, key = _parse_mega_link(target)
                if fid and key:
                    return fid, key
                url = target
                continue
        nxt = _next_hop(text)
        if nxt:
            url = urljoin(final_url, nxt)
            continue
        m = re.search(r"https?://(?:www\.)?mega\.nz/[^\s\"'<>]+", text)
        if m:
            fid, key = _parse_mega_link(html_mod.unescape(m.group(0)))
            if fid and key:
                return fid, key
        break
    return "", ""


def _b64_to_a32(value):
    value = value.replace("-", "+").replace("_", "/").replace(",", "!")
    value += "=" * ((4 - len(value) % 4) % 4)
    raw = base64.b64decode(value)
    if len(raw) != 32:
        raise ValueError("bad Mega key")
    return [int.from_bytes(raw[i:i + 4], "big") for i in range(0, 32, 4)]


def _decrypt_attrs(attr_b64, aes_key):
    raw = attr_b64.replace("-", "+").replace("_", "/")
    raw += "=" * ((4 - len(raw) % 4) % 4)
    encrypted = base64.b64decode(raw)
    cipher = Cipher(algorithms.AES(aes_key), modes.CBC(b"\0" * 16))
    dec = cipher.decryptor()
    plain = dec.update(encrypted) + dec.finalize()
    plain = plain.rstrip(b"\0").decode("utf-8", "replace")
    if plain.startswith("MEGA{"):
        try:
            return json.loads(plain[4:])
        except Exception:
            return {}
    return {}


def _api_get(file_id):
    global _seq
    _seq += 1
    payload = [{"a": "g", "g": 1, "p": file_id}]
    try:
        r = _mega_session().post(f"{_API_URL}?id={_seq}",
                          headers={"User-Agent": UA},
                          data=json.dumps(payload), timeout=RESOLVE_TIMEOUT)
        data = r.json()
    except Exception as exc:
        raise ValueError(f"mega api {type(exc).__name__}")
    if not isinstance(data, list) or not data:
        raise ValueError("mega api empty")
    item = data[0]
    if isinstance(item, int) or not isinstance(item, dict) or "g" not in item:
        raise ValueError(f"mega api error {item if isinstance(item, int) else 'no url'}")
    return item


def _resolve_info(zipper):
    if not HAS_CRYPTO:
        return None
    if not mq_stream.is_zipper_url(zipper):
        return None
    file_id, key_b64 = _resolve_mega_link(zipper)
    if not file_id or not key_b64:
        return None
    words = _b64_to_a32(key_b64)
    aes_words = [words[i] ^ words[i + 4] for i in range(4)]
    aes_key = b"".join(w.to_bytes(4, "big") for w in aes_words)
    nonce = b"".join(w.to_bytes(4, "big") for w in [words[4], words[5], 0, 0])
    item = _api_get(file_id)
    size = int(item.get("s") or 0)
    if size <= 0:
        raise ValueError("mega empty file")
    filename = ""
    if item.get("at"):
        try:
            filename = (_decrypt_attrs(item["at"], aes_key) or {}).get("n") or ""
        except Exception:
            filename = ""
    ext = "." + filename.rsplit(".", 1)[-1].lower() if "." in filename else ".mkv"
    ctype = _VIDEO_TYPES.get(ext, "application/octet-stream")
    return {
        "file_id": file_id,
        "aes_key": aes_key,
        "nonce": nonce,
        "size": size,
        "filename": filename,
        "ctype": ctype,
        "url": item["g"],
    }


def resolve_info(zipper, refresh=False):
    now = time.time()
    owner = True
    ev = None
    if not refresh:
        while True:
            with _lock:
                hit = _cache.get(zipper)
                if hit and hit[0] > now:
                    return hit[1]
                ev = _inflight.get(zipper)
                if ev is None:
                    ev = threading.Event()
                    _inflight[zipper] = ev
                    owner = True
                    break
                owner = False
            ev.wait(12)
            now = time.time()
    try:
        info = _resolve_info(zipper)
        if info:
            with _lock:
                _cache[zipper] = (time.time() + CACHE_TTL, info)
                if len(_cache) > 500:
                    for k in [k for k, v in _cache.items() if v[0] <= now]:
                        _cache.pop(k, None)
        return info
    finally:
        if owner and ev is not None:
            with _lock:
                _inflight.pop(zipper, None)
            ev.set()


def clear_cache():
    with _lock:
        _cache.clear()


def prefetch(zipper):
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


def _prefetch_job(zipper):
    try:
        resolve_info(zipper)
    except Exception:
        pass
    finally:
        with _prefetch_lock:
            _prefetching.discard(zipper)


# ----------------------------------------------------------------- playback --
def _parse_range(rng, total):
    """Return (start, end, partial) or None when unsatisfiable/invalid."""
    if not rng:
        return 0, total - 1, False
    m = re.match(r"bytes=(\d*)-(\d*)\s*$", rng)
    if not m or (not m.group(1) and not m.group(2)):
        return None
    if m.group(1) == "":
        length = int(m.group(2))
        if length <= 0:
            return None
        start = max(0, total - length)
        end = total - 1
    else:
        start = int(m.group(1))
        end = int(m.group(2)) if m.group(2) else total - 1
    if start >= total or start > end:
        return None
    return start, min(end, total - 1), True


def _send_headers(handler, status, ctype, length, total, start, end, partial):
    handler.send_response(status)
    handler.send_header("Content-Type", ctype)
    handler.send_header("Content-Length", str(length))
    if partial:
        handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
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


def serve(handler, zipper):
    """Proxy/decrypt a Mega file for one /mg/<token> request."""
    if not HAS_CRYPTO:
        handler._send({"error": "Mega support unavailable"}, 502)
        return True
    if not mq_stream.is_zipper_url(zipper):
        handler._send({"error": "bad token"}, 400)
        return True
    info = None
    for attempt in (0, 1):
        try:
            info = resolve_info(zipper, refresh=attempt > 0)
        except Exception:
            info = None
        if info:
            break
    if not info:
        return False
    total = info["size"]
    rng = (handler.headers.get("Range") or "").strip()
    parsed = _parse_range(rng, total)
    if parsed is None:
        handler.send_response(416)
        handler.send_header("Content-Range", f"bytes */{total}")
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        return True
    start, end, partial = parsed
    length = end - start + 1
    ctype = info["ctype"]
    if getattr(handler, "_is_head", False):
        _send_headers(handler, 206 if partial else 200, ctype, length,
                      total, start, end, partial)
        return True

    upstream = None
    crypto_start = start
    skip_bytes = 0
    # Mega's temporary download URL can expire or be rejected; resolve a
    # fresh one and retry once before reporting the stream as unavailable.
    for _attempt in (0, 1):
        if _attempt:
            try:
                fresh_info = resolve_info(zipper, refresh=True)
            except Exception:
                fresh_info = None
            if fresh_info:
                info = fresh_info
                total = info["size"]
                ctype = info["ctype"]
                parsed = _parse_range(rng, total)
                if parsed is None:
                    return False
                start, end, partial = parsed
                length = end - start + 1
                if getattr(handler, "_is_head", False):
                    _send_headers(handler, 206 if partial else 200, ctype,
                                  length, total, start, end, partial)
                    return True
        try:
            headers = {"User-Agent": UA, "Accept": "*/*",
                       "Range": f"bytes={start}-{end}"}
            upstream = _mega_session().get(info["url"], headers=headers, stream=True,
                                    timeout=(4, 15))
            if upstream.status_code not in (200, 206):
                try:
                    upstream.close()
                except Exception:
                    pass
                upstream = None
                continue
            # Mega honours Range. If a proxy ignored it, skip the leading
            # bytes and start the CTR counter at zero.
            if upstream.status_code == 200:
                crypto_start = 0
                skip_bytes = start
            else:
                crypto_start = start
                skip_bytes = 0
            break
        except Exception:
            try:
                if upstream is not None:
                    upstream.close()
            except Exception:
                pass
            upstream = None
            continue
    if upstream is None:
        return False

    block = crypto_start // 16
    counter = (int.from_bytes(info["nonce"], "big") + block) & ((1 << 128) - 1)
    dec = Cipher(algorithms.AES(info["aes_key"]),
                 modes.CTR(counter.to_bytes(16, "big"))).decryptor()
    _send_headers(handler, 206 if partial else 200, ctype, length,
                  total, start, end, partial)
    remaining = length
    pending_skip = skip_bytes + (crypto_start % 16 if skip_bytes == 0 else 0)
    # CTR keystream is block-aligned: when the upstream only returns bytes
    # starting mid-block (206), feed zero bytes first so the keystream
    # advances to the right offset before the real ciphertext.
    prefix = (b"\x00" * (crypto_start % 16)) if skip_bytes == 0 else b""
    try:
        for chunk in upstream.iter_content(_CHUNK):
            if not chunk:
                continue
            if prefix:
                chunk = prefix + chunk
                prefix = b""
            out = dec.update(chunk)
            if pending_skip:
                if len(out) <= pending_skip:
                    pending_skip -= len(out)
                    continue
                out = out[pending_skip:]
                pending_skip = 0
            if len(out) > remaining:
                out = out[:remaining]
            if out:
                handler.wfile.write(out)
                if remaining == length:
                    try:
                        handler.wfile.flush()
                    except Exception:
                        pass
                remaining -= len(out)
            if remaining <= 0:
                break
    except (BrokenPipeError, ConnectionResetError):
        pass
    except Exception:
        pass
    finally:
        try:
            upstream.close()
        except Exception:
            pass
    return True
