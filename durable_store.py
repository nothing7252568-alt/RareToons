"""Optional durable persistence for mutable catalog files (S3-compatible
bucket and/or a private GitHub repo).

Some container hosts discard local disk on restart. When CATALOG_S3_* is
configured, the episode index, poster map, refresh checkpoint, and stream
resolver hints are restored before startup and uploaded after updates.
"""
import base64
import hashlib
import json
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path


ROOT = Path(__file__).parent


def _load_config_env():
    """Read KEY=VALUE lines from config.env next to this file. Real
    environment variables always win, so host settings still override it."""
    try:
        for line in (ROOT / "config.env").read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            if k and v:
                os.environ.setdefault(k, v)
    except OSError:
        pass


_load_config_env()
PERSISTED_FILES = (
    "episodes_index.jsonl",
    "posters.json",
    "index_refresh_state.json",
    "live_links.json",
)


def _settings():
    return {
        "bucket": os.environ.get("CATALOG_S3_BUCKET", "").strip(),
        "endpoint_url": os.environ.get("CATALOG_S3_ENDPOINT_URL", "").strip(),
        "region": os.environ.get("CATALOG_S3_REGION", "").strip() or "us-east-1",
        "access_key": os.environ.get("CATALOG_S3_ACCESS_KEY_ID", "").strip(),
        "secret_key": os.environ.get("CATALOG_S3_SECRET_ACCESS_KEY", "").strip(),
        "prefix": os.environ.get("CATALOG_S3_PREFIX", "rare-toons").strip("/"),
    }


def _gh_settings():
    return {
        "token": os.environ.get("CATALOG_GH_TOKEN", "").strip(),
        "repo": os.environ.get("CATALOG_GH_REPO", "").strip().strip("/"),
        "branch": os.environ.get("CATALOG_GH_BRANCH", "").strip() or "main",
        "prefix": os.environ.get("CATALOG_GH_PREFIX", "rare-toons").strip("/"),
    }


def _gh_configured():
    g = _gh_settings()
    return bool(g["token"] and "/" in g["repo"])


def _s3_configured():
    settings = _settings()
    return bool(
        settings["bucket"] and settings["access_key"] and settings["secret_key"]
    )


def is_configured():
    """True when ANY durable backend is set up: S3-compatible bucket, or a
    (private) GitHub repo via CATALOG_GH_TOKEN + CATALOG_GH_REPO."""
    return _s3_configured() or _gh_configured()


# ----------------------------------------------------- GitHub backend ------
_GH_API = os.environ.get("CATALOG_GH_API", "https://api.github.com").rstrip("/")
_gh_lock = threading.Lock()
_gh_last_hash = {}      # filename -> sha256 of the last uploaded content
_gh_last_try = {}       # filename -> monotonic time of the last upload try
# Hot files (resolver hints) change constantly: upload them at most this often.
_GH_MIN_INTERVAL = {"live_links.json": 1800}


def _content_digest(filename, data):
    """Hash of what matters. The refresh checkpoint carries a `generated_at`
    timestamp that changes every cycle even when nothing was found; ignoring it
    stops a pointless commit every few minutes."""
    if filename == "index_refresh_state.json":
        try:
            obj = json.loads(data.decode("utf-8"))
            if isinstance(obj, dict):
                obj.pop("generated_at", None)
                data = json.dumps(obj, sort_keys=True,
                                  separators=(",", ":")).encode("utf-8")
        except Exception:
            pass
    return hashlib.sha256(data).hexdigest()


def _gh_headers(g, raw=False):
    return {
        "Authorization": f"Bearer {g['token']}",
        "Accept": "application/vnd.github.raw+json" if raw
                  else "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "raretoons-durable-store",
    }


def _gh_path(g, filename):
    return f"{g['prefix']}/{filename}" if g["prefix"] else filename


def _gh_url(g, filename):
    return f"{_GH_API}/repos/{g['repo']}/contents/{_gh_path(g, filename)}"


def _gh_get_raw(g, filename):
    """Return the file bytes, b'' marker None when missing. Raises on error."""
    import requests
    r = requests.get(_gh_url(g, filename), params={"ref": g["branch"]},
                     headers=_gh_headers(g, raw=True), timeout=60)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.content


def _gh_put(g, filename, data):
    import requests
    url = _gh_url(g, filename)
    sha = None
    meta = requests.get(url, params={"ref": g["branch"]},
                        headers=_gh_headers(g), timeout=30)
    if meta.status_code == 200:
        info = meta.json()
        sha = info.get("sha") if isinstance(info, dict) else None
    elif meta.status_code != 404:
        meta.raise_for_status()
    body = {"message": f"rare-toons: update {filename}",
            "content": base64.b64encode(data).decode("ascii"),
            "branch": g["branch"]}
    if sha:
        body["sha"] = sha
    r = requests.put(url, json=body, headers=_gh_headers(g), timeout=120)
    if r.status_code == 409 or r.status_code == 422:   # stale sha: retry once
        meta = requests.get(url, params={"ref": g["branch"]},
                            headers=_gh_headers(g), timeout=30)
        if meta.status_code == 200:
            body["sha"] = meta.json().get("sha")
            r = requests.put(url, json=body, headers=_gh_headers(g), timeout=120)
    r.raise_for_status()


def _gh_sync(filename, path):
    g = _gh_settings()
    with _gh_lock:
        now = time.monotonic()
        gap = _GH_MIN_INTERVAL.get(filename, 0)
        if gap and now - _gh_last_try.get(filename, -1e9) < gap:
            return True                      # throttled; a later call uploads
        data = path.read_bytes()
        digest = _content_digest(filename, data)
        if _gh_last_hash.get(filename) == digest:
            return True                      # unchanged since last upload
        _gh_last_try[filename] = now
        try:
            _gh_put(g, filename, data)
            _gh_last_hash[filename] = digest
            return True
        except Exception as exc:
            print(f"[durable-store] github upload failed for {filename}: "
                  f"{type(exc).__name__}", flush=True)
            return False


def _merge_index_keep_all(local_path, restored_path):
    """Never lose a title: the restored snapshot wins, but any hub that only
    exists in the file shipped with this deploy is appended to it."""
    try:
        if not Path(local_path).is_file():
            return
        def rows(pth):
            out = []
            with open(pth, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        try:
                            out.append(json.loads(line))
                        except ValueError:
                            pass
            return out
        remote = rows(restored_path)
        remote_hubs = {r.get("hub_url") for r in remote}
        extra = [r for r in rows(local_path)
                 if r.get("hub_url") not in remote_hubs]
        if extra:
            with open(restored_path, "a", encoding="utf-8") as f:
                for r in extra:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
            print(f"[durable-store] kept {len(extra)} bundled rows missing "
                  f"from the saved index", flush=True)
    except Exception as exc:
        print(f"[durable-store] bundled-row merge skipped: "
              f"{type(exc).__name__}", flush=True)


def _gh_restore_one(g, filename):
    """Restore (or seed) one file. Returns 1 when restored from github."""
    path = ROOT / filename
    try:
        data = _gh_get_raw(g, filename)
    except Exception as exc:
        print(f"[durable-store] github restore failed for {filename}: "
              f"{type(exc).__name__}", flush=True)
        return 0
    if data is None:
        if path.is_file():
            try:
                seeded = path.read_bytes()
                _gh_put(g, filename, seeded)
                _gh_last_hash[filename] = _content_digest(filename, seeded)
                print(f"[durable-store] seeded {filename} in github",
                      flush=True)
            except Exception as exc:
                print(f"[durable-store] github seed failed for {filename}: "
                      f"{type(exc).__name__}", flush=True)
        return 0
    temp_path = None
    try:
        fd, temp_path = tempfile.mkstemp(
            prefix=f".{filename}.restore-", dir=str(ROOT))
        with os.fdopen(fd, "wb") as output:
            output.write(data)
        if filename == "episodes_index.jsonl":
            if os.path.getsize(temp_path) == 0:
                raise ValueError("empty episode index")
            _merge_index_keep_all(path, temp_path)
        if filename.endswith(".json"):
            with open(temp_path, encoding="utf-8") as fh:
                json.load(fh)
        os.replace(temp_path, path)
        temp_path = None
        _gh_last_hash[filename] = _content_digest(filename, path.read_bytes())
        return 1
    except Exception as exc:
        print(f"[durable-store] invalid github snapshot for {filename}: "
              f"{type(exc).__name__}", flush=True)
        return 0
    finally:
        if temp_path and os.path.exists(temp_path):
            os.unlink(temp_path)


def _gh_restore():
    """Download all snapshots in parallel (cold start is on the clock)."""
    from concurrent.futures import ThreadPoolExecutor
    g = _gh_settings()
    t0 = time.time()
    files = list(PERSISTED_FILES)
    with ThreadPoolExecutor(max_workers=min(6, len(files) or 1)) as pool:
        restored = sum(pool.map(lambda f: _gh_restore_one(g, f), files))
    print(f"[durable-store] restored {restored} snapshot(s) from github "
          f"in {time.time() - t0:.1f}s", flush=True)
    return restored


def _client(settings):
    import boto3

    kwargs = {
        "region_name": settings["region"],
        "aws_access_key_id": settings["access_key"],
        "aws_secret_access_key": settings["secret_key"],
    }
    if settings["endpoint_url"]:
        kwargs["endpoint_url"] = settings["endpoint_url"]
    return boto3.client("s3", **kwargs)


def _key(settings, filename):
    prefix = settings["prefix"]
    return f"{prefix}/{filename}" if prefix else filename


def _is_missing_object(exc):
    response = getattr(exc, "response", {})
    error = response.get("Error", {})
    metadata = response.get("ResponseMetadata", {})
    return (
        str(error.get("Code", "")) in {"NoSuchKey", "NotFound", "404"}
        or metadata.get("HTTPStatusCode") == 404
    )


def sync_local_file(filename):
    """Upload one allow-listed local snapshot; errors never break serving."""
    if filename not in PERSISTED_FILES or not is_configured():
        return False
    path = ROOT / filename
    if not path.is_file():
        return False
    ok_gh = _gh_sync(filename, path) if _gh_configured() else None
    if not _s3_configured():
        return bool(ok_gh)
    settings = _settings()
    try:
        _client(settings).upload_file(
            str(path), settings["bucket"], _key(settings, filename)
        )
        return ok_gh is not False
    except Exception as exc:
        print(
            f"[durable-store] upload failed for {filename}: "
            f"{type(exc).__name__}",
            flush=True,
        )
        return False


def restore_startup_files():
    """Restore durable snapshots before the addon builds its in-memory index.

    On first use, missing objects are seeded from the files shipped with the
    app. A failed read leaves the local bundled snapshot untouched.
    """
    if not is_configured():
        return 0
    gh_restored = _gh_restore() if _gh_configured() else 0
    if not _s3_configured():
        return gh_restored
    settings = _settings()
    try:
        client = _client(settings)
    except Exception as exc:
        print(
            f"[durable-store] client setup failed: {type(exc).__name__}",
            flush=True,
        )
        return 0

    restored = 0
    for filename in PERSISTED_FILES:
        path = ROOT / filename
        key = _key(settings, filename)
        try:
            response = client.get_object(Bucket=settings["bucket"], Key=key)
        except Exception as exc:
            if _is_missing_object(exc):
                if path.is_file():
                    try:
                        client.upload_file(str(path), settings["bucket"], key)
                        print(
                            f"[durable-store] seeded {filename} in object storage",
                            flush=True,
                        )
                    except Exception as upload_exc:
                        print(
                            f"[durable-store] seed failed for {filename}: "
                            f"{type(upload_exc).__name__}",
                            flush=True,
                        )
            else:
                print(
                    f"[durable-store] restore failed for {filename}: "
                    f"{type(exc).__name__}",
                    flush=True,
                )
            continue

        temp_path = None
        try:
            fd, temp_path = tempfile.mkstemp(
                prefix=f".{filename}.restore-", dir=str(ROOT)
            )
            with os.fdopen(fd, "wb") as output:
                with response["Body"] as body:
                    shutil.copyfileobj(body, output)
            if filename == "episodes_index.jsonl":
                if os.path.getsize(temp_path) == 0:
                    raise ValueError("empty episode index")
                _merge_index_keep_all(path, temp_path)
            if filename.endswith(".json"):
                with open(temp_path, encoding="utf-8") as restored_file:
                    json.load(restored_file)
            os.replace(temp_path, path)
            temp_path = None
            restored += 1
        except Exception as exc:
            print(
                f"[durable-store] invalid snapshot for {filename}: "
                f"{type(exc).__name__}",
                flush=True,
            )
        finally:
            if temp_path and os.path.exists(temp_path):
                os.unlink(temp_path)

    print(
        f"[durable-store] restored {restored} snapshot(s) "
        f"from object storage",
        flush=True,
    )
    return restored
