#!/usr/bin/env python3
"""Incrementally refresh the lightweight RareToons episode index.

The addon reads episodes_index.jsonl and posters.json. This script:

  1. collects the newest hub pages from WordPress RSS, the public WordPress
     REST posts API, /home/, and the current/previous month archives,
  2. adds unseen hubs and re-crawls existing hubs whose WordPress modified
     timestamp changed (RSS remains a discovery fallback),
  3. (re)crawls only a small, bounded batch with crawler.parse_hub_page +
     parse_hubs.parse_html,
  4. atomically updates episodes_index.jsonl, posters.json, and the small
     refresh-state file.

Run from the repo root:   python3 refresh_index.py [feed_pages] [rest_pages]

Usage notes:
  * needs `pip install -r requirements.txt`
  * idempotent: re-running replaces the same hubs' rows, keeps the rest
  * the addon can run this automatically every eight minutes, or it can be
    run manually from the repo root
"""
import concurrent.futures as cf
import json
import math
import os
import re
import sys
import time
import html
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

import requests

ROOT = Path(__file__).parent
sys.path.insert(0, str(ROOT))
from durable_store import (  # noqa: E402
    is_configured as durable_store_is_configured,
    sync_local_file,
)
from hub_dedupe import hub_slug  # noqa: E402
import crawler as C          # noqa: E402
import parse_hubs as P       # noqa: E402
from site_config import is_rare_site_host  # noqa: E402

PARSER_VERSION = getattr(P, "PARSER_VERSION", 1)
FRESH_CHECKPOINT_EVERY = 5
BACKFILL_CHECKPOINT_EVERY = 25
SITE = "https://" + C.HOST
WP_POSTS_API = f"{SITE}/wp-json/wp/v2/posts"
WP_MEDIA_API = f"{SITE}/wp-json/wp/v2/media"
WP_REST_PER_PAGE = 100
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"}


def strong(u):
    p = urlparse(u.split("#")[0])
    return unquote(p.path).lower().rstrip("/")


def is_real_hub(u):
    p = strong(u)
    if "/category/" in p or "replytocom" in u or p.endswith("/feed") or "/feed/" in p:
        return False
    return p.startswith("/hindi/")


def is_root_level_post_url(u):
    """Recognize canonical root-level post permalinks from the WordPress site."""
    parsed = urlparse(u)
    if (parsed.scheme not in ("http", "https")
            or not is_rare_site_host(parsed.hostname)
            or parsed.query or parsed.fragment):
        return False
    segments = unquote(parsed.path).strip("/").split("/")
    if len(segments) != 1 or not segments[0]:
        return False
    return segments[0].lower() not in {
        "home", "feed", "wp-json", "wp-admin", "wp-login.php",
        "wp-content", "wp-includes", "xmlrpc.php", "search", "category",
        "tag", "author", "page", "wp-sitemap.xml", "sitemap_index.xml",
    }


def canonical_hub_url(url):
    """Map a legacy /hindi/<slug>/ hub to its current root-level permalink."""
    if not url:
        return ""
    normalized = C.canon(url)
    parsed = urlparse(normalized)
    path = unquote(parsed.path)
    if path.lower().startswith("/hindi/"):
        path = path[len("/hindi"):]
    return f"{parsed.scheme}://{parsed.netloc}{path}"


def _poster_from_post(post, media_urls=None):
    title = post.get("title")
    if isinstance(title, dict):
        title = title.get("rendered")
    title = html.unescape(re.sub(r"<[^>]*>", " ", str(title or "")))
    title = re.sub(r"\s+", " ", title).strip()
    embedded = post.get("_embedded") or {}
    media = embedded.get("wp:featuredmedia") or []
    if isinstance(media, dict):
        media = [media]
    image_url = next(
        (
            item.get("source_url")
            for item in media
            if isinstance(item, dict) and item.get("source_url")
        ),
        "",
    )
    if not image_url and media_urls:
        image_url = media_urls.get(str(post.get("featured_media")), "")
    parsed = urlparse(image_url)
    if (not title or parsed.scheme != "https"
            or not is_rare_site_host(parsed.hostname)
            or not parsed.path.startswith("/wp-content/uploads/")):
        return None
    return title, image_url


def _refresh_poster_catalog(updates):
    """Merge fresh featured images into posters.json without dropping fallbacks."""
    if not updates:
        return 0
    poster_file = ROOT / "posters.json"
    try:
        existing = json.loads(poster_file.read_text(encoding="utf-8"))
        if not isinstance(existing, dict):
            existing = {}
    except (OSError, ValueError):
        existing = {}
    merged = dict(existing)
    for title, image_url in updates.items():
        if title and image_url:
            merged[title] = image_url
    changed = sum(
        1 for title, image_url in updates.items()
        if existing.get(title) != image_url
    )
    if changed:
        temporary = poster_file.with_suffix(poster_file.suffix + ".tmp")
        temporary.write_text(
            json.dumps(merged, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        os.replace(temporary, poster_file)
        sync_local_file("posters.json")
    return changed


def collect_targets(feed_pages, rest_pages=None, log=None,
                    progress_callback=None, poster_updates=None):
    """Collect new/recent hub links plus WordPress modification timestamps.

    RSS is useful when available, but it is not a reliable source of truth:
    some WordPress installs return HTTP 500 for /feed/. The public REST API
    both discovers newly published posts and, ordered by modified time, finds
    edits to existing hub pages that RSS may omit.
    """
    if log is None:
        log = lambda *a: None

    def report_progress(phase, current_page=None):
        if progress_callback:
            progress_callback({
                "phase": phase,
                "current_page": current_page,
            })

    cand, feed, wp_posts = set(), [], {}
    for page in range(1, feed_pages + 1):
        report_progress("feed_scan", page)
        feed_url = f"{SITE}/feed/?paged={page}"
        try:
            r = requests.get(feed_url, headers=UA, timeout=30)
        except requests.RequestException as exc:
            log(f"[feed] request failed at page {page}: {exc}")
            break
        if r.status_code != 200:
            log(f"[feed] HTTP {r.status_code} at page {page}; using REST fallback")
            break
        items = re.findall(r"<item>(.*?)</item>", r.text, re.S)
        if not items:
            if page == 1:
                log("[feed] no RSS items; using REST fallback")
            break
        for it in items:
            l = re.search(r"<link>(.*?)</link>", it, re.S)
            if l:
                feed.append(l.group(1).strip())
        time.sleep(0.2)

    # WordPress caps `per_page` at 100. Scan a separately configurable,
    # deeper window ordered by modification time; this catches new posts and
    # edits even when the RSS feed is unavailable or has fallen behind.
    if rest_pages is None:
        rest_pages = max(1, math.ceil(max(feed_pages, 1) * 10 / WP_REST_PER_PAGE))
    rest_pages = max(1, int(rest_pages))
    for page in range(1, rest_pages + 1):
        report_progress("wordpress_scan", page)
        try:
            r = requests.get(
                WP_POSTS_API,
                headers=UA,
                params={
                    "per_page": WP_REST_PER_PAGE,
                    "page": page,
                    "orderby": "modified",
                    "order": "desc",
                    "_fields": "link,modified_gmt,title,featured_media",
                },
                timeout=30,
            )
        except requests.RequestException as exc:
            log(f"[wp-api] request failed at page {page}: {exc}")
            break
        if r.status_code != 200:
            log(f"[wp-api] HTTP {r.status_code} at page {page}")
            break
        try:
            posts = r.json()
        except (ValueError, json.JSONDecodeError) as exc:
            log(f"[wp-api] invalid JSON at page {page}: {exc}")
            break
        if not isinstance(posts, list) or not posts:
            break
        poster_posts = []
        for post in posts:
            url = (post.get("link") or "").strip()
            if not url or not (is_real_hub(url) or is_root_level_post_url(url)):
                continue
            normalized_url = canonical_hub_url(url)
            cand.add(normalized_url)
            poster_posts.append(post)
            key = strong(normalized_url)
            wp_posts[key] = {
                "url": normalized_url,
                "modified_gmt": post.get("modified_gmt") or "",
            }
        media_ids = sorted({
            post.get("featured_media")
            for post in poster_posts
            if isinstance(post.get("featured_media"), int)
            and post.get("featured_media") > 0
        })
        media_urls = {}
        if media_ids:
            try:
                media_response = requests.get(
                    WP_MEDIA_API,
                    headers=UA,
                    params={
                        "include[]": media_ids,
                        "per_page": min(len(media_ids), WP_REST_PER_PAGE),
                        "_fields": "id,source_url",
                    },
                    timeout=30,
                )
                if media_response.status_code == 200:
                    media_records = media_response.json()
                    if isinstance(media_records, list):
                        media_urls = {
                            str(item.get("id")): item.get("source_url", "")
                            for item in media_records
                            if isinstance(item, dict) and item.get("id")
                        }
                else:
                    log(f"[wp-media] HTTP {media_response.status_code} at page {page}")
            except (requests.RequestException, ValueError, json.JSONDecodeError) as exc:
                log(f"[wp-media] request failed at page {page}: {exc}")
        for post in poster_posts:
            poster = _poster_from_post(post, media_urls)
            if poster and poster_updates is not None:
                poster_updates[poster[0]] = poster[1]
        if len(posts) < WP_REST_PER_PAGE:
            break

    now = datetime.now(timezone.utc)
    previous_month = now.replace(day=1) - timedelta(days=1)
    archives = (
        f"/{previous_month.year}/{previous_month.month:02d}/",
        f"/{now.year}/{now.month:02d}/",
    )
    for listing in ("/home/", *archives):
        report_progress("archive_scan")
        try:
            r = requests.get(SITE + listing, headers=UA, timeout=30)
            cand |= set(re.findall(r'href="' + SITE + r'(/hindi/[^"]+?)/?"', r.text))
        except requests.RequestException:
            pass
    cand = {SITE + c if c.startswith("/") else c for c in cand}
    cand |= set(feed)
    return cand, feed, wp_posts


def _parse_utc(value):
    if not value:
        return None
    value = str(value).strip().replace(" UTC", "+00:00")
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def select_targets(cand, feed, wp_posts, hub_pages,
                   baseline_modified_gmt=None):
    """Return new, modified, or stale-parser hub pages awaiting backfill."""
    hub_by_key = {strong(h.get("url", "")): h for h in hub_pages}
    candidate_hubs = set()
    for url in cand:
        if not (is_real_hub(url) or is_root_level_post_url(url)):
            continue
        canonical_url = canonical_hub_url(url)
        if canonical_url and is_root_level_post_url(canonical_url):
            candidate_hubs.add(canonical_url)
    legacy_migrations = set()
    # The old /hindi/<slug>/ route can now serve another season's content.
    # Rebuild from the root-level WordPress permalink instead of refreshing
    # that alias and trusting its misleading URL or stale title.
    for hub in hub_pages:
        old_url = hub.get("url") or ""
        canonical_url = canonical_hub_url(old_url)
        if canonical_url and is_root_level_post_url(canonical_url):
            candidate_hubs.add(canonical_url)
        old_host = (urlparse(old_url).hostname or "").lower()
        canonical_host = (urlparse(canonical_url).hostname or "").lower()
        old_path = urlparse(old_url).path.lower()
        if (canonical_url and is_root_level_post_url(canonical_url)
                and (old_host != canonical_host or old_path.startswith("/hindi/"))):
            # A legacy-host root URL has the same path-only key as its current
            # counterpart. Force one crawl so its old row copies are replaced.
            legacy_migrations.add(canonical_url)

    new_targets = {
        u for u in candidate_hubs
        if strong(u) not in hub_by_key or u in legacy_migrations
    }
    modified_updates = set()
    # Requeue every stored hub with an old parser version. `run()` still
    # processes only max_hubs per cycle, so old catalogs backfill gradually
    # even when a hub falls outside the current bounded WordPress scan.
    parser_updates = {
        canonical_hub_url(url) for url in stale_parser_hub_urls(hub_pages)
    }
    parser_update_keys = {strong(url) for url in parser_updates}
    baseline = _parse_utc(baseline_modified_gmt)
    for key, post in wp_posts.items():
        post_url = canonical_hub_url(post.get("url") or key)
        key = strong(post_url)
        old = hub_by_key.get(key)
        modified = post.get("modified_gmt") or ""
        if old is None:
            continue
        try:
            parsed_version = int(old.get("parser_version") or 0)
        except (TypeError, ValueError):
            parsed_version = 0
        if (parsed_version < PARSER_VERSION and post_url
                and strong(post_url) not in parser_update_keys):
            # Preserve the canonical WordPress URL when it is not already
            # represented in the stored hub list.
            parser_updates.add(post_url)
            parser_update_keys.add(strong(post_url))
        if not modified:
            continue
        old_modified = old.get("wp_modified_gmt") or ""
        if modified == old_modified:
            continue
        # Existing indexes may predate per-hub WordPress timestamps. Use
        # their generation time as a one-time baseline rather than recrawling
        # every known hub on first boot. Pages modified after that baseline
        # are refreshed; older pages simply acquire their current timestamp.
        modified_at = _parse_utc(modified)
        if not old_modified and baseline and modified_at and modified_at <= baseline:
            continue
        modified_updates.add(post_url)

    # `feed` is retained in this signature for compatibility with older
    # callers; it remains part of discovery through `cand`, but an unchanged
    # RSS item alone must not trigger another crawl.
    targets_by_key = {}
    for url in new_targets | modified_updates | parser_updates:
        targets_by_key.setdefault(strong(url), url)
    return sorted(targets_by_key.values())


def stale_parser_hub_urls(hub_pages, parser_version=PARSER_VERSION):
    """Return hubs not yet parsed by the current parser version."""
    urls = set()
    for hub in hub_pages:
        try:
            current = int(hub.get("parser_version") or 0)
        except (TypeError, ValueError):
            current = 0
        if current < parser_version and hub.get("url"):
            urls.add(hub["url"])
    return sorted(urls)


def retained_index_rows(old_rows, refreshed_keys, fresh_rows=None):
    """Keep supported rows unless their hub was successfully refreshed.

    The site serves one post under several URLs (legacy ``/hindi/<slug>``,
    root-level ``/<slug>`` and comment-page copies). When the post is
    re-crawled under one of them, the older copies of the SAME post are
    superseded too: their player links are stale and previously survived
    next to the fresh rows, where they won the "first row per episode" merge
    and produced playback errors. ``fresh_rows`` (the rows just parsed) limits
    this to posts that really produced replacement rows.
    """
    if fresh_rows is None:
        refreshed_slugs = {hub_slug(k) for k in refreshed_keys}
    else:
        refreshed_slugs = {hub_slug(r.get("hub_url", "")) for r in fresh_rows}
    refreshed_slugs.discard("")
    if fresh_rows is None:
        replaced_keys = set(refreshed_keys)
    else:
        # A hub page that downloaded fine but parsed to ZERO playable rows
        # (partial page, anti-bot stub, links temporarily hidden) must not
        # wipe the show: only drop old rows for hubs that actually produced
        # replacement rows. Before, such a show silently vanished from the
        # catalog a few minutes after each refresh cycle.
        replaced_keys = {strong(r.get("hub_url", "")) for r in fresh_rows}
        replaced_keys.discard("")
    kept = []
    for row in old_rows:
        if strong(row.get("hub_url", "")) in replaced_keys:
            continue
        if hub_slug(row.get("hub_url", "")) in refreshed_slugs:
            continue
        row.pop("sb", None)
        row.pop("store", None)
        row.pop("wn", None)
        if any(row.get(field) for field in P.PROVIDER_FIELDS):
            kept.append(row)
    return kept


def _read_index_rows():
    path = ROOT / "episodes_index.jsonl"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def _load_refresh_state():
    """Load the small checkpoint, seeding from JSONL only on first use."""
    state_file = ROOT / "index_refresh_state.json"
    seed_file = ROOT / "index_refresh_seed.json"
    try:
        state = json.loads(state_file.read_text(encoding="utf-8"))
        if not isinstance(state, dict):
            state = {}
    except (OSError, ValueError):
        try:
            state = json.loads(seed_file.read_text(encoding="utf-8"))
            if not isinstance(state, dict):
                state = {}
        except (OSError, ValueError):
            state = {}

    hub_by_key = {}
    saved_hubs = state.get("hub_pages")
    has_saved_hubs = isinstance(saved_hubs, list)
    if has_saved_hubs:
        for hub in saved_hubs:
            if isinstance(hub, dict) and hub.get("url"):
                hub_by_key[strong(hub["url"])] = dict(hub)

    seed_rows = None
    if not has_saved_hubs:
        seed_rows = _read_index_rows()
        for row in seed_rows:
            url = row.get("hub_url")
            if url and strong(url) not in hub_by_key:
                hub_by_key[strong(url)] = {
                    "url": url,
                    "title": row.get("show", ""),
                    "parser_version": PARSER_VERSION,
                }

    baseline = state.get("generated_at")
    if not baseline:
        try:
            baseline = time.strftime(
                "%Y-%m-%d %H:%M:%S UTC",
                time.gmtime((ROOT / "episodes_index.jsonl").stat().st_mtime),
            )
        except OSError:
            baseline = None
    return {"generated_at": baseline}, hub_by_key, seed_rows


def _save_refresh_state(state, hub_by_key):
    state_file = ROOT / "index_refresh_state.json"
    temporary = state_file.with_suffix(state_file.suffix + ".tmp")
    snapshot = {
        **state,
        "hub_pages": sorted(hub_by_key.values(), key=lambda item: item["url"]),
    }
    temporary.write_text(
        json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(temporary, state_file)


def _fetch_hub_html(url):
    """Fetch one page through the crawler's retry/session stack."""
    html, _ = C.fetch(url)
    return html


def parse_fetched_hub(requested_url, html, final_url=None):
    """Parse against the actual response URL, not a stale requested alias."""
    effective_url = C.canon(final_url or requested_url)
    return C.parse_hub_page(effective_url, html)


def crawl_hub_rows(url):
    """Fetch + parse one hub page; returns (url, rec|None, parsed_rows)."""
    # Legacy /hindi/<slug> aliases can redirect to a different show (for
    # example the old Rurouni Kenshin S1 alias now lands on Frieren). Always
    # fetch the canonical root-level permalink for known hub pages.
    request_url = canonical_hub_url(url) or url
    html, final_url = C.fetch(request_url)
    if html is None:
        return url, None, []
    rec = parse_fetched_hub(request_url, html, final_url)
    season_hint = None
    info = rec.get("info") or {}
    m = re.search(r"\d+", str(info.get("season") or ""))
    if m:
        season_hint = int(m.group())
    else:
        m2 = P.SEASON_RE.search(rec.get("title", ""))
        if m2:
            season_hint = int(m2.group(1))
    parsed_rows = P.parse_html(
        html, rec["url"], rec.get("title", ""), season_hint,
        fetch=_fetch_hub_html,
    )
    # Keep every stream provider link; WatchNow/StreamBeta/store stay out.
    for _r in parsed_rows:
        _r.pop("sb", None)
        _r.pop("store", None)
        _r.pop("wn", None)
    return url, rec, parsed_rows


def run(feed_pages=1, rest_pages=2, max_hubs=8, quiet=False,
        progress_callback=None, checkpoint_callback=None, force_all=False,
        workers=1):
    """Refresh a bounded batch of new/changed hubs without a large data file.

    force_all=True re-crawls every stored hub page (used by the periodic link
    healer) so changed/expired provider links are replaced with fresh ones.
    """
    def log(*a):
        if not quiet:
            print(*a, flush=True)

    def report_progress(phase, completed=0, total=0, current=None,
                        priority=0, page=None):
        if progress_callback:
            progress_callback({
                "phase": phase,
                "completed_hubs": completed,
                "total_hubs": total,
                "current_hub": current,
                "current_page": page,
                "priority_hubs": priority,
            })

    report_progress("discovering")
    poster_updates = {}
    cand, feed, wp_posts = collect_targets(
        feed_pages, rest_pages=rest_pages, log=log,
        progress_callback=progress_callback,
        poster_updates=poster_updates,
    )
    posters_updated = _refresh_poster_catalog(poster_updates)

    state, hub_by_key, old_idx = _load_refresh_state()
    baseline = state.get("generated_at")
    if force_all:
        if old_idx is None:
            old_idx = _read_index_rows()
        hub_urls = {
            canonical_hub_url(hub.get("url")) or hub.get("url")
            for hub in hub_by_key.values()
            if isinstance(hub, dict) and hub.get("url")
        }
        hub_urls.update(
            canonical_hub_url(row.get("hub_url")) or row.get("hub_url")
            for row in old_idx if row.get("hub_url")
        )
        # Also pick up newly published hub pages in the same cycle, so the
        # full heal doubles as new-content + poster discovery.
        for url in cand:
            if is_real_hub(url) or is_root_level_post_url(url):
                canonical = canonical_hub_url(url)
                if canonical:
                    hub_urls.add(canonical)
        for post in wp_posts.values():
            url = post.get("url") if isinstance(post, dict) else ""
            if url and (is_real_hub(url) or is_root_level_post_url(url)):
                canonical = canonical_hub_url(url)
                if canonical:
                    hub_urls.add(canonical)
        targets = sorted(hub_urls)
        all_targets = list(targets)
        pending_targets = False
        priority_target_count = len(targets)
    else:
        all_targets = set(select_targets(
            cand, feed, wp_posts, list(hub_by_key.values()),
            baseline_modified_gmt=baseline,
        ))

        def freshness(url):
            post = wp_posts.get(strong(url), {})
            return (
                _parse_utc(post.get("modified_gmt"))
                or datetime.min.replace(tzinfo=timezone.utc),
                url,
            )

        # Do not revive the old all-hub parser backfill at app startup. Each
        # run handles at most max_hubs, leaving targets eligible next time.
        all_targets = sorted(all_targets, key=freshness, reverse=True)
        max_hubs = max(1, int(max_hubs))
        targets = all_targets[:max_hubs]
        pending_targets = len(all_targets) > len(targets)
        priority_target_count = len(targets)
    if targets and old_idx is None:
        old_idx = _read_index_rows()
    if old_idx is None:
        old_idx = []
    report_progress(
        "latest_content" if priority_target_count else "catalog_finalize",
        total=len(targets),
        priority=priority_target_count,
    )
    log(f"[targets] {len(targets)} hub pages in this batch "
        f"({len(all_targets)} pending new/changed)")

    target_keys = {strong(t) for t in targets}
    baseline_at = _parse_utc(baseline)
    # Seed timestamps for unchanged existing hubs. This avoids a one-time
    # recrawl when the lightweight state file is first created.
    for key, post in wp_posts.items():
        old = hub_by_key.get(key)
        modified = post.get("modified_gmt") or ""
        if (old is None or key in target_keys or old.get("wp_modified_gmt")
                or not modified):
            continue
        modified_at = _parse_utc(modified)
        if baseline_at and modified_at and modified_at <= baseline_at:
            old["wp_modified_gmt"] = modified

    original_hub_keys = set(hub_by_key)
    new_hubs, new_rows, fails = [], [], []
    refreshed_keys = set()
    t0 = time.time()

    def publish_snapshot(completed):
        # Keep the baseline fixed while work is pending or failed, so no
        # unprocessed or failed hub disappears from the next scan.
        if (completed >= len(targets) and not pending_targets and not fails):
            state["generated_at"] = time.strftime(
                "%Y-%m-%d %H:%M:%S UTC", time.gmtime()
            )
        kept = retained_index_rows(old_idx, refreshed_keys, new_rows)
        final_rows = kept + new_rows

        index_synced = True
        # Safety net: never persist an index that suddenly lost >5% of its
        # rows in one refresh cycle (bad crawl / blocked upstream); keep
        # serving the previous file instead of shrinking the catalog.
        shrank = bool(old_idx) and len(final_rows) < 0.95 * len(old_idx)
        if shrank:
            log(f"[refresh] refusing to save: index would shrink "
                f"{len(old_idx)} -> {len(final_rows)} rows")
        if refreshed_keys and not shrank:
            index_tmp = ROOT / "episodes_index.jsonl.tmp"
            with open(index_tmp, "w", encoding="utf-8") as f:
                for row in final_rows:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
            os.replace(index_tmp, ROOT / "episodes_index.jsonl")
            index_synced = sync_local_file("episodes_index.jsonl")
        _save_refresh_state(state, hub_by_key)
        if index_synced:
            sync_local_file("index_refresh_state.json")
        elif durable_store_is_configured():
            log("[durable-store] skipped checkpoint upload because the "
                "episode index upload failed")

        if checkpoint_callback and refreshed_keys:
            if completed >= len(targets) and not pending_targets:
                phase = "complete"
            else:
                phase = "latest_content"
            checkpoint_callback({
                "phase": phase,
                "completed_hubs": completed,
                "total_hubs": len(targets),
                "current_hub": None,
                "current_page": None,
                "priority_hubs": priority_target_count,
            })
        return kept, final_rows

    phase = "latest_content" if priority_target_count else "catalog_finalize"
    total_targets = len(targets)
    checkpoint_every = (max(total_targets, 1) if force_all
                        else FRESH_CHECKPOINT_EVERY)

    def record_success(url, rec, parsed_rows):
        canonical_url = rec.get("url") or url
        key = strong(canonical_url)
        prior = (hub_by_key.get(key) or hub_by_key.get(strong(url))
                 or next((item for item in hub_by_key.values()
                          if hub_slug(item.get("url", ""))
                          == hub_slug(canonical_url)), {}))
        post = wp_posts.get(key)
        metadata = {
            "url": canonical_url,
            "title": rec.get("title", ""),
            "parser_version": PARSER_VERSION,
        }
        if post and post.get("modified_gmt"):
            metadata["wp_modified_gmt"] = post["modified_gmt"]
        elif prior.get("wp_modified_gmt"):
            metadata["wp_modified_gmt"] = prior["wp_modified_gmt"]
        if key not in original_hub_keys:
            new_hubs.append(metadata)
        hub_by_key.pop(strong(url), None)
        if is_root_level_post_url(canonical_url):
            canonical_slug = hub_slug(canonical_url)
            for old_key, old_hub in list(hub_by_key.items()):
                if (old_key != key and canonical_slug
                        and hub_slug(old_hub.get("url", ""))
                        == canonical_slug):
                    hub_by_key.pop(old_key, None)
        hub_by_key[key] = metadata
        refreshed_keys.update((key, strong(url)))
        # Every stream provider is written; WatchNow/StreamBeta/store stay out.
        new_rows.extend(
            _r for _r in parsed_rows
            if any(_r.get(_f) for _f in P.PROVIDER_FIELDS)
        )

    def target_done(completed, url, rec, parsed_rows):
        if rec is None:
            fails.append(url)
        else:
            record_success(url, rec, parsed_rows)
        report_progress(
            phase, completed=completed, total=total_targets,
            priority=priority_target_count,
        )
        if completed % checkpoint_every == 0 or completed == total_targets:
            publish_snapshot(completed)
            if completed % 20 == 0 or completed == total_targets:
                log(f"  [{completed}/{total_targets}] hubs={len(new_hubs)} "
                    f"ep-rows={len(new_rows)} "
                    f"fails={len(fails)} {time.time()-t0:.0f}s")

    try:
        worker_count = max(1, int(workers or 1))
    except (TypeError, ValueError):
        worker_count = 1
    if worker_count > 1 and total_targets > 1:
        completed = 0
        with cf.ThreadPoolExecutor(
            max_workers=min(worker_count, total_targets),
            thread_name_prefix="heal-hub",
        ) as pool:
            futures = {pool.submit(crawl_hub_rows, url): url
                       for url in targets}
            for fut in cf.as_completed(futures):
                url = futures[fut]
                try:
                    _, rec, parsed_rows = fut.result()
                except Exception:
                    rec, parsed_rows = None, []
                completed += 1
                target_done(completed, url, rec, parsed_rows)
    else:
        report_progress(
            phase, completed=0, total=total_targets, current=None,
            priority=priority_target_count,
        )
        for i, url in enumerate(targets):
            report_progress(
                phase, completed=i, total=total_targets, current=i + 1,
                priority=priority_target_count,
            )
            try:
                _, rec, parsed_rows = crawl_hub_rows(url)
            except Exception:
                rec, parsed_rows = None, []
            target_done(i + 1, url, rec, parsed_rows)

    if not targets:
        report_progress("catalog_finalize")
        kept, final_rows = publish_snapshot(0)
    else:
        kept = retained_index_rows(old_idx, refreshed_keys, new_rows)
        final_rows = kept + new_rows

    log(f"[crawl] new-hubs={len(new_hubs)} ep-rows={len(new_rows)} "
        f"fails={len(fails)} ({time.time()-t0:.0f}s)")
    for f_ in fails[:10]:
        log("   FAIL:", f_)
    log(f"[merge] index rows {len(old_idx)} -> {len(final_rows)} "
        f"(kept {len(kept)}, fresh {len(new_rows)})")
    log(f"[merge] shows {len({r['show'] for r in old_idx})} -> "
        f"{len({r['show'] for r in final_rows})}")
    if posters_updated:
        log(f"[posters] refreshed {posters_updated} catalog poster entries")
    return {"targets": len(targets),
            "pending_hubs": len(all_targets) - len(targets),
            "priority_hubs": priority_target_count,
            "new_hubs": len(new_hubs),
            "new_rows": len(new_rows),
            "new_store_rows": 0,
            "fails": len(fails),
            "shows": (
                len({r["show"] for r in final_rows})
                if old_idx else
                len({hub.get("title") for hub in hub_by_key.values()
                     if hub.get("title")})
            ),
            "posters_updated": posters_updated,
            "index_updated": bool(refreshed_keys)}


def main():
    feed_pages = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    rest_pages = int(sys.argv[2]) if len(sys.argv) > 2 else 2
    max_hubs = int(sys.argv[3]) if len(sys.argv) > 3 else 8
    run(feed_pages, rest_pages=rest_pages, max_hubs=max_hubs)


if __name__ == "__main__":
    main()
