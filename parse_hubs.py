#!/usr/bin/env python3
"""
Context-aware re-parse of rareanimes hub pages.

Extracts per-episode, per-language WatchMultQuality and HubCloud stream links:
  "Episode 01 - Somber News"
  "Hindi Uncut - [WatchMultQuality] only"
  "Tamil       - [WatchMultQuality] only"
  "HubCloud" direct-file links

Output: episodes_index.jsonl
  {show, hub_url, season, episode, ep_title, lang, dub, mq, hc}

STREAMING FILES ONLY: ZIP packs, zipcloud, filepress are never indexed -
the addon serves streams, not downloads. WatchNow links are not indexed at
all. Direct-file providers are indexed as `hc` (HubCloud), `dlb` (DLBeta),
`mg` (Mega) and `mf` (MediaFire); these are proxied as seek-safe streams.

Some hubs carry no player link at all: they only link to the site's "Linker"
store pages (store.animetoonhindi.com/archives/ID), one per provider/language/
season range, and those pages hold the supported zipper links. Pass
``fetch=callable`` to parse_html() and the store pages are followed and merged
(store_pages / parse_store_html / store_rows). WatchMultiQuality store pages
become `mq`, HubCloud store pages become `hc`, and ZIP/download pages are
skipped.
"""
import concurrent.futures as cf
import json
import re
import threading
import time
from pathlib import Path
from urllib.parse import urlparse, unquote, parse_qs

import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).parent
OUT = ROOT / "episodes_index.jsonl"
HUB_INDEX = ROOT / "episodes_index.jsonl"
HUB_CRAWL = ROOT / "hub_pages.jsonl"
DONE = ROOT / "parse_done.json"
PARSER_VERSION = 10

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
WORKERS = 12
TIMEOUT = 30

lock = threading.Lock()
done = set()
if DONE.exists():
    done.update(json.loads(DONE.read_text()))

sess_local = threading.local()


def get_s():
    if not hasattr(sess_local, "s"):
        s = requests.Session()
        s.headers.update({
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        })
        s.mount("https://", requests.adapters.HTTPAdapter(max_retries=3, pool_maxsize=16))
        sess_local.s = s
    return sess_local.s


def fetch(url):
    s = get_s()
    for attempt in range(4):
        try:
            r = s.get(url, timeout=TIMEOUT)
            if r.status_code == 200:
                return r.text
            if r.status_code in (429, 503):
                time.sleep(4 * (attempt + 1))
                continue
            return None
        except requests.RequestException:
            time.sleep(2 * (attempt + 1))
    return None


EP_HEAD_RE = re.compile(
    r"^\s*(?:Episode|Ep(?:isode)?)\s*[-–:]?\s*(\d{1,3})\b"
    r"(?:\s*\(\d{1,4}\))?\s*(?:[-–:]\s*(?P<title>.*))?$",
    re.I)
MAYBE_EP_RE = re.compile(r"\b(?:episode|ep)\.?\s*(\d{1,3})\b", re.I)
SEASON_RE = re.compile(r"\bseason\s*[-–:]?\s*(\d{1,3})", re.I)
S_E_RE = re.compile(r"\bS(\d{1,2})E(\d{1,3})\b", re.I)

# Provider/dub headings used by the site. These are deliberately kept
# separate from the audio language: e.g. "Muse DUB" may contain Hindi,
# Tamil and Telugu rows, while "Anime Times DUB" can contain the same
# languages for the same episode.
DUB_HEADING_RE = re.compile(
    r"\b(muse(?:\s+india)?|anime\s+times|ani\s*me\s+times)\s+dub\b",
    re.I)

def detect_dub_heading(text):
    m = DUB_HEADING_RE.search(re.sub(r"\s+", " ", text or ""))
    if not m:
        return ""
    value = re.sub(r"\s+", " ", m.group(1)).strip()
    if re.fullmatch(r"muse", value, re.I):
        return "Muse India"
    if re.fullmatch(r"anime\s*times", value, re.I):
        return "Anime Times"
    return value.title()

# trailing language token of a one-line episode entry
# ('Episode 01 - The Electric Boy Hindi - [ WatchMultQuality ] ...')
LANG_TAIL_RE = re.compile(
    r"[\u2013\s-]\s*((?:hindi|english|tamil|telugu|malayalam|bengali|kannada|"
    r"marathi|punjabi|dual\s*audio|dual|multi\s*audio|multi)(?:\s*(?:sub|dub|"
    r"subbed|dubbed|audio))?)\s*$", re.I)

def _stream_kind(label, href):
    """Classify a link. A zipper URL is WatchMultiQuality (mq) even when
    its visible label says 'Download'. WatchNow labels are never indexed,
    even if the URL itself is a zipper."""
    tl = (label or "").lower()
    if re.search(r"watch\s*now|watchnow", tl):
        return "dl"
    if re.search(r"\bzip\b|zipcloud|\bbatch\b|stream\s*beta|streambeta", tl):
        return "dl"
    if is_pentagon_url(href):
        return "pg"
    kind = classify_label(label)
    if kind in PROVIDER_FIELDS:
        return kind
    if is_streaming_url(href):
        return "mq"
    return kind


LANG_SECTION_RE = re.compile(
    r"^\s*(?P<lang>hindi|english|tamil|telugu|japanese|malayalam|bengali|"
    r"kannada|marathi|punjabi|dual\s*audio|dual|multi\s*audio|multi)"
    r"(?:\s+(?:sub(?:bed)?|dub(?:bed)?|uncut|censored))?"
    r"(?:\s*[-\u2013\u2014]\s*(?:download|watch|stream)(?:\s+.*)?)?\s*$",
    re.I)


def detect_language_section(text):
    """Return the audio language from a standalone section heading."""
    m = LANG_SECTION_RE.fullmatch(re.sub(r"\s+", " ", text or "").strip())
    if not m:
        return ""
    value = re.sub(r"\s+", " ", m.group("lang")).strip()
    if re.fullmatch(r"dual(?:\s*audio)?", value, re.I):
        return "Dual Audio"
    if re.fullmatch(r"multi(?:\s*audio)?", value, re.I):
        return "Multi Audio"
    return value.title()


PROVIDER_FIELDS = ("mq", "hc", "dlb", "mg", "mf", "pg")


def classify_label(t):
    tl = t.lower()
    if re.search(r"watch\s*now|watchnow", tl):
        return "dl"          # WatchNow streams are not indexed
    if re.search(r"hub\s*cloud|hubcloud", tl):
        return "hc"
    if re.search(r"watch\s*multi\s*quality|mult\s*quality|muliquality", tl):
        return "mq"
    if re.search(r"dl\s*beta|dlbeta|watch\s*beta|watchbeta", tl):
        return "dlb"
    if re.search(r"\bmega\b|mega\.nz", tl):
        return "mg"
    if re.search(r"media\s*fire|mediafire", tl):
        return "mf"
    if re.search(r"stream\s*beta|streambeta", tl):
        return "sb"
    if re.search(r"\bpentagon\b|\bpenta\b", tl):
        return "pg"
    return "dl"


def is_pentagon_url(u):
    """True only for current-provider /pentagon/?url=<code> pages."""
    try:
        parsed = urlparse(u or "")
        host = (parsed.hostname or "").lower().rstrip(".")
        path = (parsed.path or "").rstrip("/").lower()
        code = (parse_qs(parsed.query).get("url") or [""])[0].strip()
        return (parsed.scheme.lower() == "https"
                and host in {"animetoonhindi.com", "www.animetoonhindi.com"}
                and path == "/pentagon"
                and not parsed.username and not parsed.password
                and parsed.port in (None, 443)
                and bool(code))
    except ValueError:
        return False


def is_streaming_url(u):
    """True only for current Animetoonshindi zipper / pentagon links.
    Legacy cached rows are handled by playback validation, not new ingestion."""
    try:
        parsed = urlparse(u or "")
        host = (parsed.hostname or "").lower().rstrip(".")
        path = (parsed.path or "").rstrip("/").lower()
        valid_endpoint = (parsed.scheme.lower() == "https"
                          and path in ("/zipper", "/pentagon")
                          and not parsed.username and not parsed.password
                          and parsed.port in (None, 443))
    except ValueError:
        return False
    if not valid_endpoint:
        return False
    if path == "/pentagon" and not is_pentagon_url(u):
        return False
    if any(x in host for x in ("zipcloud", "mega.nz", "mediafire",
                               "filepress", "gofile", "1fichier")):
        return False
    return host in {"animetoonhindi.com", "www.animetoonhindi.com"}


# ---- store pages ----------------------------------------------------------
# Not every hub carries the per-episode player links itself. Some only link
# out to the site's "Linker" store pages (store.animetoonhindi.com/archives/ID),
# one per provider/language/season range, and THOSE pages hold current
# animetoonhindi.com/zipper links. New ingestion only accepts this host.
# The hub parses to zero rows unless we follow them. The site migrated its
# Linker pages from store.animetoonhindi.com to animetoonhindi.com/archives/;
# both forms are still present in old and newly published hubs.
STORE_HOSTS = ("store.animetoonhindi.com", "animetoonhindi.com")
# A bounded number of store pages per hub (the largest hubs link six).
STORE_PAGE_MAX = 24
STORE_E_RE = re.compile(r"\bS(\d{1,2})\s*E(\d{1,4})\b", re.I)
STORE_SHORT_E_RE = re.compile(
    r"\bE(?:p(?:isode)?)?\s*\.?\s*(\d{1,4})\b", re.I)
STORE_LABEL_LANG_RE = re.compile(r"^\s*\[\s*([A-Za-z][A-Za-z /&'-]{1,20}?)\s*\]")
STORE_WORD_LANG_RE = re.compile(
    r"\b(hindi|english|tamil|telugu|malayalam|bengali|kannada|marathi|"
    r"punjabi|japanese|urdu)\b", re.I)
# Link labels / page titles that name a file host (or a ZIP batch) instead of
# a player, so they are never opened.
STORE_HOST_SKIP_RE = re.compile(
    r"zipcloud|\bzip\b|\bbatch\b|stream\s*beta|streambeta", re.I)


def is_store_url(u):
    parsed = urlparse(u or "")
    host = (parsed.hostname or "").lower().rstrip(".")
    if host not in STORE_HOSTS:
        return False
    # Do not treat arbitrary links on the provider host as Linker pages.
    # The current host uses /archives/<id>; the legacy host's Linker URLs may
    # use a different path, so retain the host-only rule for that host.
    return host == "store.animetoonhindi.com" or bool(
        re.match(r"^/archives(?:/|$)", parsed.path or "", re.I))


def store_kinds(text):
    """Provider kinds named in a label/title, in order of appearance."""
    tl = re.sub(r"\s+", " ", text or "").lower()
    found = []
    for pattern, kind in (
        (r"hub\s*cloud|hubcloud", "hc"),
        (r"watch\s*multi\s*quality|multi\s*quality|multiquality|mult\s*quality", "mq"),
        (r"dl\s*beta|dlbeta|watch\s*beta|watchbeta", "dlb"),
        (r"\bmega\b|mega\.nz", "mg"),
        (r"media\s*fire|mediafire", "mf"),
        (r"\bpentagon\b|\bpenta\b", "pg"),
    ):
        if re.search(pattern, tl):
            found.append(kind)
    return found


def store_kind(text):
    """Provider hint from a store link label or a store page title.

    Returns 'mq' (WatchMultiQuality), 'hc' (HubCloud), 'dlb' (DLBeta),
    'mg' (Mega), 'mf' (MediaFire), 'download' for a WatchNow link, file host
    / ZIP batch page, or '' when the text does not name a provider.
    """
    tl = re.sub(r"\s+", " ", text or "").lower()
    if STORE_HOST_SKIP_RE.search(text or ""):
        return "download"
    kinds = store_kinds(text)
    if kinds:
        return kinds[0]
    if re.search(r"watch\s*now|watchnow", tl):
        return "download"     # WatchNow streams are not indexed
    return ""


def default_probe(url):
    """Redirect target of a provider zipper (no body), or '' when unknown.

    Used to classify a store page whose title/labels do not name a provider:
    a player redirects to `/multiquality/` or `/streambeta/`, while a file
    host answers 200 with a download page.
    """
    try:
        r = requests.get(url, allow_redirects=False, timeout=8,
                         headers={"User-Agent": UA})
        return (r.headers.get("Location") or "").strip()
    except requests.RequestException:
        return ""


def store_pages(root):
    """Store pages a hub links to, with the provider kind of each link.

    ``root`` is the hub HTML (or an already-parsed page/container Tag).
    """
    if isinstance(root, str):
        root = BeautifulSoup(root, "lxml")
    content = root.find(
        "div", class_=lambda c: c and "entry-content" in c) or root
    pages, seen = [], set()
    for a in content.find_all("a", href=True):
        href = (a.get("href") or "").split("#")[0].strip()
        if not href or not is_store_url(href) or href in seen:
            continue
        parent = a.find_parent(
            ["h1", "h2", "h3", "h4", "h5", "h6", "p", "li", "strong"])
        label = " ".join(x for x in (
            a.get_text(" ", strip=True),
            parent.get_text(" ", strip=True) if parent else "") if x)
        kind = store_kind(label)
        if kind == "download":
            continue                      # file host / ZIP: never a stream
        seen.add(href)
        pages.append({"kind": kind, "url": href})
    return pages


def _page_language(text):
    m = STORE_WORD_LANG_RE.search(text or "")
    if m:
        return m.group(1).title()
    if re.search(r"\bdual\s*audio\b", text or "", re.I):
        return "Dual Audio"
    if re.search(r"\bmulti\s*audio\b", text or "", re.I):
        return "Multi Audio"
    return ""


def _label_language(text):
    """Infer an audio label embedded in an episode/link label.

    Linker pages often use labels such as ``Untouched CR (Multi Audio)`` or
    ``Untouched CR (Hindi)`` without the bracketed language prefix used by
    the older pages.  Treating those as ``Default`` makes the runtime merge
    the release into the ordinary Hindi row and hides its player link.
    """
    text = re.sub(r"\s+", " ", text or "")
    if re.search(r"\bmulti\s*audio\b", text, re.I):
        return "Multi Audio"
    if re.search(r"\bdual\s*audio\b", text, re.I):
        return "Dual Audio"
    m = re.search(
        r"\((hindi|english|tamil|telugu|malayalam|bengali|kannada|"
        r"marathi|punjabi|japanese|urdu)\)", text, re.I)
    return m.group(1).title() if m else ""


def store_episode(label):
    """(episode, season|None) from a store-page link label."""
    m = STORE_E_RE.search(label or "")
    if m:
        return int(m.group(2)), int(m.group(1))
    m = STORE_SHORT_E_RE.search(label or "")
    if m:
        return int(m.group(1)), None
    m = re.search(r"\bepisode\s*\.?\s*(\d{1,4})\b", label or "", re.I)
    if m:
        return int(m.group(1)), None
    return None, None


def parse_store_html(html, store_url, show, season_hint, kind=None,
                     hub_url=None, probe=None):
    """Per-episode rows from one store ("Linker") page.

    Labels differ per page: "Ninja Hattori Returns S01E01",
    "The Tom and Jerry Show Season 1 Episode 01", "Boruto E93
    [RareToonsIndia].mp4 [92.08 MB]", "[Tamil] – Luckyman S01E01". The
    language comes from the label prefix first, then the page title, then the
    hub title; the season from the label, the page title, then the hub.

    ``kind`` is the provider named by the hub's link to this page (or None).
    Every link is classified on its own when it names a provider; otherwise
    the page's provider is used, and when the page names none either, one
    redirect probe decides between the MultiQuality player and a download /
    WatchNow page (which is dropped).
    """
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    title_tag = soup.find("title")
    page_title = re.sub(
        r"\s*[\u2013-]\s*Linker\s*$", "",
        title_tag.get_text(strip=True) if title_tag else "")
    page_lang = _page_language(page_title) or _page_language(show)
    page_season = season_hint
    m = SEASON_RE.search(page_title or "")
    if m:
        page_season = int(m.group(1))
    content = soup.find(
        "div", class_=lambda c: c and "entry-content" in c) or soup
    raw = []
    for a in content.find_all("a", href=True):
        href = (a.get("href") or "").strip()
        if not is_streaming_url(href):
            continue
        label = a.get_text(" ", strip=True)
        if store_kind(label) == "download":
            continue                      # file-host link next to the player
        episode, label_season = store_episode(label)
        raw.append((href, label, episode, label_season))
    if not raw:
        return []
    # Single-file pages (a movie, or "Part 1"/"Part 2") carry no episode
    # number in the label: number the unlabeled streaming links in order,
    # skipping the numbers already named on the same page.
    used = {ep for _, _, ep, _ in raw if ep is not None}
    next_ep = 1
    candidates = []
    for href, label, episode, label_season in raw:
        if episode is None:
            while next_ep in used:
                next_ep += 1
            episode = next_ep
            used.add(episode)
            next_ep += 1
        candidates.append((href, label, episode, label_season))

    if STORE_HOST_SKIP_RE.search(page_title or ""):
        return []                    # ZIP / batch / StreamBeta page
    page_kinds = store_kinds(page_title)
    if kind in PROVIDER_FIELDS and kind not in page_kinds:
        page_kinds.append(kind)
    if not page_kinds and probe is not None:
        # The title/labels named no provider: ask the player itself. One probe
        # is enough - every link on a page points at the same kind of player.
        for href, label, _, _ in candidates[:2]:
            location = (probe(href) or "").lower()
            if "multiquality" in location or "multi-quality" in location:
                page_kinds.append("mq")
                break
            if "watchbeta" in location or "dlbeta" in location:
                page_kinds.append("dlb")
                break
    if not page_kinds:
        return []                    # download/WatchNow page: nothing to index

    rows = {}
    for href, label, episode, label_season in candidates:
        link_kind = store_kind(label)
        if link_kind == "download":
            continue                    # ZIP / WatchNow link
        label_kinds = store_kinds(label)
        if label_kinds:
            target_kind = next((k for k in label_kinds if k in page_kinds), "")
            if not target_kind:
                continue                # provider does not match this page
        elif len(page_kinds) == 1:
            target_kind = page_kinds[0]
        elif kind in page_kinds:
            target_kind = kind
        else:
            target_kind = page_kinds[0]
        mlang = STORE_LABEL_LANG_RE.match(label)
        lang = ((mlang.group(1).strip() if mlang else "")
                or _label_language(label) or page_lang or "Default")
        season = label_season if label_season is not None else page_season
        key = (season, episode, lang.strip().lower())
        row = rows.get(key)
        if row is None:
            row = {"show": show, "hub_url": hub_url or store_url,
                   "season": season, "episode": episode, "ep_title": "",
                   "lang": lang, "dub": "", "mq": None, "hc": None,
                   "dlb": None, "mg": None, "mf": None, "pg": None}
            rows[key] = row
        if not row.get(target_kind):
            row[target_kind] = href
    return list(rows.values())


def store_rows(html, hub, show, season_hint, fetch, probe=None):
    """Fetch and merge the rows of every store page a hub links to.

    ``fetch(url) -> html|None`` is injected so callers keep their own HTTP
    stack (the crawler's retry+state, the addon's live fetcher, this script).
    ``probe(url) -> redirect target`` classifies pages that do not name a
    provider; it defaults to `default_probe`.
    """
    if fetch is None or not html:
        return []
    if probe is None:
        probe = default_probe
    merged = {}
    for item in store_pages(html)[:STORE_PAGE_MAX]:
        try:
            page = fetch(item["url"])
        except Exception:
            page = None
        if not page:
            continue
        for row in parse_store_html(page, item["url"], show, season_hint,
                                    item["kind"], hub_url=hub, probe=probe):
            key = (row.get("season"), row.get("episode"),
                   (row.get("lang") or "").lower())
            current = merged.get(key)
            if current is None:
                merged[key] = row
                continue
            for field in PROVIDER_FIELDS:
                if not current.get(field) and row.get(field):
                    current[field] = row[field]
    return list(merged.values())


# Site utility posts (dead-link report, policies) link to store pages too, but
# they are not shows: they must never become a catalog card.
UTILITY_HUB_RE = re.compile(
    r"/(?:dead[\s-]*link(?:[\s-]*report)?|dmca|disclaimer|contact(?:-us)?|"
    r"privacy[\s-]*policy|cookie[\s-]*policy)(?:/|$)", re.I)


def parse_html(html, hub, title, season_hint, fetch=None, probe=None):
    if UTILITY_HUB_RE.search(urlparse(hub or "").path or ""):
        return []
    soup = BeautifulSoup(html, "lxml")
    content = soup.find("div", class_=lambda c: c and "entry-content" in c)
    if content is None:
        return []
    out = []
    cur_ep = None
    cur_title = ""
    season = season_hint
    cur_dub = ""
    cur_lang = "Default"

    for el in content.find_all(["p", "li", "h1", "h2", "h3", "h4", "h5", "h6"]):
        if el.find(["p", "li", "h1", "h2", "h3", "h4", "h5", "h6"]):  # container -> skip
            continue
        txt = el.get_text(" ", strip=True)
        if not txt:
            continue
        section_lang = detect_language_section(txt)
        if section_lang:
            cur_lang = section_lang
        heading_dub = detect_dub_heading(txt)
        if heading_dub:
            cur_dub = heading_dub
            # A heading is only a section marker; it is not an episode row.
            if not re.search(r"\b(?:Episode|Ep)\b|\bS\d{1,2}E\d{1,3}\b", txt, re.I):
                continue
        if season is None and len(txt) < 120:
            m = SEASON_RE.search(txt)
            if m:
                season = int(m.group(1))
        m = EP_HEAD_RE.match(txt)
        if m and len(txt) < 200:
            cur_ep = int(m.group(1))
            t = (m.group("title") or "")
            # one-line layout: the links ride in the SAME element — the
            # episode title runs only up to the first bracket block
            t = re.split(r"\s*\[", t, maxsplit=1)[0].strip(" \u2013-:[]")
            cur_title = t
            # fall through: this very element may carry the episode's links
            # (old two-line layout keeps working: no anchors here -> the
            # next element's links are attributed to cur_ep)
        anchors = [(_stream_kind(a.get_text(" ", strip=True), a["href"]), a["href"])
                   for a in el.find_all("a", href=True)]
        # streaming files only: keep indexed direct/HLS providers; WatchNow
        # and ZIP/download links are dropped entirely
        anchors = [(k, h) for k, h in anchors
                   if k in PROVIDER_FIELDS and is_streaming_url(h)]
        if not anchors:
            continue
        # language: text before the first bracketed link
        lang = re.split(r"\s*[\u2013-]\s*\[", txt, maxsplit=1)[0].strip(" []\u2013-")
        mlang = LANG_TAIL_RE.search(lang)
        if mlang:
            lang = mlang.group(1).strip()      # one-liner: '... Boy Hindi'
            cur_title = re.sub(r"^(?:[\u2013\s-]\s*)?" + re.escape(mlang.group(1))
                               + r"\s*$", "", cur_title).strip(" \u2013-")
        else:
            lang = re.sub(r"^\s*(?:Episode|Ep)\.?\s*\d+\b.*$", "", lang, flags=re.I)
            lang = lang.split("\u2013")[0].split("-")[0].strip() or "Default"
        if re.match(r"(?i)^\s*(?:watch|stream|dl|mega|hubcloud|media\s*fire|pentagon|penta)", lang):
            lang = cur_lang
        bucket = {}
        for kind, h in anchors:
            if kind in PROVIDER_FIELDS:
                bucket.setdefault(kind, h)
        if cur_ep is None:
            m2 = S_E_RE.search(txt)
            if m2:
                cur_ep = int(m2.group(2))
                if season is None:
                    season = int(m2.group(1))
            else:
                m3 = MAYBE_EP_RE.search(txt)
                if m3:
                    cur_ep = int(m3.group(1))
            if cur_ep is None:
                cur_ep = 1                  # single-episode page (movie)
        out.append({
            "show": title,
            "hub_url": hub,
            "season": season,
            "episode": cur_ep,
            "ep_title": cur_title,
            "lang": lang,
            "dub": cur_dub,
            "mq": bucket.get("mq"),
            "hc": bucket.get("hc"),
            "dlb": bucket.get("dlb"),
            "mg": bucket.get("mg"),
            "mf": bucket.get("mf"),
            "pg": bucket.get("pg"),
        })
    # Hubs that keep their episode links on the site's store ("Linker") pages:
    # Some WordPress layouts put the first language row (commonly Hindi) in a
    # nested div immediately after the episode heading, while the remaining
    # language rows are p elements. The main loop intentionally skips such
    # containers, so recover only direct-anchor language divs here.
    existing = {(r.get("episode"), (r.get("lang") or "").lower(),
                 r.get("mq"), r.get("hc"), r.get("dlb"), r.get("mg"),
                 r.get("mf"), r.get("pg")) for r in out}
    for block in content.find_all("div"):
        anchors = [(_stream_kind(a.get_text(" ", strip=True), a["href"]), a["href"])
                   for a in block.find_all("a", href=True, recursive=False)]
        anchors = [(k, h) for k, h in anchors
                   if k in PROVIDER_FIELDS and is_streaming_url(h)]
        if not anchors:
            continue
        direct_spans = block.find_all("span", recursive=False)
        lang = direct_spans[0].get_text(" ", strip=True) if direct_spans else ""
        lang = re.sub(r"\s+", " ", lang).strip(" []–-:")
        if not lang or not re.fullmatch(
                r"(?i)(hindi|english|tamil|telugu|malayalam|bengali|"
                r"kannada|marathi|punjabi|japanese|dual(?:\s+audio)?|"
                r"multi(?:\s+audio)?)", lang):
            continue
        previous = block.find_all_previous(["p", "li", "h1", "h2", "h3", "h4", "h5", "h6"])
        ep = None
        ep_title = ""
        for prev in previous:
            m = EP_HEAD_RE.match(prev.get_text(" ", strip=True))
            if m:
                ep = int(m.group(1))
                ep_title = (m.group("title") or "").strip(" –-:")
                break
        if ep is None:
            continue
        bucket = {}
        for kind, href in anchors:
            bucket.setdefault(kind, href)
        row = {"show": title, "hub_url": hub, "season": season,
               "episode": ep, "ep_title": ep_title, "lang": lang,
               "dub": cur_dub, "mq": bucket.get("mq"),
               "hc": bucket.get("hc"), "dlb": bucket.get("dlb"),
               "mg": bucket.get("mg"), "mf": bucket.get("mf"),
               "pg": bucket.get("pg")}
        key = (ep, lang.lower(), row["mq"], row["hc"], row["dlb"],
               row["mg"], row["mf"], row["pg"])
        if key not in existing:
            out.append(row)
            existing.add(key)

    # Hubs that keep their episode links on the site's store ("Linker") pages:
    # follow them so the show is indexed instead of parsing to zero rows.
    if fetch is not None:
        out.extend(store_rows(content, hub, title, season, fetch, probe=probe))
    return out


def strong(u):
    p = urlparse(u)
    return unquote(p.path).lower().rstrip("/")


def main():
    hubs = {}
    if HUB_CRAWL.exists():
        with HUB_CRAWL.open(encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                hub = json.loads(line)
                if hub.get("url"):
                    hubs[strong(hub["url"])] = hub
    elif HUB_INDEX.exists():
        with HUB_INDEX.open(encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                row = json.loads(line)
                url = row.get("hub_url")
                if url:
                    hubs.setdefault(strong(url), {
                        "url": url,
                        "title": row.get("show", ""),
                        "info": {},
                    })

    todo = [(key, h) for key, h in hubs.items() if key not in done]
    total_rows = 0
    t0 = time.time()
    BATCH = 200
    with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for b0 in range(0, len(todo), BATCH):
            batch = todo[b0:b0 + BATCH]
            futs = {ex.submit(fetch, h["url"]): (key, h) for key, h in batch}
            for i, fut in enumerate(cf.as_completed(futs)):
                key, h = futs[fut]
                html = fut.result()
                futs[fut] = None            # drop reference
                with lock:
                    done.add(key)
                if html is None:
                    continue
                season_hint = None
                info = h.get("info") or {}
                if info.get("season"):
                    m = re.search(r"\d+", info["season"])
                    if m:
                        season_hint = int(m.group())
                elif SEASON_RE.search(h.get("title", "")):
                    season_hint = int(SEASON_RE.search(h["title"]).group(1))
                rows = parse_html(html, h["url"], h.get("title", ""),
                                  season_hint, fetch=fetch)
                del html
                with lock:
                    with open(OUT, "a", encoding="utf-8") as f:
                        for r in rows:
                            f.write(json.dumps(r, ensure_ascii=False) + "\n")
                    total_rows += len(rows)
            with lock:
                DONE.write_text(json.dumps(sorted(done)))
            el = time.time() - t0
            print(f"[parse] {len(done)}/{len(hubs)} pages  ep-rows={total_rows}  "
                  f"rate={len(done)/el:.1f}/s", flush=True)
    print(f"[done] pages={len(done)} ep-rows={total_rows}", flush=True)


if __name__ == "__main__":
    main()
