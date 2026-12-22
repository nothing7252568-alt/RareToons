"""Prefer the freshest copy of a hub page when the same episode is indexed twice.

Why this exists
---------------
The same WordPress post can reach ``episodes_index.jsonl`` under several URLs:

* canonical root-level permalink   ``/black-clover-season-01-...``   (newest)
* legacy ``/hindi/`` permalink     ``/hindi/black-clover-season-01-...``
* comment-pagination / reply copies  ``.../comment-page-3/?replytocom=1234``

The provider zipper links (current ``animetoonhindi.com`` or legacy
``codedew.com``) on those copies are re-issued by the site and differ between
crawls. Once the site moved a hub to
its root-level URL, the old copies kept their (now stale) links in the index,
and because the runtime keeps the *first* row per episode/language, a stale
link ended up as the primary ``/hls/<token>.m3u8`` stream (playback error).

This module is dependency-free so both ``addon.py`` (runtime) and
``refresh_index.py`` (crawler) can share it.
"""
import re
from functools import lru_cache
from urllib.parse import unquote, urlparse

RANK_UNKNOWN = 0    # bare ?p=<id> style URLs without a post slug
RANK_ALIAS = 1      # comment-page / ?replytocom copies of a post
RANK_LEGACY = 2     # /hindi/<slug>/ permalinks (original crawl)
RANK_CANONICAL = 3  # /<slug>/ root-level permalinks (current site layout)

_COMMENT_PAGE_RE = re.compile(r"/comment-page-\d+", re.I)
_LANG_SUFFIX_RE = re.compile(r"\s*(uncut|censored)\s*$", re.I)


@lru_cache(maxsize=65536)
def _path(url):
    return unquote(urlparse((url or "").split("#")[0]).path).lower()


def is_alias_url(url):
    """True for comment-pagination / reply-to-comment copies of a post."""
    url = url or ""
    return "replytocom" in url.lower() or bool(_COMMENT_PAGE_RE.search(_path(url)))


_WORD_RE = re.compile(r"[^\W_]+", re.U)


@lru_cache(maxsize=65536)
def hub_slug(url):
    """Post slug shared by every copy of the same hub ('' when unknown).

    Works on full URLs as well as on bare lowercase paths. Punctuation (and
    percent-encoded brackets such as the Japanese corner brackets) is ignored,
    because the site re-issued some posts with a cleaned-up slug.
    """
    path = _COMMENT_PAGE_RE.sub("", _path(url)).rstrip("/")
    last = path.rsplit("/", 1)[-1] if path else ""
    if last.startswith("?") or last.startswith("index.php"):
        return ""
    return "-".join(_WORD_RE.findall(last))


@lru_cache(maxsize=65536)
def hub_rank(url):
    """Freshness rank of a hub URL (higher wins)."""
    if not hub_slug(url):
        return RANK_UNKNOWN
    if is_alias_url(url):
        return RANK_ALIAS
    segments = [s for s in _path(url).split("/") if s]
    return RANK_CANONICAL if len(segments) == 1 else RANK_LEGACY


@lru_cache(maxsize=65536)
def hub_identity(url):
    """Distinct copy identifier: aliases are told apart by full URL."""
    if is_alias_url(url):
        return (url or "").split("#")[0].lower()
    return _COMMENT_PAGE_RE.sub("", _path(url)).rstrip("/")


def _season(row):
    try:
        return int(row["season"]) if row.get("season") is not None else None
    except (TypeError, ValueError):
        return None


def _dub(row):
    return str(row.get("dub") or "").strip().lower()


def _row_key(row, group_of=None, lang_of=None):
    """(show, season, episode, language) - the dub is handled separately."""
    group = group_of(row) if group_of else hub_slug(row.get("hub_url"))
    if not group:
        return None
    raw = lang_of(row) if lang_of else row.get("lang")
    lang = _LANG_SUFFIX_RE.sub("", str(raw or "").strip()).lower()
    return (group, _season(row), row.get("episode"), lang)


def prune_superseded_rows(rows, group_of=None, lang_of=None):
    """Drop rows whose (show, season, episode, language) is also present on a
    fresher copy of the same hub.

    ``group_of(row)`` names the show a row belongs to (``addon.show_key`` in
    the runtime); by default the hub's post slug is used. ``lang_of(row)``
    returns the language label the way the caller displays it, so rows the
    caller treats as different languages are never compared.

    * A higher-ranked hub always wins: root-level > ``/hindi/`` > comment /
      reply copies > slug-less ``?p=<id>`` URLs.
    * Copies of the SAME post at equal rank (comment-page 2 vs 15): the one
      appearing LAST in the file wins (refreshes are appended).
    * Two DIFFERENT posts of equal rank are never dropped against each other -
      that is a genuine ambiguity left to variant election.
    * Dubs: older rows from a lower-ranked hub are dropped when the winning
      hub lists the same dub, or when the old row carries no dub label (the
      old crawl did not record dubs) and the winning hub lists any. A dub
      that only the older hub offers is kept.
    * All rows of the winning copy are kept, so in-page duplicates
      (re-uploaded blocks / numbering variants) still reach election.
    * Episodes that exist only on an older copy are always kept.
    """
    rows = list(rows)
    keys = [_row_key(r, group_of, lang_of) for r in rows]
    best = {}   # key -> (rank, position, identity, slug)
    for pos, (row, key) in enumerate(zip(rows, keys)):
        if key is None:
            continue
        url = row.get("hub_url")
        cand = (hub_rank(url), pos, hub_identity(url), hub_slug(url))
        cur = best.get(key)
        if cur is None or (cand[0], cand[1]) > (cur[0], cur[1]):
            best[key] = cand
    winner_dubs = {}
    for row, key in zip(rows, keys):
        if key is not None and hub_identity(row.get("hub_url")) == best[key][2]:
            winner_dubs.setdefault(key, set()).add(_dub(row))
    kept = []
    for row, key in zip(rows, keys):
        if key is not None:
            url = row.get("hub_url")
            rank, _, identity, slug = best[key]
            mine = hub_rank(url)
            if mine < rank:
                dub = _dub(row)
                if dub == "" or dub in winner_dubs[key]:
                    continue
            elif (mine == rank and hub_identity(url) != identity
                    and hub_slug(url) == slug):
                continue
        kept.append(row)
    return kept
