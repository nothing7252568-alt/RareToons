"""Heal dead stream links by re-reading the episode's page on the website.

The provider zipper links (current ``animetoonhindi.com`` or legacy
``codedew.com``) stored in ``episodes_index.jsonl`` are re-issued by the site,
so an index that is even a few days old can contain links whose player answers
"No file found". Instead
of playing such a link (or sending the viewer to the browser player), the
addon asks this module for a replacement:

1. find which episode/language/dub the dead link belongs to,
2. fetch that show's hub page from the website (freshest page first),
3. parse it with the normal hub parser and pick the SAME episode/language,
4. remember ``dead link -> fresh link`` so every later listing, playback and
   restart uses the working one immediately.

Everything network- or parser-related is injected, so the logic is testable
offline.  Hub pages are cached briefly, so one page fetch heals every episode
of that page (and a failing site is not hammered).
"""
import re
import threading
import time

from hub_dedupe import hub_rank

_UNCUT_RE = re.compile(r"\s*uncut\s*$", re.I)


def _no_uncut(lang):
    return _UNCUT_RE.sub("", str(lang or "")).strip().lower()


class LiveLinks:
    def __init__(self, fetch_html, parse_rows, identity_of, *,
                 hub_ttl=600, fail_ttl=300, alias_ttl=6 * 3600, max_hubs=3,
                 clock=time.time, log=None):
        self._fetch_html = fetch_html      # url -> html text | None
        self._parse_rows = parse_rows      # (html, hub, show, season) -> rows
        self._identity_of = identity_of    # row -> (group, season, ep, lang, dub)
        self.hub_ttl, self.fail_ttl = hub_ttl, fail_ttl
        self.alias_ttl, self.max_hubs = alias_ttl, max_hubs
        self._clock = clock
        self._log = log or (lambda *a: None)
        self._lock = threading.Lock()
        self._by_zipper = {}      # zipper -> [meta]
        self._hubs = {}           # (group, season) -> [hub urls, freshest first]
        self._aliases = {}        # dead zipper -> (fresh zipper, expiry)
        self._failed = {}         # dead zipper -> retry-after time
        self._hub_cache = {}      # hub url -> (expiry, rows)
        self._hub_locks = {}
        self.stats = {"healed": 0, "unhealed": 0, "hub_fetches": 0}

    # ------------------------------------------------------------ index
    def register(self, all_rows, kept_rows):
        """Learn which episode every stored link belongs to.

        ``all_rows`` is the index BEFORE stale-copy pruning (so even links
        the pruning dropped, e.g. one cached in a player, can be healed);
        ``kept_rows`` decides which hub pages are the freshest to ask.
        """
        by_zipper = {}
        for r in all_rows:
            ident = self._identity_of(r)
            for field in ("mq", "hc", "dlb", "mg", "mf", "pg"):
                z = r.get(field)
                if z:
                    by_zipper.setdefault(z, []).append({
                        "field": field, "id": ident,
                        "show": r.get("show", ""),
                        "title": (r.get("ep_title") or "").strip().lower(),
                        "hub": r.get("hub_url") or ""})
        hubs = {}
        for r in kept_rows:
            url = r.get("hub_url") or ""
            if not url:
                continue
            ident = self._identity_of(r)
            hubs.setdefault((ident[0], ident[1]), set()).add(url)
        ranked = {k: sorted(v, key=lambda u: (-hub_rank(u), u))
                  for k, v in hubs.items()}
        with self._lock:
            self._by_zipper, self._hubs = by_zipper, ranked

    # ---------------------------------------------------------- aliases
    def alias(self, zipper):
        """Working replacement for ``zipper`` when one is known (no I/O)."""
        if not zipper:
            return zipper
        with self._lock:
            hit = self._aliases.get(zipper)
        if hit and hit[1] > self._clock():
            return hit[0]
        return zipper

    def dump(self):
        now = self._clock()
        with self._lock:
            return {k: [v[0], v[1]] for k, v in self._aliases.items()
                    if v[1] > now}

    def load(self, data):
        now = self._clock()
        with self._lock:
            for k, v in (data or {}).items():
                try:
                    if v[1] > now and k and v[0]:
                        self._aliases[k] = (v[0], float(v[1]))
                except (TypeError, IndexError, ValueError):
                    continue

    def expire_all(self):
        """Drop cached hub pages, healed aliases and failure marks so the next
        lookup re-reads the website (called by the periodic auto-refresh)."""
        with self._lock:
            self._hub_cache.clear()
            self._aliases.clear()
            self._failed.clear()

    # ---------------------------------------------------------- healing
    def refresh(self, zipper):
        """Fetch the current link for the episode ``zipper`` belongs to.

        Returns the fresh link (also remembered as an alias) or None when the
        site offers nothing newer / the link is unknown / the site is down.
        """
        if not zipper:
            return None
        now = self._clock()
        with self._lock:
            hit = self._aliases.get(zipper)
            if hit and hit[1] > now:
                return hit[0]
            if self._failed.get(zipper, 0) > now:
                return None
            metas = list(self._by_zipper.get(zipper) or ())
        for meta in metas:
            fresh = self._find_fresh(meta, zipper)
            if fresh:
                with self._lock:
                    self._aliases[zipper] = (fresh, self._clock() + self.alias_ttl)
                    self._failed.pop(zipper, None)
                    self.stats["healed"] += 1
                self._log(f"[live-link] healed {zipper[-24:]} -> {fresh[-24:]}")
                return fresh
        with self._lock:
            self._failed[zipper] = self._clock() + self.fail_ttl
            self.stats["unhealed"] += 1
            if len(self._failed) > 5000:
                for k in [k for k, t in self._failed.items() if t < now]:
                    self._failed.pop(k, None)
        return None

    def _find_fresh(self, meta, stale):
        group, season = meta["id"][0], meta["id"][1]
        with self._lock:
            hubs = list(self._hubs.get((group, season)) or ())
        if meta["hub"] and meta["hub"] not in hubs:
            hubs.append(meta["hub"])
        for hub in hubs[: self.max_hubs]:
            rows = self._hub_rows(hub, meta)
            fresh = self._match(rows, meta, stale)
            if fresh:
                return fresh
        return None

    def _hub_rows(self, hub, meta):
        with self._lock:
            hit = self._hub_cache.get(hub)
            if hit and hit[0] > self._clock():
                return hit[1]
            lock = self._hub_locks.setdefault(hub, threading.Lock())
        with lock:                       # one fetch per hub, however many callers
            with self._lock:
                hit = self._hub_cache.get(hub)
                if hit and hit[0] > self._clock():
                    return hit[1]
            rows, ttl = [], self.fail_ttl
            try:
                self.stats["hub_fetches"] += 1
                html = self._fetch_html(hub)
                if html:
                    rows = list(self._parse_rows(
                        html, hub, meta["show"], meta["id"][1]) or [])
                    ttl = self.hub_ttl if rows else self.fail_ttl
            except Exception as exc:     # never break playback
                self._log(f"[live-link] hub fetch failed {hub}: {exc}")
            with self._lock:
                self._hub_cache[hub] = (self._clock() + ttl, rows)
                if len(self._hub_cache) > 200:
                    for k in [k for k, v in self._hub_cache.items()
                              if v[0] < self._clock()]:
                        self._hub_cache.pop(k, None)
            return rows

    def _match(self, rows, meta, stale):
        group, season, episode, lang, dub = meta["id"]
        pool = []
        for r in rows:
            g, s, e, lg, d = self._identity_of(r)
            if g != group or e != episode:
                continue
            if season is not None and s is not None and s != season:
                continue
            if dub and d != dub:
                continue
            pool.append((lg, r))
        if not pool:
            return None
        # exact language first, then ignoring the Uncut/cut distinction
        for same in (lambda lg: lg == lang,
                     lambda lg: _no_uncut(lg) == _no_uncut(lang)):
            tier = [r for lg, r in pool if same(lg)]
            if not tier:
                continue
            for field in (meta["field"],):
                values = [(r, r.get(field)) for r in tier if r.get(field)]
                if not values:
                    continue
                if any(v == stale for _, v in values):
                    return None          # site still lists this very link
                for r, v in values:
                    if meta["title"] and (r.get("ep_title") or "").strip().lower() \
                            == meta["title"]:
                        return v
                return values[0][1]
        return None
