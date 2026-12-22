"""Canonical and legacy RareAnimes hostnames used by the addon and crawlers."""
import os
from urllib.parse import urlparse


# The site migrated from the .mov/.fans/.buzz/.com mirrors to .foo. Keep the
# older hosts recognized so URLs already persisted in JSONL data still work.
CANONICAL_SITE_HOST = (
    os.environ.get("RARE_SITE_HOST", "www.rareanimes.foo").strip().lower()
    or "www.rareanimes.foo"
)
SITE_ROOT = f"https://{CANONICAL_SITE_HOST.rstrip('/')}"

_SITE_DOMAINS = (
    "rareanimes.foo",
    "rareanimes.fans",
    "rareanimes.buzz",
    "rareanimes.mov",
    "rareanimes.com",
)
SITE_HOST_ALIASES = frozenset(
    host
    for domain in _SITE_DOMAINS
    for host in (domain, f"www.{domain}")
) | frozenset({
    CANONICAL_SITE_HOST,
    CANONICAL_SITE_HOST.removeprefix("www."),
    f"www.{CANONICAL_SITE_HOST.removeprefix('www.')}",
})


def is_rare_site_host(host):
    """Whether a hostname is the current site or one of its known old mirrors."""
    return (host or "").strip().lower().rstrip(".") in SITE_HOST_ALIASES


def canonical_site_url(url):
    """Rewrite persisted RareAnimes URLs to the currently configured host."""
    try:
        parsed = urlparse(url)
        if parsed.hostname and is_rare_site_host(parsed.hostname):
            return parsed._replace(netloc=CANONICAL_SITE_HOST).geturl()
    except (TypeError, ValueError):
        pass
    return url
