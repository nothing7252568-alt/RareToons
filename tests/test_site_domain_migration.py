import unittest

import crawler
import refresh_index
from site_config import (
    CANONICAL_SITE_HOST,
    SITE_ROOT,
    SITE_HOST_ALIASES,
    canonical_site_url,
)


class SiteDomainMigrationTests(unittest.TestCase):
    def test_foo_is_the_default_canonical_domain(self):
        self.assertEqual(CANONICAL_SITE_HOST, "www.rareanimes.foo")
        self.assertIn("www.rareanimes.foo", SITE_HOST_ALIASES)

    def test_old_persisted_hub_urls_are_rewritten(self):
        old_url = (
            "https://www.rareanimes.mov/new-series-season-1/"
            "?ref=homepage#episode-1"
        )
        self.assertEqual(
            canonical_site_url(old_url),
            f"{SITE_ROOT}/new-series-season-1/?ref=homepage#episode-1",
        )
        self.assertEqual(crawler.rewrite_host(old_url), canonical_site_url(old_url))

    def test_crawler_discovers_foo_links_and_legacy_links(self):
        html = (
            "<a href='https://www.rareanimes.foo/new-post-season-1/'>new</a>"
            '<a href="https://www.rareanimes.mov/old-post-season-1/">old</a>'
            '<a href="https://example.org/not-ours/">external</a>'
        )
        self.assertEqual(
            crawler.internal_links(html),
            {
                f"{SITE_ROOT}/new-post-season-1/",
                f"{SITE_ROOT}/old-post-season-1/",
            },
        )

    def test_crawler_discovers_only_current_stream_host(self):
        hub_html = '''
        <div class="entry-content">
          <a href="https://animetoonhindi.com/zipper/?url=current">WatchMultiQuality E01</a>
          <a href="https://codedew.com/zipper/?url=legacy">WatchMultiQuality E02</a>
          <a href="https://evil.example/zipper/?url=reject">WatchMultiQuality E03</a>
          <a href="https://animetoonhindi.com/zipper/?url=watchnow">WatchNow E04</a>
        </div>
        '''
        hub = crawler.parse_hub_page(
            "https://www.rareanimes.foo/example-season-1/", hub_html)
        self.assertEqual(
            {item["url"] for item in hub["streams"]},
            {
                "https://animetoonhindi.com/zipper/?url=current",
            },
        )

        store_html = '''
        <a href="https://animetoonhindi.com/zipper/?url=current">Episode 01</a>
        <a href="https://codedew.com/zipper/?url=legacy">Episode 02</a>
        <a href="https://evil.example/zipper/?url=reject">Episode 03</a>
        <a href="https://animetoonhindi.com/zipper/?url=watchnow">WatchNow Episode 04</a>
        '''
        _, rows = crawler.parse_store_page(
            "https://store.animetoonhindi.com/archives/1", store_html)
        self.assertEqual(
            {item["stream"] for item in rows},
            {
                "https://animetoonhindi.com/zipper/?url=current",
            },
        )

    def test_refresh_accepts_new_and_legacy_post_hosts(self):
        self.assertTrue(
            refresh_index.is_root_level_post_url(
                "https://www.rareanimes.foo/new-series-season-1/"
            )
        )
        self.assertTrue(
            refresh_index.is_root_level_post_url(
                "https://www.rareanimes.mov/old-series-season-1/"
            )
        )
        self.assertFalse(
            refresh_index.is_root_level_post_url(
                "https://example.org/not-a-site-post/"
            )
        )

    def test_poster_refresh_accepts_foo_featured_images(self):
        post = {
            "title": {"rendered": "Example Anime"},
            "_embedded": {
                "wp:featuredmedia": [{
                    "source_url": (
                        "https://www.rareanimes.foo/wp-content/uploads/2026/11/"
                        "example-poster.jpg"
                    )
                }]
            },
        }
        self.assertEqual(
            refresh_index._poster_from_post(post),
            (
                "Example Anime",
                "https://www.rareanimes.foo/wp-content/uploads/2026/11/"
                "example-poster.jpg",
            ),
        )

    def test_non_site_poster_hosts_remain_rejected(self):
        post = {
            "title": {"rendered": "Example Anime"},
            "_embedded": {
                "wp:featuredmedia": [{
                    "source_url": "https://images.example.org/wp-content/uploads/poster.jpg"
                }]
            },
        }
        self.assertIsNone(refresh_index._poster_from_post(post))


if __name__ == "__main__":
    unittest.main()
