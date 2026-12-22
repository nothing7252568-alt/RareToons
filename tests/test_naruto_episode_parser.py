import unittest

import parse_hubs
import refresh_index


class NarutoEpisodeParserTests(unittest.TestCase):
    def test_nested_first_language_block_is_recovered(self):
        html = '''
        <div class="entry-content">
          <p>Episode 05 – Orochimaru’s Test Subject</p>
          <div>
            <div><span>Hindi</span> – [
              <a href="https://animetoonhindi.com/zipper/?url=mq5">WatchMultiQuality</a>
              <a href="https://animetoonhindi.com/zipper/?url=wn5">WatchNow</a>
            ]</div>
            <div></div>
            <div><p>Tamil – [ <a href="https://animetoonhindi.com/zipper/?url=t5">WatchNow</a> ]</p></div>
          </div>
        </div>
        '''
        rows = parse_hubs.parse_html(
            html, "https://www.rareanimes.foo/naruto-s16", "Naruto", 16)
        hindi = [r for r in rows if r["episode"] == 5 and r["lang"] == "Hindi"]
        self.assertEqual(len(hindi), 1)
        self.assertEqual(hindi[0]["mq"], "https://animetoonhindi.com/zipper/?url=mq5")
        self.assertNotIn("wn", hindi[0])
        # The Tamil row carried only a WatchNow link: it is not indexed.
        self.assertEqual([r for r in rows if r["lang"] == "Tamil"], [])

    def test_parenthesized_global_episode_number_does_not_collapse_season(self):
        html = '''
        <div class="entry-content">
          <p>Episode 01 (373) – Team 7 Assemble!</p>
          <p>Hindi – [<a href="https://animetoonhindi.com/zipper/?url=one">WatchMultiQuality</a>]</p>
          <p>Episode 02 (374) – The Akatsuki Strikes</p>
          <p>Hindi – [<a href="https://animetoonhindi.com/zipper/?url=two">WatchMultiQuality</a>]</p>
        </div>
        '''
        rows = parse_hubs.parse_html(
            html,
            "https://www.rareanimes.foo/naruto-shippuden-season-18/",
            "Naruto Shippuden Season 18",
            18,
        )
        playable = [row for row in rows if row.get("mq")]
        self.assertEqual({row["episode"] for row in playable}, {1, 2})
        self.assertEqual(
            {row["ep_title"] for row in playable},
            {"Team 7 Assemble!", "The Akatsuki Strikes"},
        )

    def test_current_animetoonhindi_zipper_host_is_indexed(self):
        mq = "https://animetoonhindi.com/zipper/?url=multi-quality-token"
        wn = "https://animetoonhindi.com/zipper/?url=watch-now-token"
        html = f'''
        <div class="entry-content">
          <h3>Episode 01 – Somber News</h3>
          <p>Hindi Uncut – [<a href="{mq}">WatchMultiQuality</a>]
             [<a href="{wn}">WatchNow</a>]</p>
        </div>
        '''
        rows = parse_hubs.parse_html(
            html, "https://www.rareanimes.foo/naruto-shippuden-season-09/",
            "Naruto Shippuden", 9)

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["episode"], 1)
        self.assertTrue(rows[0]["lang"].lower().startswith("hindi"))
        self.assertEqual(rows[0]["mq"], mq)
        self.assertNotIn("wn", rows[0])
        self.assertNotEqual(rows[0]["mq"], wn)
        self.assertFalse(parse_hubs.is_streaming_url(
            "https://codedew.com/zipper/?url=legacy"
        ))
        self.assertFalse(parse_hubs.is_streaming_url(
            "https://evil.example/zipper/?url=not-a-provider"
        ))
        self.assertFalse(parse_hubs.is_streaming_url(
            "https://evil.animetoonhindi.com/zipper/?url=not-a-provider"
        ))

    def test_current_archive_linker_pages_are_followed(self):
        archive = "https://animetoonhindi.com/archives/13238"
        html = f'''
        <div class="entry-content">
          <p><a href="https://animetoonhindi.com/zipper/?url=e1">Naruto S01E01</a></p>
          <p><a href="https://animetoonhindi.com/zipper/?url=e2">Naruto S01E02</a></p>
          <p><a href="https://animetoonhindi.com/zipper/?url=e3">Naruto S01E03</a></p>
        </div>
        '''
        hub = '''<div class="entry-content">
          <h3>Episode 1-3</h3>
          <p><a href="https://animetoonhindi.com/archives/13238">WatchMultiQuality</a></p>
        </div>'''

        def fetch(url):
            return html if url == archive else None

        rows = parse_hubs.parse_html(
            hub,
            "https://www.rareanimes.foo/naruto-season-1-hindi-dubbed-episodes-download-hd/",
            "Naruto Season 1 Hindi Dubbed Episodes Download HD",
            1,
            fetch=fetch,
        )
        self.assertEqual({row["episode"] for row in rows}, {1, 2, 3})
        self.assertTrue(parse_hubs.is_store_url(archive))
        self.assertFalse(parse_hubs.is_store_url(
            "https://animetoonhindi.com/category/anime/"
        ))

    def test_recent_wordpress_hub_is_requeued_when_parser_version_changes(self):
        url = (
            "https://www.rareanimes.foo/"
            "naruto-shippuden-season-18-episodes-hindi-dubbed-download-hd/"
        )
        modified = "2026-11-16T16:09:15"
        key = refresh_index.strong(url)
        old_hub = {
            "url": url,
            "parser_version": parse_hubs.PARSER_VERSION - 1,
            "wp_modified_gmt": modified,
        }
        wp_posts = {
            key: {"url": url, "modified_gmt": modified},
        }
        targets = refresh_index.select_targets(
            {url}, [], wp_posts, [old_hub],
            baseline_modified_gmt="2026-11-17 00:00:00 UTC",
        )
        self.assertIn(url, targets)

    def test_stale_hubs_outside_wordpress_scan_are_requeued(self):
        url = "https://www.rareanimes.foo/older-series-season-1/"
        old_hub = {"url": url, "parser_version": parse_hubs.PARSER_VERSION - 1}
        targets = refresh_index.select_targets(
            set(), [], {}, [old_hub],
        )
        self.assertIn(url, targets)

    def test_legacy_hindi_season_path_queues_the_canonical_root_permalink(self):
        legacy = (
            "https://www.rareanimes.foo/hindi/"
            "farming-life-in-another-world-season-2-hindi-dubbed-episodes/"
        )
        canonical = (
            "https://www.rareanimes.foo/"
            "farming-life-in-another-world-season-2-hindi-dubbed-episodes/"
        )
        old_hubs = [
            {"url": legacy, "parser_version": parse_hubs.PARSER_VERSION},
            {
                "url": legacy.replace("/hindi/", "/").replace(
                    "rareanimes.foo", "rareanimes.mov"
                ),
                "parser_version": parse_hubs.PARSER_VERSION,
            },
        ]

        targets = refresh_index.select_targets(set(), [], {}, old_hubs)

        self.assertEqual(targets, [canonical])

    def test_legacy_host_root_permalink_forces_reindex_with_same_path_key(self):
        legacy_host = (
            "https://www.rareanimes.mov/"
            "farming-life-in-another-world-season-2-hindi-dubbed-episodes/"
        )
        canonical = legacy_host.replace("rareanimes.mov", "rareanimes.foo")
        old_hub = {
            "url": legacy_host,
            "parser_version": parse_hubs.PARSER_VERSION,
        }

        targets = refresh_index.select_targets(set(), [], {}, [old_hub])

        self.assertEqual(targets, [canonical])

    def test_redirect_final_url_and_page_title_preserve_the_correct_season(self):
        legacy = (
            "https://www.rareanimes.foo/hindi/"
            "farming-life-in-another-world-season-2-hindi-dubbed-episodes/"
        )
        canonical = (
            "https://www.rareanimes.foo/"
            "farming-life-in-another-world-season-2-hindi-dubbed-episodes/"
        )
        html = '''
        <html><head><title>Farming Life in Another World Season 2 - Rare Toons India</title></head>
        <body><div class="entry-content">
          <p>Episode 01 – Promise</p>
          <p>Hindi – [<a href="https://animetoonhindi.com/zipper/?url=s2e1">WatchMultiQuality</a>]
             [<a href="https://animetoonhindi.com/zipper/?url=s2e1-wn">WatchNow</a>]</p>
        </div></body></html>
        '''

        rec = refresh_index.parse_fetched_hub(legacy, html, canonical)
        season_match = parse_hubs.SEASON_RE.search(rec["title"])
        season_hint = int(season_match.group(1)) if season_match else None
        rows = parse_hubs.parse_html(
            html, rec["url"], rec["title"], season_hint
        )

        self.assertEqual(rec["url"], canonical)
        self.assertEqual({row["season"] for row in rows}, {2})
        self.assertEqual({row["hub_url"] for row in rows}, {canonical})
        self.assertEqual(
            {row["mq"] for row in rows},
            {"https://animetoonhindi.com/zipper/?url=s2e1"},
        )
        self.assertTrue(all("wn" not in row for row in rows))


if __name__ == "__main__":
    unittest.main()
