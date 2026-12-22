import unittest

from parse_hubs import parse_store_html


class MultiAudioRowTests(unittest.TestCase):
    def test_store_label_language_is_not_default(self):
        html = """
        <html><head><title>Example Linker</title></head><body>
        <div class="entry-content">
          <a href="https://animetoonhindi.com/zipper/?url=abc">Untouched CR (Multi Audio) E01</a>
          <a href="https://animetoonhindi.com/zipper/?url=def">Episode 01 Hindi</a>
        </div>
        </body></html>
        """
        rows = parse_store_html(
            html, "https://store.animetoonhindi.com/archives/1",
            "Example Season 1", 1, kind="mq",
        )
        self.assertEqual({row["lang"] for row in rows}, {"Multi Audio", "Default"})
        self.assertTrue(all("wn" not in row for row in rows))
        self.assertTrue(all(row["mq"] for row in rows))

    def test_hubcloud_store_page_is_indexed_as_hc(self):
        html = """
        <html><head><title>Example Season 1 HubCloud Linker</title></head><body>
        <div class="entry-content">
          <a href="https://animetoonhindi.com/zipper/?url=hc1">Episode 01 Hindi</a>
        </div>
        </body></html>
        """
        rows = parse_store_html(
            html, "https://animetoonhindi.com/archives/3",
            "Example Season 1", 1, kind="hc",
        )
        self.assertEqual(len(rows), 1)
        self.assertIn("hc1", rows[0]["hc"])
        self.assertIsNone(rows[0]["mq"])

    def test_watchnow_store_pages_are_not_indexed(self):
        html = """
        <html><head><title>WatchNow Linker</title></head><body>
        <div class="entry-content">
          <a href="https://animetoonhindi.com/zipper/?url=abc">Episode 01 Hindi</a>
        </div>
        </body></html>
        """
        rows = parse_store_html(
            html, "https://store.animetoonhindi.com/archives/2",
            "Example Season 1", 1, kind="wn",
        )
        self.assertEqual(rows, [])


if __name__ == "__main__":
    unittest.main()
