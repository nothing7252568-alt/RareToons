import json
import time
import unittest
from unittest.mock import patch

import addon
import parse_hubs
import pentagon_stream


PENTA_URL = "https://animetoonhindi.com/pentagon/?url=pentaaiB424vNKd"


class _Resp:
    def __init__(self, status_code=200, text="", data=None, headers=None):
        self.status_code = status_code
        self.text = text
        self._data = data
        self.headers = headers or {}

    def json(self):
        if self._data is None:
            raise ValueError("no json")
        return self._data

    def close(self):
        pass


class _Session:
    """Fake session that serves the config page and scripted server replies."""

    def __init__(self, server_replies, probe_replies):
        self.server_replies = server_replies
        self.probe_replies = probe_replies
        self.posted = []
        self.headers = {}

    def get(self, url, **kwargs):
        if "/pentagon/?" in url:
            cfg = {
                "code": "pentaaiB424vNKd",
                "title": "Test Episode.mkv",
                "ts": 1,
                "tok": "tok",
                "endpoint": "/pentagon/download.php",
            }
            return _Resp(text="<script>window.PENTAGON_DL = "
                              + json.dumps(cfg) + ";</script>")
        return _Resp(**self.probe_replies.get(url, {"status_code": 404}))

    def post(self, url, json=None, headers=None, timeout=None):
        srv = (json or {}).get("srv")
        self.posted.append(srv)
        reply = self.server_replies.get(srv, {})
        if "status" in reply:
            return _Resp(status_code=reply["status"], text="404")
        return _Resp(data=reply.get("data", {}))

    def close(self):
        pass


class PentagonStreamTests(unittest.TestCase):
    def test_url_validation_and_token_roundtrip(self):
        self.assertTrue(pentagon_stream.is_pentagon_url(PENTA_URL))
        self.assertFalse(pentagon_stream.is_pentagon_url(
            "https://evil.example/pentagon/?url=x"))
        self.assertFalse(pentagon_stream.is_pentagon_url(
            "https://animetoonhindi.com/zipper/?url=x"))
        self.assertFalse(pentagon_stream.is_pentagon_url(
            "https://animetoonhindi.com/pentagon/"))
        tok = pentagon_stream.encode_token(PENTA_URL)
        self.assertEqual(pentagon_stream.decode_token(tok), PENTA_URL)
        self.assertEqual(pentagon_stream.decode_token("bad-token"), "")

    def test_parser_extracts_pentagon_and_skips_zip_penta(self):
        html = (
            '<div class="entry-content">'
            '<p>Episode 01 - Test Hindi '
            '<a href="https://animetoonhindi.com/zipper/?url=mq1">'
            'WatchMultQuality</a> '
            '<a href="https://animetoonhindi.com/pentagon/?url=penta1">'
            'Pentagon</a></p>'
            '<p>Naruto S18 EP 1-11 ZIP File</p>'
            '<h4><a href="https://animetoonhindi.com/pentagon/?url=zip1">'
            'ZIP - PENTA</a></h4>'
            '</div>')
        rows = parse_hubs.parse_html(
            html, "https://www.rareanimes.foo/test/", "Test Show", 1)
        self.assertEqual(len(rows), 1)
        self.assertIn("penta1", rows[0]["pg"])
        self.assertEqual(parse_hubs.classify_label("Pentagon"), "pg")
        self.assertEqual(parse_hubs.store_kind("Pentagon"), "pg")
        self.assertEqual(parse_hubs.store_kind("ZIP - PENTA"), "download")

    def test_resolve_uses_only_four_servers_and_falls_back_in_order(self):
        good = "https://p1.example/file.mkv"
        html_url = "https://p2.example/file.mkv"
        session = _Session(
            server_replies={
                "gofile": {"status": 404},
                "pixeldrain": {"data": {"ok": True, "url": html_url}},
                "pentagon": {"data": {"ok": True, "url": good}},
                "buzzheavier": {"data": {"ok": True, "url": good}},
            },
            probe_replies={
                html_url: {"status_code": 200,
                           "headers": {"Content-Type": "text/html"}},
                good: {"status_code": 206,
                       "headers": {"Content-Type": "video/mp4"}},
            })
        with patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, filename = pentagon_stream._resolve_job(
                PENTA_URL, time.time() + 20)
        self.assertEqual(url, good)
        self.assertEqual(filename, "Test Episode.mkv")
        self.assertEqual(session.posted,
                         ["gofile", "pixeldrain", "pentagon"])
        self.assertNotIn("telegram", session.posted)
        self.assertNotIn("vikingfile", session.posted)

    def test_resolve_prefers_magnum_when_it_works(self):
        good = "https://m.example/file.mkv"
        session = _Session(
            server_replies={
                "gofile": {"data": {"ok": True, "url": good}},
                "pixeldrain": {"data": {"ok": True, "url": good}},
            },
            probe_replies={
                good: {"status_code": 206,
                       "headers": {"Content-Type": "video/mp4"}},
            })
        with patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, _ = pentagon_stream._resolve_job(PENTA_URL, time.time() + 20)
        self.assertEqual(url, good)
        self.assertEqual(session.posted, ["gofile"])

    def test_addon_emits_pentagon_card(self):
        row = {
            "show": "Test Show", "show_key": "test show", "season": 1,
            "episode": 1, "ep_title": "Pilot", "lang": "Hindi", "dub": "",
            "mq": None, "hc": None, "dlb": None, "mg": None, "mf": None,
            "pg": PENTA_URL,
        }
        streams = addon.resolve_one(
            row, "https://addon.example", time.time() + 10)
        self.assertEqual(len(streams), 1)
        self.assertIn("[Pentagon]", streams[0]["name"])
        self.assertTrue(streams[0]["url"].startswith(
            "https://addon.example/go/pg/"))
        self.assertEqual(streams[0]["behaviorHints"]["notWebReady"], True)
        ranked = addon._stream_rank(streams[0])
        mq_rank = addon._stream_rank({"name": "Hindi – [WatchMultQuality]"})
        hc_rank = addon._stream_rank({"name": "Hindi – [HubCloud]"})
        dlb_rank = addon._stream_rank({"name": "Hindi – [DLBeta]"})
        mg_rank = addon._stream_rank({"name": "Hindi – [Mega]"})
        self.assertGreater(ranked, mq_rank)
        self.assertGreater(ranked, hc_rank)
        self.assertLess(ranked, dlb_rank)
        self.assertLess(ranked, mg_rank)

    def test_serve_proxies_range_with_cors(self):
        class Handler:
            def __init__(self):
                self.headers = {"Range": "bytes=0-1023"}
                self.status = None
                self.sent = {}
                self.wfile = self
                self._is_head = False
                self.body = bytearray()

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

            def write(self, data):
                self.body.extend(data)

        class Upstream:
            status_code = 206
            headers = {
                "Content-Type": "video/mp4",
                "Content-Length": "1024",
                "Content-Range": "bytes 0-1023/100000",
            }

            def iter_content(self, size):
                yield b"x" * 1024

            def close(self):
                pass

        h = Handler()
        with patch.object(pentagon_stream, "resolve",
                          return_value=("https://cdn.example/f.mkv",
                                        "Test Episode.mkv")), \
             patch.object(pentagon_stream, "_stream_get",
                          return_value=Upstream()):
            self.assertTrue(pentagon_stream.serve(h, PENTA_URL))
        self.assertEqual(h.status, 206)
        self.assertEqual(h.sent["Content-Type"], "video/mp4")
        self.assertEqual(h.sent["Content-Range"], "bytes 0-1023/100000")
        self.assertEqual(h.sent["Access-Control-Allow-Origin"], "*")
        self.assertEqual(len(h.body), 1024)


if __name__ == "__main__":
    unittest.main()
