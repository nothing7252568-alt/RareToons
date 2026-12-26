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
    def setUp(self):
        pentagon_stream.clear_cache()

    def tearDown(self):
        pentagon_stream.clear_cache()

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
                "pixeldrain": {"data": {"ok": True, "url": html_url}},
                "pentagon": {"data": {"ok": True, "url": good}},
                "gofile": {"data": {"ok": True, "url": good}},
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
        self.assertEqual(session.posted, ["pixeldrain", "pentagon"])
        self.assertNotIn("telegram", session.posted)
        self.assertNotIn("vikingfile", session.posted)

    def test_resolve_prefers_pixeldrain_when_it_works(self):
        good = "https://m.example/file.mkv"
        session = _Session(
            server_replies={
                "pixeldrain": {"data": {"ok": True, "url": good}},
                "pentagon": {"data": {"ok": True, "url": good}},
                "gofile": {"data": {"ok": True, "url": good}},
            },
            probe_replies={
                good: {"status_code": 206,
                       "headers": {"Content-Type": "video/mp4"}},
            })
        with patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, _ = pentagon_stream._resolve_job(PENTA_URL, time.time() + 20)
        self.assertEqual(url, good)
        self.assertEqual(session.posted, ["pixeldrain"])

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
        self.assertEqual(streams[0]["behaviorHints"]["notWebReady"], False)
        ranked = addon._stream_rank(streams[0])
        mq_rank = addon._stream_rank({"name": "Hindi – [WatchMultQuality]"})
        hc_rank = addon._stream_rank({"name": "Hindi – [HubCloud]"})
        dlb_rank = addon._stream_rank({"name": "Hindi – [DLBeta]"})
        mg_rank = addon._stream_rank({"name": "Hindi – [Mega]"})
        self.assertGreater(ranked, mq_rank)
        self.assertGreater(ranked, hc_rank)
        self.assertLess(ranked, dlb_rank)
        self.assertLess(ranked, mg_rank)

    def test_rate_limit_retries_same_server_before_fallback(self):
        good = "https://m.example/rate-healed.mkv"

        class FlakySession(_Session):
            def __init__(self):
                super().__init__(
                    server_replies={},
                    probe_replies={good: {
                        "status_code": 206,
                        "headers": {"Content-Type": "video/mp4"},
                    }})
                self.hits = 0

            def post(self, url, json=None, headers=None, timeout=None):
                srv = (json or {}).get("srv")
                self.posted.append(srv)
                self.hits += 1
                if self.hits == 1:
                    return _Resp(status_code=429, data={
                        "ok": False,
                        "error": "Too many download requests. Please wait "
                                 "a few seconds.",
                    })
                return _Resp(data={"ok": True, "url": good})

        session = FlakySession()
        with patch.object(pentagon_stream, "MIN_API_INTERVAL", 0), \
             patch.object(pentagon_stream, "RATE_LIMIT_WAIT", 0), \
             patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, _ = pentagon_stream._resolve_job(
                PENTA_URL, time.time() + 20)
        self.assertEqual(url, good)
        self.assertEqual(session.posted, ["pixeldrain", "pixeldrain"])

    def test_server_500_falls_back_without_retrying_it(self):
        good = "https://p1.example/fallback.mkv"
        session = _Session(
            server_replies={
                "pixeldrain": {"status": 500},
                "pentagon": {"data": {"ok": True, "url": good}},
            },
            probe_replies={
                good: {"status_code": 206,
                       "headers": {"Content-Type": "video/mp4"}},
            })
        with patch.object(pentagon_stream, "MIN_API_INTERVAL", 0), \
             patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, _ = pentagon_stream._resolve_job(
                PENTA_URL, time.time() + 20)
        self.assertEqual(url, good)
        self.assertEqual(session.posted, ["pixeldrain", "pentagon"])

    def test_failed_server_is_skipped_during_cooldown(self):
        first_good = "https://p1.example/first.mkv"
        second_good = "https://p2.example/second.mkv"
        first = _Session(
            server_replies={
                "pixeldrain": {"status": 500},
                "pentagon": {"data": {"ok": True, "url": first_good}},
            },
            probe_replies={
                first_good: {"status_code": 206,
                             "headers": {"Content-Type": "video/mp4"}},
            })
        second = _Session(
            server_replies={
                "pixeldrain": {"data": {"ok": True, "url": "https://m.example/x.mkv"}},
                "pentagon": {"data": {"ok": True, "url": second_good}},
                "gofile": {"data": {"ok": True, "url": second_good}},
            },
            probe_replies={
                second_good: {"status_code": 206,
                              "headers": {"Content-Type": "video/mp4"}},
            })
        other_url = "https://animetoonhindi.com/pentagon/?url=pentaOTHER123"
        with patch.object(pentagon_stream, "MIN_API_INTERVAL", 0), \
             patch.object(pentagon_stream, "SERVER_COOLDOWN", 60.0), \
             patch.object(pentagon_stream.requests, "Session",
                          side_effect=[first, second]):
            url1, _ = pentagon_stream._resolve_job(
                PENTA_URL, time.time() + 20)
            url2, _ = pentagon_stream._resolve_job(
                other_url, time.time() + 20)
        self.assertEqual(url1, first_good)
        self.assertEqual(url2, second_good)
        self.assertEqual(first.posted, ["pixeldrain", "pentagon"])
        self.assertEqual(second.posted, ["pentagon"])

    def test_pixeldrain_page_redirect_rewrites_to_api_file(self):
        wrapper = "https://rt.example/pixeltoken"
        page = "https://pixeldrain.com/u/abc123"
        api = "https://pixeldrain.com/api/file/abc123?download"
        session = _Session(
            server_replies={
                "pixeldrain": {"data": {"ok": True, "url": wrapper}},
                "pentagon": {"status": 500},
            },
            probe_replies={
                wrapper: {"status_code": 302,
                          "headers": {"Location": page}},
                api: {"status_code": 206,
                      "headers": {"Content-Type": "video/x-matroska"}},
            })
        with patch.object(pentagon_stream, "MIN_API_INTERVAL", 0), \
             patch.object(pentagon_stream.requests, "Session",
                          return_value=session):
            url, filename = pentagon_stream._resolve_job(
                PENTA_URL, time.time() + 20)
        self.assertEqual(url, api)
        self.assertEqual(filename, "Test Episode.mkv")
        self.assertEqual(session.posted, ["pixeldrain"])

    def test_go_pg_heals_dead_link_and_redirects_fresh_one(self):
        fresh = "https://animetoonhindi.com/pentagon/?url=pentaFRESH123"

        class Handler:
            def __init__(self):
                self.status = None
                self.sent = {}

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

            def _send(self, obj, code=200):
                self.status = code

        h = Handler()
        with patch.object(addon, "_live_alias", side_effect=lambda x: x), \
             patch.object(addon.pentagon_stream, "resolve",
                          side_effect=[("", ""),
                                       ("https://cdn.example/new.mkv",
                                        "new.mkv")]), \
             patch.object(addon.pentagon_stream, "serve",
                          return_value=False), \
             patch.object(addon, "_heal_zipper_bounded",
                          return_value=fresh) as heal:
            addon.serve_pentagon_go(h, PENTA_URL)
        self.assertEqual(h.status, 302)
        self.assertEqual(h.sent["Location"],
                         "https://cdn.example/new.mkv")
        heal.assert_called_once()

        h2 = Handler()
        with patch.object(addon, "_live_alias", side_effect=lambda x: x), \
             patch.object(addon.pentagon_stream, "resolve",
                          return_value=("", "")), \
             patch.object(addon.pentagon_stream, "serve",
                          return_value=False), \
             patch.object(addon, "_heal_zipper_bounded",
                          return_value=None):
            addon.serve_pentagon_go(h2, PENTA_URL)
        self.assertEqual(h2.status, 502)

    def test_pg_range_requests_redirect_to_direct_url_not_proxy(self):
        class Handler:
            def __init__(self):
                self.headers = {"Range": "bytes=1000-2000"}
                self.status = None
                self.sent = {}

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

            def _send(self, obj, code=200):
                self.status = code

        h = Handler()
        with patch.object(addon, "_live_alias", side_effect=lambda x: x), \
             patch.object(addon.pentagon_stream, "resolve",
                          return_value=("https://cdn.example/file.mkv",
                                        "file.mkv")), \
             patch.object(addon.pentagon_stream, "serve") as proxy:
            addon.serve_pentagon_go(h, PENTA_URL)
        self.assertEqual(h.status, 302)
        self.assertEqual(h.sent["Location"],
                         "https://cdn.example/file.mkv")
        proxy.assert_not_called()

    def test_live_link_healing_covers_pg_and_auto_refresh_keeps_pg(self):
        from live_links import LiveLinks
        import refresh_index

        old = PENTA_URL
        fresh = "https://animetoonhindi.com/pentagon/?url=pentaNEWCODE"
        old_row = {"show": "Test Show", "hub_url":
                   "https://www.rareanimes.foo/test-show/", "season": 1,
                   "episode": 1, "ep_title": "Pilot", "lang": "Hindi",
                   "dub": "", "pg": old}
        fresh_row = dict(old_row, pg=fresh)
        live = LiveLinks(
            fetch_html=lambda url: "<html></html>",
            parse_rows=lambda *a: [fresh_row],
            identity_of=addon._live_identity)
        live.register([old_row], [old_row])
        self.assertEqual(live.refresh(old), fresh)

        self.assertIn("pg", parse_hubs.PROVIDER_FIELDS)
        self.assertEqual(refresh_index.PARSER_VERSION,
                         parse_hubs.PARSER_VERSION)
        kept = refresh_index.retained_index_rows(
            [fresh_row], set(), [])
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0]["pg"], fresh)

    def test_multi_audio_cards_use_addon_proxy_routes(self):
        row = {
            "show": "Test Show", "show_key": "test show", "season": 1,
            "episode": 2, "ep_title": "Untouched CR (Multi Audio)",
            "lang": "Multi Audio", "dub": "",
            "mq": None,
            "hc": "https://animetoonhindi.com/zipper/?url=multi-hc",
            "dlb": "https://animetoonhindi.com/zipper/?url=multi-dlb",
            "mg": None, "mf": None, "pg": PENTA_URL,
        }
        with patch.object(addon.hc_stream, "prefetch"), \
             patch.object(addon.hc_stream, "start_direct"):
            streams = addon.resolve_one(
                row, "https://addon.example", time.time() + 10)
        hc = next(s for s in streams if "[HubCloud]" in s["name"])
        dlb = next(s for s in streams if "[DLBeta]" in s["name"])
        pg = next(s for s in streams if "[Pentagon]" in s["name"])
        self.assertTrue(hc["url"].startswith("https://addon.example/hc/"))
        self.assertTrue(dlb["url"].startswith("https://addon.example/dlb/"))
        self.assertTrue(pg["url"].startswith("https://addon.example/pg/"))
        self.assertNotIn("/go/", pg["url"])
        self.assertFalse(pg["behaviorHints"]["notWebReady"])

    def test_serve_resumes_after_upstream_drops(self):
        import io

        class Handler:
            def __init__(self):
                self.headers = {"Range": "bytes=0-9"}
                self.status = None
                self.sent = {}
                self.wfile = io.BytesIO()
                self._is_head = False

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

        class DropResp:
            status_code = 206
            headers = {"Content-Type": "video/mp4",
                       "Content-Range": "bytes 0-9/100",
                       "Content-Length": "10"}

            def iter_content(self, size):
                yield b"01234"
                raise ConnectionError("upstream reset")

            def close(self):
                pass

        class NextResp:
            status_code = 206
            headers = {"Content-Type": "video/mp4",
                       "Content-Range": "bytes 5-9/100",
                       "Content-Length": "5"}

            def iter_content(self, size):
                yield b"56789"

            def close(self):
                pass

        calls = []

        def fake_get(url, headers):
            calls.append(headers.get("Range"))
            return DropResp() if len(calls) == 1 else NextResp()

        h = Handler()
        with patch.object(pentagon_stream, "resolve",
                          return_value=("https://cdn.example/f.mkv",
                                        "f.mkv")), \
             patch.object(pentagon_stream, "_stream_get",
                          side_effect=fake_get):
            self.assertTrue(pentagon_stream.serve(h, PENTA_URL))
        self.assertEqual(h.wfile.getvalue(), b"0123456789")
        self.assertEqual(calls, ["bytes=0-9", "bytes=5-9"])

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
