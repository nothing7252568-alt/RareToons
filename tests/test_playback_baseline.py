import base64
import io
import json
import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

_OLD_PORT = os.environ.get("PORT")
os.environ["PORT"] = "8000"
import time

import requests

import addon
import hc_stream
import mega_stream
import mq_stream
import parse_hubs
import refresh_index
if _OLD_PORT is None:
    os.environ.pop("PORT", None)
else:
    os.environ["PORT"] = _OLD_PORT


class PlaybackBaselineTests(unittest.TestCase):
    def test_watchnow_streams_are_removed_not_disabled(self):
        for removed in (
            "NATIVE_PROXY_STREAMS", "WATCHNOW_FAST_DIRECT",
            "WATCHNOW_WARM_PROXY", "_playable", "_do_resolve",
            "_resolve_provider_zipper", "_extract_video_from_html",
            "playback_candidates", "prefetch", "_server_hints",
        ):
            self.assertFalse(hasattr(addon, removed), removed)
        self.assertEqual(parse_hubs.classify_label("WatchNow"), "dl")
        self.assertEqual(parse_hubs.store_kind("WatchNow"), "download")
        self.assertEqual(parse_hubs.classify_label("HubCloud"), "hc")
        self.assertEqual(parse_hubs.store_kind("HubCloud"), "hc")

    def test_listing_budget_matches_baseline(self):
        self.assertEqual(addon.LIST_BUDGET, 2.0)

    def test_missing_farming_life_season_never_falls_through_to_re_zero(self):
        farming_key = addon.show_key("Farming Life in Another World")
        re_zero_key = "re zero starting life another world"
        re_zero_row = {
            "show": re_zero_key, "season": 2, "episode": 1,
            "lang": "Hindi", "mq": "https://example.test/re-zero-s2e1",
        }
        ranked = [
            (0.94, re_zero_key, True),
            (1.00, farming_key, False),
        ]
        with patch.object(addon, "SHOWS", {farming_key}), \
             patch.object(addon, "SERIES", {
                 (farming_key, 1): [],
                 (re_zero_key, 2): [re_zero_row],
             }), \
             patch.object(addon, "FALLBACK", {}), \
             patch.object(addon, "_rank_candidates", return_value=ranked):
            rows = addon.gather_episodes(
                "Farming Life in Another World", season=2, episode=1
            )

        self.assertEqual(rows, [])

    def test_missing_movie_does_not_fall_through_to_similar_movie(self):
        available = addon.show_key("Doraemon Stand By Me")
        with patch.object(addon, "MOVIE_DISPLAY", {
                available: "Doraemon Stand By Me",
            }), \
             patch.object(addon, "MOVIES", {
                 available: [{
                     "episode": 1, "lang": "Hindi", "mq": "movie-stream",
                 }],
             }), \
             patch.object(addon, "SERIES", {}), \
             patch.object(addon, "SHOWS", {available}):
            rows = addon.gather_movies("Doraemon Stand By Me 3")

        self.assertEqual(rows, [])

    def test_stream_candidate_matching_rejects_unrelated_fuzzy_series(self):
        available = addon.show_key("Re:Zero Starting Life in Another World")
        with patch.object(addon, "SHOW_DISPLAY", {
                available: "Re:Zero Starting Life in Another World",
            }), \
             patch.object(addon, "SERIES", {
                 (available, 1): [{
                     "episode": 1, "lang": "Hindi", "mq": "re-zero-stream",
                 }],
             }), \
             patch.object(addon, "MOVIES", {}), \
             patch.object(addon, "SHOWS", {available}), \
             patch.object(addon, "FALLBACK", {}):
            rows = addon.gather_episodes(
                "Farming Life in Another World", season=1, episode=1
            )

        self.assertEqual(rows, [])

    def test_cinemeta_base_title_resolves_tokyo_revengers_subbed_seasons(self):
        title = "Tokyo Revengers"
        base_key = addon.show_key(title)
        self.assertEqual(
            addon.show_key("Tokyo Revengers Season 3 Episodes Hindi Subbed Download HD"),
            base_key,
        )
        with patch.object(addon, "cinemeta_meta", return_value={"name": title}):
            self.assertEqual(
                addon.resolve_name_from_stream_base("tt1234567", None, "series"),
                title,
            )
        self.assertEqual(
            {season for (key, season) in addon.SERIES if key == base_key},
            {1, 2, 3, 4},
        )

        with patch.object(addon, "prefetch_next_episodes"):
            # Newly discovered dubbed hub rows add FanDub streams alongside
            # the subbed HubCloud/MultiQuality rows.
            for season, expected_count in ((2, 26), (3, 26), (4, 20)):
                with self.subTest(season=season):
                    self.assertEqual(
                        len(addon.SERIES.get((base_key, season), [])),
                        expected_count,
                    )
                    rows = addon.gather_episodes(title, season, 1)
                    self.assertGreaterEqual(len(rows), 1)
                    self.assertTrue(all(r["season"] == season for r in rows))
                    if season in (2, 3, 4):
                        self.assertTrue(any(r.get("hc") for r in rows))

    def test_naruto_shippuden_subbed_has_own_catalog_card(self):
        result = addon.handle_catalog_request(
            "series", "raretoons_series", "Naruto Shippuden", "", None)
        names = [m["name"] for m in result["metas"]]
        self.assertIn(
            "Naruto Shippuden Episodes Hindi Subbed Download FHD", names)
        card = [m for m in result["metas"] if m["name"] ==
                "Naruto Shippuden Episodes Hindi Subbed Download FHD"][0]
        self.assertEqual(
            card["id"], "raretoons:naruto_shippuden_subbed__season_1")
        meta = addon.handle_meta_request("series", card["id"], None)
        self.assertEqual(len(meta.get("videos", [])), 500)
        rows = addon.gather_episodes("naruto shippuden subbed", 1, 500)
        self.assertTrue(rows and rows[0].get("hc"))

    def test_full_run_pages_have_own_catalog_cards(self):
        cases = (
            ("Black Clover", "Black Clover Episodes Hindi Subbed Download FHD",
             "raretoons:black_clover_subbed__season_1", 182),
            ("Kochikame", "Kochikame Hindi Dubbed Episodes Download HD",
             "raretoons:kochikame_complete__season_1", 37),
        )
        for query, name, card_id, count in cases:
            with self.subTest(name=name):
                result = addon.handle_catalog_request(
                    "series", "raretoons_series", query, "", None)
                names = [m["name"] for m in result["metas"]]
                self.assertIn(name, names)
                card = [m for m in result["metas"] if m["name"] == name][0]
                self.assertEqual(card["id"], card_id)
                meta = addon.handle_meta_request("series", card["id"], None)
                self.assertEqual(len(meta.get("videos", [])), count)

    def test_black_clover_subbed_and_kochikame_streams_resolve(self):
        rows = addon.gather_episodes("black clover subbed", 0, 171)
        self.assertTrue(rows and rows[0].get("hc"))
        rows = addon.gather_episodes("black clover subbed", 0, 1)
        self.assertTrue(rows and rows[0].get("mq"))
        rows = addon.gather_episodes("kochikame complete", 0, 188)
        self.assertTrue(rows and rows[0].get("mq"))

    def test_farming_life_season2_is_present_with_poster_and_videos(self):
        key = addon.show_key("Farming Life in Another World")
        self.assertEqual(len(addon.SERIES.get((key, 2), [])), 12)

        cards = addon._series_catalog("Farming Life in Another World", 0)["metas"]
        card = next(
            item for item in cards
            if item["id"] == "raretoons:farming_life_another_world__season_2"
        )
        self.assertIn("season_2", card["id"])
        self.assertIn("Season 2", card["name"])
        self.assertTrue(card.get("poster"))

        rows = addon.gather_episodes("Farming Life in Another World", 2, 1)
        self.assertTrue(rows)
        self.assertEqual({row.get("season") for row in rows}, {2})
        self.assertTrue(all(
            "farming-life-in-another-world-season-2" in row.get("hub_url", "")
            for row in rows
        ))

        with patch.object(addon, "_tmdb_image_match", return_value=None), \
             patch.object(addon, "tmdb_media_logo", return_value=None):
            meta = addon.build_full_meta(
                key, "Farming Life in Another World", "series",
                "raretoons:farming_life_another_world__season_2",
                use_network=False, season_filter=2,
            )
        self.assertEqual(len(meta["videos"]), 12)
        self.assertTrue(meta.get("poster"))

    def test_multiquality_prefetch_ignores_watchnow_rows(self):
        warmed = []
        rows = [
            {"mq": "multiquality-1"},
            {"mq": "multiquality-2"},
            {"wn": "watchnow-1"},
        ]
        with patch.object(addon, "prefetch_hls",
                          side_effect=lambda z: warmed.append(z)), \
             patch.object(addon, "resolve_one", return_value=[]), \
             patch.object(addon, "_prefetch_hls_for_streams"):
            addon.build_streams(rows, "https://addon.example", 9999999999)

        self.assertEqual(warmed, ["multiquality-1", "multiquality-2"])

    def test_watchnow_only_row_produces_no_streams(self):
        zipper = "https://animetoonhindi.com/zipper/?url=watch-only"
        row = {"wn": zipper, "mq": None, "lang": "Hindi", "episode": 1,
               "season": 1, "show": "Test Show"}
        streams = addon.resolve_one(row, "https://addon.example", 9999999999)
        self.assertEqual(streams, [])

    def test_multiquality_row_emits_hls_card_without_watchnow(self):
        zipper = "https://animetoonhindi.com/zipper/?url=mq-only"
        row = {"mq": zipper, "lang": "Hindi", "episode": 1,
               "season": 1, "show": "Test Show"}
        with patch.object(addon.mq_stream, "prefetch"):
            streams = addon.resolve_one(row, "https://addon.example", 9999999999)

        self.assertEqual(len(streams), 1)
        self.assertTrue(streams[0]["url"].startswith("https://addon.example/mq/"))
        self.assertIn("[WatchMultQuality]", streams[0]["name"])
        self.assertNotIn("WatchNow", streams[0]["name"])

    def test_loading_index_drops_watchnow_fields(self):
        row = {"episode": 1, "lang": "Hindi", "mq": "mq-link",
               "hc": "hc-link", "wn": "wn-link", "dub": ""}
        merged = addon._merge_rows([row])
        self.assertNotIn("wn", merged[0])
        self.assertEqual(merged[0]["mq"], "mq-link")
        self.assertEqual(merged[0]["hc"], "hc-link")

    def test_parser_collects_hubcloud_and_keeps_mq(self):
        html = (
            '<div class="entry-content"><p>Episode 01 - Test '
            '<a href="https://animetoonhindi.com/zipper/?url=mq1">'
            '[WatchMultQuality]</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=hc1">HubCloud</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=wn1">WatchNow</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=zip1">ZIP - PIXEL</a>'
            '</p></div>')
        rows = parse_hubs.parse_html(
            html, "https://www.rareanimes.foo/test/", "Test Show", 1)
        self.assertEqual(len(rows), 1)
        self.assertIn("mq1", rows[0]["mq"])
        self.assertIn("hc1", rows[0]["hc"])
        self.assertNotIn("wn", rows[0])

    def test_multiquality_and_hubcloud_cards_order_and_naming(self):
        mq_zip = "https://animetoonhindi.com/zipper/?url=mq-only"
        hc_zip = "https://animetoonhindi.com/zipper/?url=hc-only"
        row = {
            "show": "Test Show", "show_key": "test show", "season": 1,
            "episode": 1, "ep_title": "Pilot", "lang": "Hindi",
            "dub": "", "mq": mq_zip, "hc": hc_zip,
        }
        with patch.object(addon.mq_stream, "prefetch"), \
             patch.object(addon.hc_stream, "prefetch"), \
             patch.object(addon.hc_stream, "start_direct"), \
             patch.object(addon.hc_stream, "resolve_direct",
                         return_value=("https://cdn.example/hubcloud.mkv",
                                       "S01E01.mkv")):
            streams = addon.resolve_one(
                row, "https://addon.example", time.time() + 10)
        self.assertEqual(len(streams), 2)
        ranked = sorted(streams, key=addon._stream_rank)
        self.assertIn("[WatchMultQuality]", ranked[0]["name"])
        self.assertTrue(ranked[0]["url"].startswith("https://addon.example/mq/"))
        self.assertIn("[HubCloud]", ranked[1]["name"])
        self.assertEqual(ranked[1]["url"], "https://cdn.example/hubcloud.mkv")
        self.assertTrue(ranked[1]["behaviorHints"]["notWebReady"])
        self.assertTrue(ranked[1]["behaviorHints"]["isBingeable"])
        self.assertEqual(ranked[1]["behaviorHints"]["filename"],
                         "S01E01.mkv")
        self.assertNotIn("WatchNow", ranked[1]["name"])

    def test_hubcloud_only_row_emits_hubcloud_card(self):
        hc_zip = "https://animetoonhindi.com/zipper/?url=hc-only"
        row = {
            "show": "Test Show", "show_key": "test show", "season": 1,
            "episode": 1, "ep_title": "Pilot", "lang": "Hindi",
            "dub": "", "mq": None, "hc": hc_zip,
        }
        with patch.object(addon.hc_stream, "prefetch"), \
             patch.object(addon.hc_stream, "start_direct"), \
             patch.object(addon.hc_stream, "resolve_direct",
                         return_value=("https://cdn.example/hubcloud.mkv",
                                       "hubcloud.mkv")):
            streams = addon.resolve_one(
                row, "https://addon.example", time.time() + 10)
        self.assertEqual(len(streams), 1)
        self.assertIn("[HubCloud]", streams[0]["name"])
        self.assertEqual(streams[0]["url"], "https://cdn.example/hubcloud.mkv")
        self.assertEqual(streams[0]["behaviorHints"]["notWebReady"], True)

    def test_go_route_redirects_to_fresh_direct_url(self):
        class FakeHandler:
            def __init__(self):
                self.status = None
                self.sent = {}

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

        h = FakeHandler()
        zipper = "https://animetoonhindi.com/zipper/?url=hc-go"
        with patch.object(addon.hc_stream, "resolve_direct",
                          return_value=("https://cdn.example/fresh.mkv",
                                        "fresh.mkv")) as rd:
            self.assertTrue(addon.serve_direct_go(h, "hc", zipper))
        self.assertEqual(h.status, 302)
        self.assertEqual(h.sent["Location"],
                         "https://cdn.example/fresh.mkv")
        self.assertEqual(h.sent["Cache-Control"], "no-store")
        self.assertEqual(rd.call_args.kwargs["max_age"],
                         addon.DIRECT_URL_MAX_AGE)

    def test_go_route_falls_back_to_proxy_immediately_when_unverified(self):
        zipper = "https://animetoonhindi.com/zipper/?url=mf-reset"
        with patch.object(addon.hc_stream, "resolve_direct",
                          return_value=("", "")), \
             patch.object(addon, "_heal_zipper") as heal, \
             patch.object(addon.hc_stream, "serve", return_value=True) as srv:
            self.assertTrue(addon.serve_direct_go(object(), "mf", zipper))
        srv.assert_called_once()
        self.assertEqual(srv.call_args.args[1], zipper)
        heal.assert_not_called()

    def test_hubcloud_resolver_helpers(self):
        self.assertEqual(
            hc_stream._next_hop(
                '<script>var nextHref = "/zipper/?url=a\\u0026ad_step=2";'
                '</script>'),
            "/zipper/?url=a&ad_step=2")
        hub_page = (
            '<title>Test S01E01 [RareToonsIndia].mkv</title>'
            '<a id="download" href="https://gamerxyt.com/hubcloud.php?'
            'host=hubcloud&amp;id=x">Download</a>')
        self.assertEqual(hc_stream._filename_from_html(hub_page),
                         "Test S01E01 [RareToonsIndia].mkv")
        dl = hc_stream._hubcloud_download_link(hub_page)
        self.assertIn("gamerxyt.com/hubcloud.php", dl)
        self.assertNotIn("&amp;", dl)
        page = (
            '<a href="https://pixeldrain.dev/u/abc123">'
            'Download [PixelServer : 2]</a>'
            '<a href="https://161cc.r2.cloudflarestorage.com/hax/file.mkv?sig=1">'
            'Download [FSL Server]</a>'
            '<a href="https://hubcloud.mov/gpq/token">'
            'Download [Server : 10Gbps]</a>'
            '<a href="https://t.me/hubcloudreport">Download From Telegram</a>')
        cands = hc_stream._media_candidates(page)
        self.assertEqual(cands[0],
                         "https://161cc.r2.cloudflarestorage.com/hax/file.mkv?sig=1")
        self.assertTrue(any("pixeldrain.com/api/file/abc123" in c for c in cands))
        self.assertFalse(any("t.me" in c for c in cands))
        self.assertFalse(any("hubcloud.mov" in c for c in cands))

    def test_hubcloud_token_roundtrip_and_validation(self):
        zipper = "https://animetoonhindi.com/zipper/?url=abc"
        tok = hc_stream.encode_token(zipper)
        self.assertEqual(hc_stream.decode_token(tok), zipper)
        self.assertEqual(hc_stream.decode_token("not-a-valid-zipper"), "")
        self.assertEqual(
            hc_stream.decode_token(hc_stream.encode_token(
                "https://evil.example/zipper/?url=abc")), "")

    def test_hc_prefix_cache_serves_initial_range_instantly(self):
        class FakeHandler:
            def __init__(self, rng):
                self.headers = {"Range": rng} if rng else {}
                self.status = None
                self.sent = {}
                self.wfile = io.BytesIO()

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

        zipper = "https://animetoonhindi.com/zipper/?url=hc-prefix-test"
        hc_stream._prefix_put(zipper, {
            "expires": time.time() + 60,
            "data": b"0123456789",
            "total": 20,
            "ctype": "video/x-matroska",
            "url": "https://cdn.example/file.mkv",
            "filename": "file.mkv",
        })
        try:
            h = FakeHandler("bytes=2-5")
            self.assertTrue(hc_stream._serve_prefix(h, zipper, "bytes=2-5"))
            self.assertEqual(h.status, 206)
            self.assertEqual(h.sent["Content-Range"], "bytes 2-5/20")
            self.assertEqual(h.sent["Content-Length"], "4")
            self.assertEqual(h.wfile.getvalue(), b"2345")

            h2 = FakeHandler("bytes=30-40")
            self.assertTrue(hc_stream._serve_prefix(h2, zipper, "bytes=30-40"))
            self.assertEqual(h2.status, 416)
        finally:
            with hc_stream._prefix_lock:
                hc_stream._prefix_cache.pop(zipper, None)

    def test_hc_resolve_direct_fails_fast_without_refresh_retry(self):
        zipper = "https://animetoonhindi.com/zipper/?url=direct-failfast-test"
        now = time.time()
        with hc_stream._direct_lock:
            hc_stream._direct_cache[zipper] = (
                now + 200, now - 300,
                ("https://cdn.example/old.mkv", "f.mkv"))
            hc_stream._direct_inflight.pop(zipper, None)
        seen = []

        def fake_resolve(z, refresh=False):
            seen.append(refresh)
            return ["https://cdn.example/old.mkv"], "f.mkv"

        try:
            with patch.object(hc_stream, "resolve_candidates",
                              side_effect=fake_resolve), \
                 patch.object(hc_stream, "_probe_direct_url",
                              return_value=False):
                url, _ = hc_stream.resolve_direct(zipper, max_age=60)
            self.assertEqual(url, "")
            self.assertEqual(seen, [False])
        finally:
            with hc_stream._direct_lock:
                hc_stream._direct_cache.pop(zipper, None)
                hc_stream._direct_inflight.pop(zipper, None)
            with hc_stream._lock:
                hc_stream._cache.pop(zipper, None)

    def test_hc_resolve_candidates_swallows_provider_errors(self):
        zipper = "https://animetoonhindi.com/zipper/?url=curl-reset-test"
        with patch.object(hc_stream, "_curl_requests", None), \
             patch.object(requests.Session, "get",
                          side_effect=RuntimeError("connection reset")):
            self.assertEqual(hc_stream._resolve_candidates(zipper), ([], ""))

    def test_hc_serve_resumes_after_upstream_drops(self):
        class FakeHandler:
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

        zipper = "https://animetoonhindi.com/zipper/?url=hc-resume-test"
        h = FakeHandler()
        with patch.object(hc_stream, "resolve_candidates",
                          return_value=(["https://cdn.example/f.mkv"],
                                        "f.mkv")), \
             patch.object(hc_stream, "_hc_stream_get", side_effect=fake_get), \
             patch.object(hc_stream, "_serve_prefix", return_value=False):
            self.assertTrue(hc_stream.serve(h, zipper))
        self.assertEqual(h.wfile.getvalue(), b"0123456789")
        self.assertEqual(calls, ["bytes=0-9", "bytes=5-9"])

    def test_hc_serve_returns_false_instead_of_crashing_on_resolve_error(self):
        class FakeHandler:
            headers = {}
            sent = False

            def send_response(self, code):
                self.sent = True

            def send_header(self, name, value):
                pass

            def end_headers(self):
                pass

            def _send(self, obj, code=200):
                self.sent = True

        zipper = "https://animetoonhindi.com/zipper/?url=serve-error-test"
        h = FakeHandler()
        with patch.object(addon.hc_stream, "resolve_candidates",
                          side_effect=RuntimeError("curl error")):
            self.assertFalse(addon.hc_stream.serve(h, zipper))
        self.assertFalse(h.sent)

    def test_go_route_timeout_keeps_fallback_and_heal_bounded(self):
        zipper = "https://animetoonhindi.com/zipper/?url=bounded-timeout"
        with patch.object(addon.hc_stream, "resolve_direct",
                          return_value=("", "")), \
             patch.object(addon.hc_stream, "serve", return_value=False) as srv:
            start = time.time()
            self.assertFalse(addon.serve_direct_go(
                object(), "dlb", zipper, deadline=time.time() - 0.1))
        self.assertLess(time.time() - start, 2.0)
        srv.assert_not_called()
        with patch.object(addon.hc_stream, "resolve_direct",
                          return_value=("", "")), \
             patch.object(addon.hc_stream, "serve", return_value=True) as srv:
            deadline = time.time() + 1.0
            self.assertTrue(addon.serve_direct_go(
                object(), "dlb", zipper, deadline=deadline))
        self.assertLessEqual(srv.call_args.kwargs["deadline"], deadline)

    def test_hc_prefetch_warms_prefix_and_orders_working_url_first(self):
        zipper = "https://animetoonhindi.com/zipper/?url=hc-prefetch-test"
        good = "https://cdn.example/good.mkv"
        bad = "https://cdn.example/bad.mkv"

        class FakeResp:
            status_code = 206
            headers = {"Content-Type": "video/x-matroska",
                       "Content-Range": "bytes 0-9/20"}

            def iter_content(self, size):
                yield b"0123456789"

            def close(self):
                pass

        with patch.object(hc_stream, "_hc_sessions", []):
            hc_stream._cache[zipper] = (time.time() + 60, [bad, good], "file.mkv")
        try:
            with patch.object(hc_stream, "resolve_candidates",
                              return_value=([good, bad], "file.mkv")), \
                 patch.object(hc_stream, "_hc_stream_get",
                              return_value=FakeResp()):
                hc_stream._prefetch_job(zipper)
            entry = hc_stream._prefix_get(zipper)
            self.assertIsNotNone(entry)
            self.assertEqual(entry["data"], b"0123456789")
            self.assertEqual(entry["total"], 20)
            self.assertEqual(hc_stream._cache[zipper][1][0], good)
        finally:
            hc_stream._cache.pop(zipper, None)
            with hc_stream._prefix_lock:
                hc_stream._prefix_cache.pop(zipper, None)

    def test_hubcloud_download_page_extracts_script_pixel_and_watch_online(self):
        page = (
            '<a href="https://pixeldrain.dev/u/negn6f">'
            'Download [PixelServer : 2]</a>'
            '<a href="https://89849b.r2.cloudflarestorage.com/x/file.mkv">'
            'Download [FSL Server]</a>'
            '<a href="https://play4u.pages.dev/?u='
            'aHR0cHM6Ly9leGFtcGxlLnRlc3QvdmlkZW8ubWt2">Watch Online</a>'
            '<script>var pxl = "https://pixeldrain.dev/u/M4qmqnFx";'
            'document.getElementById("pxl-1").href = pxl;</script>')
        cands = hc_stream._media_candidates(page)
        self.assertTrue(any(
            "pixeldrain.com/api/file/M4qmqnFx" in c for c in cands))
        self.assertFalse(any("negn6f" in c for c in cands))
        self.assertTrue(any(
            c.startswith("https://89849b.r2.cloudflarestorage.com") 
            for c in cands))
        self.assertIn("https://example.test/video.mkv", cands)

    def test_extra_provider_labels_and_inline_parser(self):
        self.assertEqual(parse_hubs.classify_label("DLBeta"), "dlb")
        self.assertEqual(parse_hubs.store_kind("DLBeta"), "dlb")
        self.assertEqual(parse_hubs.classify_label("Mega"), "mg")
        self.assertEqual(parse_hubs.store_kind("Mega"), "mg")
        self.assertEqual(parse_hubs.classify_label("MediaFire"), "mf")
        self.assertEqual(parse_hubs.store_kind("MediaFire"), "mf")
        self.assertEqual(parse_hubs.store_kind("ZIP File"), "download")
        self.assertEqual(parse_hubs.store_kind("StreamBeta"), "download")
        html = (
            '<div class="entry-content"><p>Episode 01 - Test Hindi '
            '<a href="https://animetoonhindi.com/zipper/?url=mq1">'
            '[WatchMultQuality]</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=hc1">HubCloud</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=dlb1">DLBeta</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=mg1">Mega</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=mf1">MediaFire</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=wn1">WatchNow</a> '
            '<a href="https://animetoonhindi.com/zipper/?url=zip1">ZIP File</a>'
            '</p></div>')
        rows = parse_hubs.parse_html(
            html, "https://www.rareanimes.foo/test/", "Test Show", 1)
        self.assertEqual(len(rows), 1)
        self.assertIn("mq1", rows[0]["mq"])
        self.assertIn("hc1", rows[0]["hc"])
        self.assertIn("dlb1", rows[0]["dlb"])
        self.assertIn("mg1", rows[0]["mg"])
        self.assertIn("mf1", rows[0]["mf"])
        self.assertNotIn("wn", rows[0])

    def test_dlbeta_watchbeta_and_mediafire_helpers(self):
        page = (
            '<a onclick="openLink(\'https://pixeldrain.net/u/XKD2F4uS?download\')">'
            'Download</a>')
        cands = hc_stream._media_candidates(page)
        self.assertIn("https://pixeldrain.com/api/file/XKD2F4uS?download",
                      cands)
        mf_page = (
            '<a id="downloadButton" href="https://download123.mediafire.com/'
            'abc/file.mkv">Download</a><div class="filename">Show S01E01.mkv</div>')
        cands, name = hc_stream._resolve_mediafire_page(
            mf_page, "https://www.mediafire.com/file/k/file.mkv/file")
        self.assertEqual(cands, ["https://download123.mediafire.com/abc/file.mkv"])
        self.assertEqual(name, "Show S01E01.mkv")
        blazer = (
            '<form method="post" action="/links/go">'
            '<input name="ad_form_data" value="x"></form>')

        class FakeResp:
            def json(self):
                return {"status": "success",
                        "url": "https://www.mediafire.com/file/abc/x/file"}

        class FakeSession:
            def post(self, url, data=None, headers=None, timeout=None):
                self.headers = headers
                return FakeResp()

        with patch.object(hc_stream.time, "sleep", return_value=None):
            target = hc_stream._resolve_blazer_page(
                FakeSession(), blazer, "https://blazer.raretoonsindia.com/iBOO")
        self.assertIn("mediafire.com", target)

    def test_extra_provider_cards_and_index_merge(self):
        row = {"episode": 1, "lang": "Hindi", "dub": "",
               "mq": "mq-link", "hc": "hc-link", "dlb": "dlb-link",
               "mg": "mg-link", "mf": "mf-link", "wn": "wn-link"}
        merged = addon._merge_rows([row])
        self.assertNotIn("wn", merged[0])
        for f in ("dlb", "mg", "mf"):
            self.assertEqual(merged[0][f], f"{f}-link")
        cards_row = {
            "show": "Test Show", "show_key": "test show", "season": 1,
            "episode": 1, "ep_title": "Pilot", "lang": "Hindi",
            "dub": "",
            "mq": "https://animetoonhindi.com/zipper/?url=mq-only",
            "hc": "https://animetoonhindi.com/zipper/?url=hc-only",
            "dlb": "https://animetoonhindi.com/zipper/?url=dlb-only",
            "mg": "https://animetoonhindi.com/zipper/?url=mg-only",
            "mf": "https://animetoonhindi.com/zipper/?url=mf-only",
        }
        with patch.object(addon.mq_stream, "prefetch"), \
             patch.object(addon.hc_stream, "prefetch"), \
             patch.object(addon.hc_stream, "start_direct"), \
             patch.object(addon.hc_stream, "resolve_direct",
                         side_effect=[("https://cdn.example/hc.mkv", "hc.mkv"),
                                      ("https://cdn.example/dlb.mkv", "dlb.mkv"),
                                      ("https://cdn.example/mf.mkv", "mf.mkv")]), \
             patch.object(addon.mega_stream, "prefetch"):
            streams = addon.resolve_one(
                cards_row, "https://addon.example", time.time() + 10)
        self.assertEqual(len(streams), 5)
        names = [s["name"] for s in streams]
        self.assertTrue(any("[DLBeta]" in n for n in names))
        self.assertTrue(any("[MediaFire]" in n for n in names))
        self.assertTrue(any("[Mega]" in n for n in names))
        by_name = {s["name"].split(" – ")[-1]: s for s in streams}
        self.assertEqual(by_name["[HubCloud]"]["url"],
                         "https://cdn.example/hc.mkv")
        self.assertEqual(by_name["[DLBeta]"]["url"],
                         "https://cdn.example/dlb.mkv")
        self.assertEqual(by_name["[MediaFire]"]["url"],
                         "https://cdn.example/mf.mkv")
        self.assertEqual(by_name["[MediaFire]"]["behaviorHints"]
                         ["filename"], "mf.mkv")
        self.assertTrue(by_name["[HubCloud]"]["behaviorHints"]
                        ["notWebReady"])
        for label in ("[DLBeta]", "[MediaFire]"):
            self.assertEqual(by_name[label]["behaviorHints"]
                             ["notWebReady"], True)
        mega_cards = [s for s in streams if "[Mega]" in s["name"]]
        self.assertTrue(mega_cards[0]["url"].startswith(
            "https://addon.example/mg/"))
        self.assertTrue(mega_cards[0]["behaviorHints"]["isBingeable"])

    def test_mega_link_parse_and_decrypt_serving(self):
        fid, key = mega_stream._parse_mega_link(
            "https://mega.nz/#!ITE20ZoI!cJKMcgpRZHCfmzGkAE718bSrFjGAl4z2ACAvLKI4ZKs")
        self.assertEqual(fid, "ITE20ZoI")
        self.assertTrue(key.startswith("cJKMcgpRZHCf"))
        fid2, key2 = mega_stream._parse_mega_link(
            "https://mega.nz/file/AbCdEfGh#SomeKey_123-456")
        self.assertEqual((fid2, key2), ("AbCdEfGh", "SomeKey_123-456"))

        words = [0x11111111 + i * 0x01020304 for i in range(8)]
        raw_key = b"".join(w.to_bytes(4, "big") for w in words)
        key_b64 = base64.urlsafe_b64encode(raw_key).decode().rstrip("=")
        aes_words = [words[i] ^ words[i + 4] for i in range(4)]
        aes_key = b"".join(w.to_bytes(4, "big") for w in aes_words)
        nonce = b"".join(w.to_bytes(4, "big")
                        for w in [words[4], words[5], 0, 0])
        plain = bytes(range(64))
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        enc = Cipher(algorithms.AES(aes_key), modes.CTR(nonce)).encryptor()
        cipher_text = enc.update(plain) + enc.finalize()
        info = {"file_id": "x", "aes_key": aes_key, "nonce": nonce,
                "size": len(plain), "filename": "x.mkv",
                "ctype": "video/x-matroska", "url": "https://mega.example/dl"}

        class FakeUpstream:
            status_code = 206

            def __init__(self, data):
                self.data = data

            def iter_content(self, n):
                yield self.data

            def close(self):
                pass

        class FakeHandler:
            def __init__(self, rng):
                self.headers = {"Range": rng}
                self.status = None
                self.sent = {}
                self.wfile = io.BytesIO()

            def send_response(self, code):
                self.status = code

            def send_header(self, name, value):
                self.sent[name] = value

            def end_headers(self):
                pass

        captured = {}

        def fake_get(url, headers=None, stream=True, timeout=None):
            captured["range"] = headers.get("Range")
            start, end = [int(x) for x in headers["Range"][6:].split("-")]
            return FakeUpstream(cipher_text[start:end + 1])

        zipper = "https://animetoonhindi.com/zipper/?url=mega-test"
        with patch.object(mega_stream, "resolve_info", return_value=info), \
             patch.object(mega_stream, "_mega_session") as _ms:
            _ms.return_value.get.side_effect = fake_get
            h = FakeHandler("bytes=5-20")
            self.assertTrue(mega_stream.serve(h, zipper))
        self.assertEqual(h.status, 206)
        self.assertEqual(h.sent["Content-Range"], "bytes 5-20/64")
        self.assertEqual(h.sent["Content-Length"], "16")
        self.assertEqual(h.wfile.getvalue(), plain[5:21])
        self.assertEqual(captured["range"], "bytes=5-20")

    def test_watchnow_provider_is_not_displayed_as_a_dub_studio(self):
        studio = addon._source_studio({"provider": "WatchNow"}, "RareToons")
        audio = addon._source_audio({"audio": "Tamil DUB"}, "Hindi")

        self.assertEqual(studio, "RareToons")
        self.assertEqual(audio, "Tamil DUB")
        self.assertEqual(
            addon._simple_server_name(audio, "WatchMultQuality",
                                      studio="RareToons"),
            "Tamil DUB – [WatchMultQuality]",
        )

    def test_dub_cards_sort_by_studio_then_language(self):
        labels = ["Telugu DUB", "Tamil DUB", "CR DUB", "AnimeTimes"]
        names = [
            addon._simple_server_name(
                addon._source_audio({}, label), "WatchMultQuality",
                studio="RareToons"
            )
            for label in labels
        ]

        ranked = sorted(names, key=lambda name: addon._stream_rank({"name": name}))

        self.assertEqual(ranked, [
            "AnimeTimes – [WatchMultQuality]",
            "CR DUB – [WatchMultQuality]",
            "Tamil DUB – [WatchMultQuality]",
            "Telugu DUB – [WatchMultQuality]",
        ])

    def test_named_dub_priority_uses_raw_studio_provider_and_language(self):
        def card(language, studio):
            shown_studio = studio or "RareToons"
            name = addon._simple_server_name(
                language, "WatchMultQuality", studio=shown_studio
            )
            _, description = addon._fmt_card(
                "MULTI", "S01E01", "S01E01", language, name,
                studio=shown_studio,
            )
            return {"name": name, "description": description}

        cards = [
            card("Hindi", "AnimeTimes DUB"),
            card("Tamil", "AnimeTimes"),
            card("Hindi", "Crunchyroll"),
            card("Hindi", "AnimeTimes"),
        ]
        ranked = sorted(cards, key=addon._stream_rank)
        studios = [
            entry["description"].split("Studio: ", 1)[1].split(" | ", 1)[0]
            for entry in ranked
        ]

        self.assertEqual(studios, [
            "AnimeTimes", "AnimeTimes", "AnimeTimes DUB", "Crunchyroll",
        ])
        self.assertTrue(all(
            "[WatchMultQuality]" in entry["name"] for entry in ranked
        ))
        self.assertTrue(all(
            "WatchNow" not in entry["name"] for entry in ranked
        ))

    def test_language_variants_sort_base_then_dub_then_dub_cr(self):
        labels = [
            "Tamil DUB CR", "Hindi DUB", "Tamil", "Hindi DUB CR",
            "Tamil DUB", "Hindi",
        ]
        names = [
            addon._simple_server_name(label, "WatchMultQuality",
                                      studio="RareToons")
            for label in labels
        ]

        ranked = sorted(names, key=lambda name: addon._stream_rank({"name": name}))

        self.assertEqual(ranked, [
            "Hindi – [WatchMultQuality]", "Hindi DUB – [WatchMultQuality]",
            "Hindi DUB CR – [WatchMultQuality]", "Tamil – [WatchMultQuality]",
            "Tamil DUB – [WatchMultQuality]",
            "Tamil DUB CR – [WatchMultQuality]",
        ])

    def test_studio_dubs_stay_above_plain(self):
        def card(language, studio):
            name = addon._simple_server_name(
                language, "WatchMultQuality", studio=studio
            )
            _, description = addon._fmt_card(
                "MULTI", "S01E01", "S01E01", language, name, studio=studio,
            )
            return {"name": name, "description": description}

        cards = [
            card("Tamil", "Muse Dub"),
            card("Hindi", "RareToons"),
        ]
        ranked = sorted(cards, key=addon._stream_rank)

        self.assertEqual([entry["name"] for entry in ranked], [
            "Hindi – [WatchMultQuality]",
            "Muse DUB • Tamil – [WatchMultQuality]",
        ])

    def test_requested_stream_priority_keeps_other_multiquality_streams(self):
        preferred = []
        seen = set()
        for label in addon.PREFERRED_STREAM_LABELS:
            key = " ".join(label.split())
            if key not in seen:
                preferred.append(label)
                seen.add(key)

        cards = []
        for label in reversed(preferred):
            if label.lower().startswith((
                "hindi", "tamil", "telugu",
            )):
                name = f"{label} – [WatchMultQuality]"
                description = ""
            else:
                name = f"{label} • Hindi – [WatchMultQuality]"
                description = f"Studio: {label}"
            cards.append({"name": name, "description": description})
        cards.append({
            "name": "Unlisted – [WatchMultQuality]",
            "description": "Studio: RareToons",
        })

        ranked = sorted(cards, key=addon._stream_rank)

        def displayed_label(entry):
            if entry["description"].startswith("Studio: "):
                return entry["description"].split("Studio: ", 1)[1]
            return entry["name"].split(" – [", 1)[0]

        self.assertEqual(len(ranked), len(cards))
        self.assertEqual(
            [displayed_label(entry) for entry in ranked[:len(preferred)]],
            preferred,
        )
        self.assertEqual(
            [displayed_label(entry) for entry in ranked[len(preferred):]],
            ["RareToons"],
        )
        self.assertTrue(all(
            "[WatchMultQuality]" in entry["name"] for entry in ranked
        ))

    def test_full_language_priority_includes_catalog_languages(self):
        languages = [
            "Urdu", "Bengali", "Japanese", "English", "Telugu", "Tamil",
            "Hindi", "Kannada", "Malayalam", "Marathi", "Punjabi",
            "Default", "Jap+Eng Subtitle",
        ]
        names = [
            addon._simple_server_name(lang, "WatchMultQuality",
                                      studio="RareToons")
            for lang in languages
        ]
        ranked = sorted(names, key=lambda name: addon._stream_rank({"name": name}))

        self.assertEqual(ranked, [
            "Hindi – [WatchMultQuality]", "Tamil – [WatchMultQuality]",
            "Telugu – [WatchMultQuality]",
            "English – [WatchMultQuality]",
            "Jap+Eng Subtitle – [WatchMultQuality]",
            "Japanese – [WatchMultQuality]",
            "Bengali – [WatchMultQuality]", "Kannada – [WatchMultQuality]",
            "Malayalam – [WatchMultQuality]", "Marathi – [WatchMultQuality]",
            "Punjabi – [WatchMultQuality]", "Urdu – [WatchMultQuality]",
            "Default – [WatchMultQuality]",
        ])
        self.assertEqual(
            addon._stream_language_rank("jap+eng subtitle – [WatchMultQuality]"),
            addon.LANG_ORDER.index("english"),
        )

        plain = [
            addon._simple_server_name("Tamil", "WatchMultQuality",
                                      studio="RareToons"),
            addon._simple_server_name("Hindi", "WatchMultQuality",
                                      studio="RareToons"),
        ]
        self.assertEqual(sorted(
            plain, key=lambda name: addon._stream_rank({"name": name})
        ), [
            "Hindi – [WatchMultQuality]", "Tamil – [WatchMultQuality]",
        ])

    def test_dub_suffix_is_visible_once_for_all_studio_labels(self):
        self.assertEqual(
            addon._simple_server_name(
                "Hindi", "WatchMultQuality", studio="AnimeTimes DUB"
            ),
            "AnimeTimes DUB • Hindi – [WatchMultQuality]",
        )

    def test_live_link_refresh_uses_baseline_referer(self):
        seen = []

        class FakeSession:
            def get(self, url, timeout=None, headers=None):
                seen.append(headers)
                return SimpleNamespace(
                    status_code=200,
                    headers={"content-type": "text/html"},
                    text="ok",
                )

        with patch.object(addon, "_checkout_session", return_value=FakeSession()), \
             patch.object(addon, "_checkin_session"):
            self.assertEqual(addon._live_fetch_html("https://example.test/"), "ok")

        self.assertEqual(seen[0]["Referer"], "https://www.rareanimes.fans/")

    def test_mq_zipper_walk_redirects_legacy_cached_url_to_current_host(self):
        seen = []

        class FakeSession:
            def get(self, url, headers=None, timeout=None, allow_redirects=None):
                seen.append((url, headers))
                return SimpleNamespace(text="no player embed", url=url)

        with patch.object(mq_stream.creq, "Session", return_value=FakeSession()):
            text, embed, player_page = mq_stream._zipper_walk(
                "https://codedew.com/zipper/example", deadline=None
            )

        self.assertEqual(text, "no player embed")
        self.assertIsNone(embed)
        self.assertEqual(seen[0][0], "https://animetoonhindi.com/zipper/example")
        self.assertEqual(player_page, "https://animetoonhindi.com/zipper/example")
        self.assertEqual(seen[0][1]["Referer"], "https://www.rareanimes.mov/")

    def test_mq_zipper_walk_extracts_embed_from_streambeta_mq_config(self):
        zipper = "https://animetoonhindi.com/zipper/?url=mq-config-regression"
        player_page = "https://animetoonhindi.com/streambeta/?url=page-token"
        embed = "https://argon.razorshell.space/embed/player-token"
        html = "<script>window.STREAMBETA_PLAYER_CONFIG = " + json.dumps({
            "mq": {
                "enabled": True,
                "available": True,
                "embedUrl": embed,
                "sources": [{"embedUrl": embed}],
            },
        }) + ";</script>"

        class FakeSession:
            def get(self, url, headers=None, timeout=None, allow_redirects=None):
                return SimpleNamespace(text=html, url=player_page)

        with patch.object(mq_stream.creq, "Session", return_value=FakeSession()):
            text, found_embed, found_page = mq_stream._zipper_walk(
                zipper, deadline=None
            )

        self.assertEqual(text, html)
        self.assertEqual(found_embed, embed)
        self.assertEqual(found_page, player_page)

    def test_streambeta_mq_embed_rejects_unavailable_and_untrusted_urls(self):
        def html(mq):
            return "<script>window.STREAMBETA_PLAYER_CONFIG = " + json.dumps({
                "mq": mq,
            }) + ";</script>"

        self.assertIsNone(mq_stream._streambeta_mq_embed(html({
            "enabled": True,
            "available": False,
            "embedUrl": "https://argon.razorshell.space/embed/player-token",
        })))
        self.assertIsNone(mq_stream._streambeta_mq_embed(html({
            "enabled": True,
            "available": True,
            "embedUrl": "https://evil.example/embed/player-token",
        })))

    def test_mq_embed_fetch_uses_actual_player_page_referer(self):
        zipper = "https://animetoonhindi.com/zipper/?url=referer-test"
        embed = "https://argon.razorshell.space/embed/player-token"
        player_page = "https://animetoonhindi.com/multiquality/?url=player-token"
        response = SimpleNamespace(text="")
        with patch.object(
                mq_stream, "_zipper_walk",
                return_value=("", embed, player_page)), \
             patch.object(mq_stream, "upstream_get", return_value=response) as get:
            mq_stream._mq_resolve(zipper)

        get.assert_called_once_with(embed, referer=player_page)

    def test_mq_warm_playlist_chain_caches_master_and_variants(self):
        zipper = "https://animetoonhindi.com/zipper/?url=playlist-cache-test"
        master = "https://cdn.example/master.m3u8"
        variant = "https://cdn.example/v/720.m3u8"
        master_text = ("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000\n"
                       "https://cdn.example/v/720.m3u8\n")
        variant_text = ("#EXTM3U\n#EXT-X-TARGETDURATION:10\n"
                        "#EXTINF:10,\nseg0.ts\n")
        calls = []

        def fake_get(url, referer=None, timeout=None):
            calls.append(url)
            return SimpleNamespace(
                status_code=200,
                text=master_text if url == master else variant_text,
            )

        mq_stream._mq_pl_drop(zipper)
        try:
            with patch.object(
                    mq_stream, "_mq_resolve", return_value=(master, "")), \
                 patch.object(mq_stream, "upstream_get", side_effect=fake_get):
                self.assertTrue(mq_stream._mq_warm_playlist_chain(zipper))
                self.assertTrue(mq_stream._mq_warm_playlist_chain(zipper))
            self.assertEqual(calls, [master, variant])
            self.assertEqual(
                mq_stream._mq_pl_get(mq_stream._mq_pl_key(
                    "master", zipper)), master_text)
            self.assertEqual(
                mq_stream._mq_pl_get(mq_stream._mq_pl_key(
                    "variant", zipper, variant)), variant_text)
        finally:
            mq_stream._mq_pl_drop(zipper)

    def test_mq_route_host_validation_accepts_current_and_cached_legacy_hosts(self):
        self.assertTrue(mq_stream.is_zipper_url(
            "https://animetoonhindi.com/zipper/?url=abc"
        ))
        self.assertTrue(mq_stream.is_zipper_url(
            "https://codedew.com/zipper/?url=abc"
        ))
        self.assertFalse(mq_stream.is_zipper_url(
            "https://evil.example/zipper/?url=abc"
        ))
        self.assertFalse(mq_stream.is_zipper_url(
            "https://evil.animetoonhindi.com/zipper/?url=abc"
        ))

    def test_provider_player_pages_accept_current_and_cached_legacy_hosts_only(self):
        self.assertTrue(mq_stream.is_provider_url(
            "https://animetoonhindi.com/streambeta/?url=abc"
        ))
        self.assertTrue(mq_stream.is_provider_url(
            "https://codedew.com/streambeta/?url=abc"
        ))
        self.assertFalse(mq_stream.is_provider_url(
            "https://evil.example/streambeta/?url=abc"
        ))
        self.assertFalse(mq_stream.is_provider_url(
            "http://animetoonhindi.com/streambeta/?url=abc"
        ))

    def test_refresh_keeps_provider_only_rows_and_drops_watchnow(self):
        rows = [
            {"show": "A", "hub_url": "https://www.rareanimes.foo/a/",
             "episode": 1, "lang": "Hindi", "dlb": "z-dlb"},
            {"show": "B", "hub_url": "https://www.rareanimes.foo/b/",
             "episode": 1, "lang": "Hindi", "mg": "z-mg"},
            {"show": "C", "hub_url": "https://www.rareanimes.foo/c/",
             "episode": 1, "lang": "Hindi", "mf": "z-mf"},
            {"show": "D", "hub_url": "https://www.rareanimes.foo/d/",
             "episode": 1, "lang": "Hindi", "wn": "z-wn"},
        ]
        kept = refresh_index.retained_index_rows(rows, set(), [])
        self.assertEqual(len(kept), 3)
        self.assertEqual([r["show"] for r in kept], ["A", "B", "C"])

    def test_force_all_refresh_replaces_all_provider_links(self):
        import tempfile
        from pathlib import Path
        hub_a = "https://www.rareanimes.foo/a/"
        hub_b = "https://www.rareanimes.foo/b/"
        hub_new = "https://www.rareanimes.foo/new-show/"
        old_rows = [
            {"show": "Show A", "hub_url": hub_a, "season": 1,
             "episode": 1, "ep_title": "P", "lang": "Hindi", "dub": "",
             "mq": "mq-old", "hc": "hc-old", "dlb": "dlb-old",
             "mg": "mg-old", "mf": "mf-old"},
            {"show": "Show B", "hub_url": hub_b, "season": 1,
             "episode": 1, "ep_title": "P", "lang": "Hindi", "dub": "",
             "hc": "hc-old-b"},
        ]
        hubs = {refresh_index.strong(hub_a):
                {"url": hub_a, "title": "Show A"},
                refresh_index.strong(hub_b):
                {"url": hub_b, "title": "Show B"}}
        state = {"generated_at": "2026-01-01 00:00:00 UTC"}

        def fake_crawl(url):
            rec = {"url": url, "title": "Show", "info": {}}
            if url == hub_b:
                row = {"show": "Show B", "hub_url": url, "season": 1,
                       "episode": 1, "ep_title": "P", "lang": "Hindi",
                       "dub": "", "dlb": "dlb-only-new",
                       "mg": "mg-only-new", "mf": "mf-only-new"}
            elif url == hub_new:
                row = {"show": "New Show", "hub_url": url, "season": 1,
                       "episode": 1, "ep_title": "P", "lang": "Hindi",
                       "dub": "", "mq": "mq-new-show",
                       "hc": "hc-new-show", "dlb": "dlb-new-show",
                       "mg": "mg-new-show", "mf": "mf-new-show"}
            else:
                row = {"show": "Show A", "hub_url": url, "season": 1,
                       "episode": 1, "ep_title": "P", "lang": "Hindi",
                       "dub": "", "mq": "mq-new", "hc": "hc-new",
                       "dlb": "dlb-new", "mg": "mg-new", "mf": "mf-new"}
            return url, rec, [row]

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(refresh_index, "ROOT", root), \
                 patch.object(refresh_index, "_load_refresh_state",
                              return_value=(state, hubs, list(old_rows))), \
                 patch.object(refresh_index, "_save_refresh_state"), \
                 patch.object(refresh_index, "sync_local_file",
                              return_value=True), \
                 patch.object(refresh_index, "collect_targets",
                              return_value=({hub_new}, [], {})), \
                 patch.object(refresh_index, "crawl_hub_rows",
                              side_effect=fake_crawl):
                result = refresh_index.run(force_all=True, workers=2,
                                           quiet=True)
            saved = [json.loads(line) for line in
                     (root / "episodes_index.jsonl").read_text(
                         encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(result["targets"], 3)
        self.assertEqual(result["new_hubs"], 1)
        self.assertEqual(result["fails"], 0)
        self.assertTrue(result["index_updated"])
        self.assertEqual({r["hub_url"] for r in saved},
                         {hub_a, hub_b, hub_new})
        by_hub = {r["hub_url"]: r for r in saved}
        self.assertEqual(by_hub[hub_new]["mf"], "mf-new-show")
        self.assertEqual(by_hub[hub_a]["mf"], "mf-new")
        self.assertEqual(by_hub[hub_a]["dlb"], "dlb-new")
        self.assertEqual(by_hub[hub_a]["mq"], "mq-new")
        self.assertEqual(by_hub[hub_b]["dlb"], "dlb-only-new")
        self.assertEqual(by_hub[hub_b]["mg"], "mg-only-new")
        self.assertEqual(by_hub[hub_b]["mf"], "mf-only-new")
        self.assertNotIn("hc", by_hub[hub_b])

    def test_crawl_hub_rows_uses_root_permalink_for_legacy_hindi_alias(self):
        legacy = ("https://www.rareanimes.mov/hindi/"
                  "rurouni-kenshin-season-1-hindi-episodes-download-hd/")
        canonical = ("https://www.rareanimes.foo/"
                     "rurouni-kenshin-season-1-hindi-episodes-download-hd/")
        with patch.object(refresh_index.C, "fetch",
                          return_value=(None, None)) as fetch:
            result = refresh_index.crawl_hub_rows(legacy)
        fetch.assert_called_once_with(canonical)
        self.assertEqual(result, (legacy, None, []))

    def test_remake_edition_and_dragon_ball_super_mapping(self):
        beerus_site = ("Dragon Ball Super: Beerus (REMAKE) "
                       "Hindi Dubbed Episodes Download HD")
        self.assertEqual(addon.clean_display_title(beerus_site),
                         "Dragon Ball Super: Beerus")
        self.assertTrue(
            addon._title_aliases(addon.show_key(beerus_site))
            & addon._title_aliases(addon.show_key("Dragon Ball Super: Beerus")))
        with patch.object(addon, "prefetch_next_episodes"):
            rows = addon.gather_episodes("Dragon Ball Super: Beerus", 1, 1)
        self.assertTrue(rows)
        self.assertEqual(rows[0]["show_key"],
                         "dragon ball super beerus remake")
        with patch.object(addon.mq_stream, "prefetch"), \
             patch.object(addon.hc_stream, "prefetch"), \
             patch.object(addon.hc_stream, "start_direct"), \
             patch.object(addon.mega_stream, "prefetch"):
            streams = addon.resolve_one(rows[0], "https://addon.example",
                                        time.time() + 10)
        self.assertTrue(streams)
        # An external 'Dragon Ball Super' season request maps to the matching
        # saga/season bucket, preferring the original run over the remake.
        for season, marker in (
            (1, "god destruction beerus saga"),
            (2, "golden frieza saga"),
            (3, "duplicate vegeta"),
            (4, "future trunks saga"),
            (5, "universe survival saga"),
        ):
            with patch.object(addon, "prefetch_next_episodes"):
                season_rows = addon.gather_episodes(
                    "Dragon Ball Super", season, 1)
            self.assertTrue(season_rows, season)
            self.assertIn(marker, season_rows[0]["show_key"])
        # Remake-labelled movies also map from their clean external title.
        doraemon = addon.gather_movies(
            "Doraemon Nobita's Little Star Wars")
        self.assertTrue(doraemon)
        self.assertIn("little star wars", doraemon[0]["show_key"])

    def test_external_title_and_season_mapping_gaps(self):
        # External TMDB/Cinemeta titles that differ from the site's spelling
        # or split seasons must resolve to the matching local bucket.
        series_checks = (
            ("Dexter's Laboratory", 1, "dexters laboratory"),
            ("Aoashi", 1, "ao ashi"),
            ("Avatar The Legend of Korra", 1, "avatar legend korra"),
            ("Kick Buttowski: Suburban Daredevil", 1, "kick buttowski"),
            ("As a Reincarnated Aristocrat, I'll Use My Appraisal Skill "
             "to Rise in the World", 1,
             "as reincarnated aristocrat i ll use my appraisal skill"),
            ("Pok\u00e9mon", 18, "pokemon xy kalos quest"),
            ("JoJo's Bizarre Adventure", 3,
             "jojo s bizarre adventure diamond is unbreakable"),
            ("Bleach", 3, "bleach thousand year blood war jio cinema"),
            ("Crayon Shin-chan Spin-off", 1,
             "shinchan spin off alien vs shinnosuke"),
            ("Crayon Shin-chan Spin-off", 3,
             "shinchan spin off lone wolf family"),
            ("Marvel's Avengers", 3,
             "avengers assemble ultron revolution"),
            ("Ben 10", 1, "ben classic"),
            ("Beyblade", 3, "beyblade g revolution"),
            ("Beyblade: Metal Fight Beyblade", 2,
             "beyblade metal masters"),
            ("TRIGUN STAMPEDE", 2, "trigun stargaze"),
            ("KochiKame", 1, "kochikame"),
            ("Tangled The Series", 1, "tangled"),
            ("Ninja Hattori-Kun Returns", 4, "ninja hattori returns"),
            ("Little Baldy Hagemaru", 1, "hagemaru"),
            ("Kiteretsu Daihyakka", 1, "kiteretsu"),
            ("Agent Ali", 1, "ejen ali"),
            ("Digimon Fusion", 1, "digimon xros wars"),
            ("Ghost Stories", 1, "ghosts at school ghost at school"),
            ("Chinpui", 1, "chimpui"),
            ("Atashin'chi", 1, "shin atashinchi"),
            ("Chip 'n' Dale Rescue Rangers", 1,
             "chip n dales rescue rangers"),
            ("Gods' Games We Play", 1, "gods game we play"),
        )
        with patch.object(addon, "prefetch_next_episodes"):
            for title, season, expected in series_checks:
                bucket = (addon.SERIES.get((expected, season))
                          or addon.SERIES.get((expected, 0)))
                self.assertTrue(bucket, expected)
                episode = bucket[0]["episode"]
                rows = addon.gather_episodes(title, season, episode)
                self.assertTrue(rows, title)
                self.assertEqual(rows[0]["show_key"], expected, title)

        movie_checks = (
            ("Stand by Me Doraemon 2", "doraemon stand by me 2"),
            ("Crayon Shinchan the Movie: The Storm Called: "
             "Operation Golden Spy", "shin chan spy"),
            ("Case Closed: The Crimson Love Letter",
             "detective conan crimson love letter"),
            ("Doraemon: The New Record of Nobita's Spaceblazer",
             "doraemon adventures koya koya planet"),
            ("Doraemon: Nobita and the Galaxy Super-express",
             "doraemon galaxy super express"),
            ("Ghost in the Shell: Arise - Border 5: Pyrophoric Cult",
             "ghost shell arise pyrophoric cult"),
            ("The Garden of Words", "garden words kotonoha no niwa"),
            ("To the Forest of Fireflies Light (Hotarubi no Mori e) Movie",
             "to forest fireflies light hotarubi no mori e"),
        )
        for title, expected in movie_checks:
            rows = addon.gather_movies(title)
            self.assertTrue(rows, title)
            self.assertEqual(rows[0]["show_key"], expected, title)

        # Explicit aliases also drive meta mapping, and generic one-word
        # queries must not pull arbitrary Doraemon movies.
        self.assertEqual(
            addon._best_local_title_match(
                "Crayon Shinchan the Movie: The Storm Called: Operation "
                "Golden Spy", "movie")[0],
            "shin chan spy",
        )
        self.assertEqual(addon.gather_movies("Frozen 2"), [])
        self.assertEqual(addon.gather_movies("Doraemon"), [])

    def test_link_heal_run_refreshes_index_and_reports_health(self):
        result = {"targets": 2, "fails": 0, "shows": 10,
                  "index_updated": True}
        self.assertEqual(addon.LINK_HEAL_INTERVAL, 30 * 60)
        with patch.object(refresh_index, "run", return_value=result) as run, \
             patch.object(addon, "_reload_index") as reload, \
             patch.object(addon, "_expire_runtime_caches") as expire:
            out = addon._link_heal_run()
        self.assertEqual(out, result)
        self.assertTrue(run.call_args.kwargs["force_all"])
        reload.assert_called_once()
        expire.assert_called_once()
        status = addon._link_heal_status()
        self.assertEqual(status["status"], "ok")
        self.assertEqual(status["total_hubs"], 2)
        self.assertTrue(status["last_finished_at"])


if __name__ == "__main__":
    unittest.main()
