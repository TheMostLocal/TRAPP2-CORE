#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE
#  >>> FILE PATH:   tests/test_feeds.py
#
#  z273 - the feed table (pipeline/feeds.py + feeds.json) and the two fetchers that go through it. Stdlib only, no
#  network (Alpaca and Yahoo are stubbed): python tests/test_feeds.py   (CORE's check.yml runs it on every push)
#  The first promise: with the shipped feeds.json, quotes and bars are fetched exactly as before z273.
# ============================================================
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path

PIPE = Path(__file__).resolve().parent.parent / "pipeline"
sys.path.insert(0, str(PIPE))
import feeds  # noqa: E402
import alpaca_data  # noqa: E402


class Env:
    """Set / clear env vars for one test and drop feeds' cache."""

    def __init__(self, **kv):
        self.kv, self.old = kv, {}

    def __enter__(self):
        for k, v in self.kv.items():
            self.old[k] = os.environ.get(k)
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        feeds._cache.clear()
        return self

    def __exit__(self, *a):
        for k, v in self.old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        feeds._cache.clear()


CLEAN = dict(FEEDS_QUOTES=None, FEEDS_BARS=None, ALPACA_PLAN=None)


class TestSetting(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.dir = Path(self.td.name)
        feeds._cache.clear()

    def tearDown(self):
        self.td.cleanup()
        feeds._cache.clear()

    def f(self, name, doc):
        p = self.dir / name
        p.write_text(doc if isinstance(doc, str) else json.dumps(doc))
        return p

    def test_shipped_file_is_todays_behaviour(self):
        with Env(**CLEAN):
            c = feeds.load(book_file=self.dir / "none.json", env={})
            self.assertEqual(feeds.order("quotes", c), ["alpaca", "yahoo"])
            self.assertEqual(feeds.order("bars", c), ["alpaca", "yahoo"])
            self.assertEqual(feeds.alpaca(c), {"plan": "free", "sipDelayMin": 16, "latest": "iex"})
            self.assertEqual(c["from"], ["TRAPP2-CORE feeds.json"])

    def test_no_files_are_the_defaults(self):
        c = feeds.load(core_file=self.dir / "a.json", book_file=self.dir / "b.json", env={})
        self.assertEqual(feeds.order("quotes", c), ["alpaca", "yahoo"])
        self.assertEqual(feeds.alpaca(c)["plan"], "free")

    def test_the_paid_plan_is_one_setting(self):
        core = self.f("core.json", {"providers": {"alpaca": {"plan": "sip"}}})
        c = feeds.load(core_file=core, book_file=self.dir / "b.json", env={})
        self.assertEqual(feeds.alpaca(c), {"plan": "sip", "sipDelayMin": 0, "latest": "sip"})
        self.assertIn("SIP real time", feeds.describe("quotes", c))

    def test_most_specific_wins(self):
        core = self.f("core.json", {"inputs": {"quotes": {"order": ["alpaca", "yahoo"]}}, "providers": {"alpaca": {"plan": "sip"}}})
        book = self.f("book.json", {"inputs": {"quotes": {"order": ["yahoo"]}}})
        c = feeds.load(core_file=core, book_file=book, env={})
        self.assertEqual(feeds.order("quotes", c), ["yahoo"])
        self.assertEqual(feeds.order("bars", c), ["alpaca", "yahoo"])
        c = feeds.load(core_file=core, book_file=book, env={"FEEDS_QUOTES": "alpaca , yahoo", "ALPACA_PLAN": "free"})
        self.assertEqual(feeds.order("quotes", c), ["alpaca", "yahoo"])
        self.assertEqual(feeds.alpaca(c)["plan"], "free")

    def test_a_bad_setting_never_stops_the_pass(self):
        broken = self.f("core.json", "{not json")
        c = feeds.load(core_file=broken, book_file=self.dir / "b.json", env={"ALPACA_PLAN": "platinum"})
        self.assertEqual(feeds.order("quotes", c), ["alpaca", "yahoo"])
        self.assertEqual(feeds.alpaca(c)["plan"], "free")
        odd = self.f("odd.json", {"inputs": {"bars": {"order": ["polygon", "YAHOO", "yahoo"]}}})
        c = feeds.load(core_file=odd, book_file=self.dir / "b.json", env={})
        self.assertEqual(feeds.order("bars", c), ["yahoo"])
        none = self.f("none.json", {"inputs": {"bars": {"order": ["polygon"]}}})
        c = feeds.load(core_file=none, book_file=self.dir / "b.json", env={})
        self.assertEqual(feeds.order("bars", c), ["alpaca", "yahoo"], "no known source left - the order stays")


class TestServeAndRecord(unittest.TestCase):
    def setUp(self):
        feeds._cache.clear()
        self.cfg = feeds.load(core_file=Path("/nonexistent/a.json"), book_file=Path("/nonexistent/b.json"), env={})

    def test_each_source_gets_only_what_the_earlier_ones_missed(self):
        asked = {}

        def a(syms):
            asked["alpaca"] = list(syms)
            return {"AAPL": 1, "MSFT": 2}

        def y(syms):
            asked["yahoo"] = list(syms)
            return {s: 9 for s in syms if s != "XXX"}

        out, info = feeds.serve("quotes", ["AAPL", "MSFT", "^GSPC", "XXX", "AAPL"], {"alpaca": a, "yahoo": y},
                                log=lambda *x: None, cfg=self.cfg)
        self.assertEqual(asked["alpaca"], ["AAPL", "MSFT", "^GSPC", "XXX"])
        self.assertEqual(asked["yahoo"], ["^GSPC", "XXX"])
        self.assertEqual(out, {"AAPL": 1, "MSFT": 2, "^GSPC": 9})
        self.assertEqual(info["served"], {"alpaca": 2, "yahoo": 1})
        self.assertEqual((info["wanted"], info["missing"]), (4, 1))

    def test_a_failing_source_hands_everything_on(self):
        logs = []

        def a(syms):
            raise RuntimeError("HTTP 500")

        out, info = feeds.serve("bars", ["AAPL", "^VIX"], {"alpaca": a, "yahoo": lambda s: {x: [1] for x in s}},
                                log=logs.append, cfg=self.cfg)
        self.assertEqual(sorted(out), ["AAPL", "^VIX"])
        self.assertIn("alpaca", info["errors"])
        self.assertTrue(any("unavailable" in l for l in logs))

    def test_record_keeps_both_inputs_and_flags_a_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "data" / "intraday" / "feeds.json"
            t = datetime(2026, 12, 23, 15, 0, tzinfo=timezone.utc)
            feeds.record("quotes", {"order": ["alpaca", "yahoo"], "served": {"alpaca": 0, "yahoo": 40}, "wanted": 40,
                                    "missing": 0, "errors": {"alpaca": "RuntimeError: HTTP 500"}}, eligible=35,
                         path=p, now=t, cfg=self.cfg)
            doc = feeds.record("bars", {"order": ["alpaca", "yahoo"], "served": {"alpaca": 30, "yahoo": 5}, "wanted": 36,
                                        "missing": 1, "errors": {}}, eligible=31, path=p, now=t, cfg=self.cfg)
            self.assertEqual(sorted(doc["inputs"]), ["bars", "quotes"])
            q = json.loads(p.read_text())["inputs"]["quotes"]
            self.assertTrue(q["fellBack"])
            self.assertEqual(q["providers"]["alpaca"], {"plan": "free", "sipDelayMin": 16, "latest": "iex"})
            self.assertFalse(doc["inputs"]["bars"]["fellBack"])
            no_keys = feeds.record("quotes", {"order": ["alpaca", "yahoo"], "served": {"alpaca": 0, "yahoo": 40},
                                              "wanted": 40, "missing": 0, "errors": {}}, eligible=0, path=p, now=t,
                                   cfg=self.cfg)
            self.assertFalse(no_keys["inputs"]["quotes"]["fellBack"], "no Alpaca keys is a setting, not a fallback")

    def test_record_never_raises(self):
        self.assertIsNone(feeds.record("quotes", {"order": None}, path=Path("/proc/nope/feeds.json"), cfg=self.cfg))


class TestAlpacaPlan(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.saved = (alpaca_data._bars, alpaca_data._snapshots, alpaca_data.enabled)
        alpaca_data.enabled = lambda: True

        def bars(symbols, timeframe, start, end, feed):
            self.calls.append(("bars", timeframe, start, end, feed))
            return {}

        def snaps(symbols, feed="iex"):
            self.calls.append(("snap", feed))
            return {}
        alpaca_data._bars, alpaca_data._snapshots = bars, snaps
        self.now = datetime(2026, 12, 23, 15, 0, tzinfo=timezone.utc)

    def tearDown(self):
        alpaca_data._bars, alpaca_data._snapshots, alpaca_data.enabled = self.saved
        feeds._cache.clear()

    def test_free_plan_unchanged(self):
        with Env(**CLEAN):
            alpaca_data.daily(["AAPL"], now=self.now)
            alpaca_data.intraday(["AAPL"], self.now - timedelta(hours=6), now=self.now)
        self.assertEqual(self.calls[0][3], "2026-12-23T14:44:00Z")             # SIP to 16 min ago
        self.assertEqual(self.calls[1], ("snap", "iex"))
        self.assertEqual([c[4] for c in self.calls[2:]], ["sip", "iex"])        # SIP, then IEX for the last 16 min

    def test_paid_plan_is_sip_to_now(self):
        with Env(**dict(CLEAN, ALPACA_PLAN="sip")):
            alpaca_data.daily(["AAPL"], now=self.now)
            alpaca_data.intraday(["AAPL"], self.now - timedelta(hours=6), now=self.now)
        self.assertEqual(self.calls[0][3], "2026-12-23T15:00:00Z")
        self.assertEqual(self.calls[1], ("snap", "sip"))
        self.assertEqual([c[4] for c in self.calls[2:]], ["sip"], "no IEX request on a real-time plan")


class TestClosingPrice(unittest.TestCase):
    """z353: the day's close is the close - no after-hours trade, no bar nothing traded in, no split read as a crash."""
    def setUp(self):
        self.saved = (alpaca_data._bars, alpaca_data._snapshots, alpaca_data._get, alpaca_data.enabled)
        alpaca_data.enabled = lambda: True

    def tearDown(self):
        alpaca_data._bars, alpaca_data._snapshots, alpaca_data._get, alpaca_data.enabled = self.saved
        feeds._cache.clear()

    def price(self, utc, trade_utc, trade=23.0, sip=25.23, day="2026-12-10", vol=9e6):
        bar = lambda d, c, v: {"t": f"{d}T05:00:00Z", "o": 25.3, "h": 25.6, "l": 25.0, "c": c, "v": v}
        alpaca_data._bars = lambda *a: {"GME": [bar("2026-12-09", 25.33, 8e6), bar(day, sip, vol)]}
        alpaca_data._snapshots = lambda syms, feed="iex": {"GME": {"latestTrade": {"p": trade, "t": f"{day}T{trade_utc}Z"}}}
        h, m = utc.split(":")
        with Env(**CLEAN):
            out = alpaca_data.daily(["GME"], now=datetime(2026, 12, int(day[-2:]), int(h), int(m), tzinfo=timezone.utc))
        return out["GME"][-1][4] if out else None

    def test_the_latest_trade_counts_only_in_the_session(self):
        self.assertEqual(self.price("20:30", "20:29:50", trade=25.40), 25.40)          # 15:30 ET: the trade a few seconds ago
        self.assertEqual(self.price("20:59", "20:43:30", trade=25.40), 25.40)
        self.assertEqual(self.price("20:30", "14:29:59", trade=99), 25.23, "a pre-market trade is not the session's")
        self.assertEqual(self.price("21:05", "21:04:00"), 25.23)                       # 16:05, the report is out: the close, not $23.00
        self.assertEqual(self.price("21:02", "20:59:58", trade=25.24), 25.23, "the auction, not IEX's last trade before it")
        self.assertEqual(self.price("22:00", "21:58:00"), 25.23)
        self.assertEqual(self.price("18:30", "18:29:00", trade=99, day="2026-12-24"), 25.23, "13:30 on a half day is after the bell")
        self.assertEqual(self.price("17:30", "17:29:00", trade=25.5, day="2026-12-24"), 25.5)

    def test_a_bar_nothing_traded_in_goes_to_the_next_source(self):
        self.assertIsNone(self.price("22:00", "21:58:00", vol=0))

    def test_daily_bars_are_split_adjusted_and_five_minute_bars_are_not(self):
        asked = []
        alpaca_data._bars = self.saved[0]
        alpaca_data._get = lambda path, params, tries=4: asked.append((params["timeframe"], params["adjustment"])) or {"bars": {}}
        alpaca_data._bars(["NVDA"], "1Day", "a", "b", "sip")
        alpaca_data._bars(["NVDA"], "5Min", "a", "b", "sip")
        self.assertEqual(asked, [("1Day", "split"), ("5Min", "raw")])


class TestFetchers(unittest.TestCase):
    """The shipped setting gives the same frames as the pre-z273 code, and the pass leaves a record."""

    def setUp(self):
        import fetch_quotes_fast as q
        import fetch_intraday_bars as b
        self.q, self.b = q, b
        self.td = tempfile.TemporaryDirectory()
        self.rec = Path(self.td.name) / "feeds.json"
        self.saved = (alpaca_data.enabled, alpaca_data.daily, alpaca_data.intraday, q._yahoo_download, b._yahoo_download,
                      feeds.RECORD)
        feeds.RECORD = self.rec
        alpaca_data.enabled = lambda: True
        alpaca_data.daily = lambda syms, now=None: {s: [("2026-12-23", 1, 2, 0.5, 1.5, 100)] for s in syms if s in ("AAPL", "MSFT")}
        alpaca_data.intraday = lambda syms, d0, now=None: {s: [[1, 1.0, 2.0, 0.5, 1.5, 10]] for s in syms if s == "AAPL"}
        q._yahoo_download = lambda syms: {s: [("2026-12-23", 3, 4, 2, 3.5, 7)] for s in syms if s != "BAD"}
        b._yahoo_download = lambda syms: {s: [[2, 3.0, 4.0, 2.0, 3.5, 5]] for s in syms if s != "BAD"}
        feeds._cache.clear()

    def tearDown(self):
        (alpaca_data.enabled, alpaca_data.daily, alpaca_data.intraday, self.q._yahoo_download, self.b._yahoo_download,
         feeds.RECORD) = self.saved
        self.td.cleanup()
        feeds._cache.clear()

    def test_quotes_same_as_before(self):
        syms = ["AAPL", "MSFT", "^GSPC", "BAD"]
        with Env(**CLEAN), redirect_stdout(io.StringIO()):
            new = self.q.download(syms)
            old = self.q._download_fixed(syms)
        self.assertEqual(new, old)
        r = json.loads(self.rec.read_text())["inputs"]["quotes"]
        self.assertEqual((r["served"], r["missing"], r["fellBack"]), ({"alpaca": 2, "yahoo": 1}, 1, False))

    def test_bars_same_as_before(self):
        syms = ["AAPL", "^VIX", "BAD"]
        with Env(**CLEAN), redirect_stdout(io.StringIO()):
            new = self.b.download(syms)
            old = self.b._download_fixed(syms)
        self.assertEqual(new, old)
        r = json.loads(self.rec.read_text())["inputs"]["bars"]
        self.assertEqual(r["served"], {"alpaca": 1, "yahoo": 1})

    def test_yahoo_only_is_a_setting(self):
        with Env(**dict(CLEAN, FEEDS_QUOTES="yahoo")), redirect_stdout(io.StringIO()):
            out = self.q.download(["AAPL", "^GSPC"])
        self.assertEqual(out["AAPL"], [("2026-12-23", 3, 4, 2, 3.5, 7)], "Alpaca not asked")
        self.assertEqual(json.loads(self.rec.read_text())["inputs"]["quotes"]["order"], ["yahoo"])

    def test_alpaca_down_falls_back_and_says_so(self):
        def down(syms, now=None):
            raise RuntimeError("HTTP 503")
        alpaca_data.daily = down
        with Env(**CLEAN), redirect_stdout(io.StringIO()) as out:
            got = self.q.download(["AAPL", "MSFT"])
        self.assertEqual(sorted(got), ["AAPL", "MSFT"])
        r = json.loads(self.rec.read_text())["inputs"]["quotes"]
        self.assertTrue(r["fellBack"])
        self.assertIn("HTTP 503", r["errors"]["alpaca"])
        self.assertIn("unavailable", out.getvalue())

    def test_no_keys_is_not_a_fallback(self):
        alpaca_data.enabled = lambda: False
        with Env(**CLEAN), redirect_stdout(io.StringIO()):
            self.q.download(["AAPL"])
        r = json.loads(self.rec.read_text())["inputs"]["quotes"]
        self.assertEqual((r["fellBack"], r["notes"]), (False, {"alpaca": "keys not set"}))


if __name__ == "__main__":
    unittest.main(verbosity=1)
