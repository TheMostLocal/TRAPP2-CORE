#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE
#  >>> FILE PATH:   tests/test_quotes_fast.py
#
#  z281 (SR-77) - the 15-minute quote pass writes a bar only when it is the newest the row has seen, and the previous
#  close is the session before it. z283 (SR-82): a later pass of the same session keeps the previous close it found. Stdlib only, no network: python tests/test_quotes_fast.py  (CORE's check.yml runs it)
#  The cases are the ones seen in TRAPP2's tapes 12-03 to 12-24 (prices as Yahoo gave them).
# ============================================================
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

PIPE = Path(__file__).resolve().parent.parent / "pipeline"
sys.path.insert(0, str(PIPE))
import fetch_quotes_fast as fq  # noqa: E402


def at(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


def bar(d, c, o=None, v=1000.0):
    o = c if o is None else o
    return (d, o, max(o, c), min(o, c), c, v)


def _old_refresh(rows, bars, now_iso):
    """refresh() as it was before z281 (z187), without the valuation re-pricing - the reference for ordinary days."""
    for r in rows:
        b = bars.get(str(r.get("ticker") or ""))
        if not b:
            continue
        d, o, h, lo, c, v = b[-1]
        prev = b[-2][4] if len(b) >= 2 else fq._num(r.get("closeyest"))
        for col, val in (("price", fq.fmt_num(c)), ("close", fq.fmt_num(c)), ("priceopen", fq.fmt_num(o)),
                         ("high", fq.fmt_num(h)), ("low", fq.fmt_num(lo))):
            r[col] = val
        if v is not None:
            r["volume"] = fq.fmt_num(v)
        if prev:
            r["closeyest"] = fq.fmt_num(prev)
            r["change"] = fq.fmt_num(c - prev)
            r["changepct"] = fq.fmt_num((c - prev) / prev * 100)
        r["date"] = d
        r["fetched_at"] = now_iso


QUOTE = ("price", "close", "priceopen", "high", "low", "volume", "closeyest", "change", "changepct", "date", "fetched_at")


class QuoteBars(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_hist = fq.HISTORY_DIR
        fq.HISTORY_DIR = Path(self.tmp.name)
        fq._HIST.clear()

    def tearDown(self):
        fq.HISTORY_DIR = self.old_hist
        fq._HIST.clear()
        self.tmp.cleanup()

    def history(self, t, closes):
        (Path(self.tmp.name) / f"{t}.json").write_text(json.dumps(
            [{"date": d, "close": c, "volume": 1} for d, c in sorted(closes.items())]))

    def run_pass(self, rows, bars, now):
        stats = {}
        ok = fq.refresh(rows, bars, now.isoformat(timespec="seconds"), stats, now=now)
        return ok, stats

    # ---- the row never goes back to an older bar ------------------------------------------------------------------
    def test_sol_at_midnight_utc_is_held_not_written_back(self):
        """12-24 00:00:07Z: Yahoo's batch ended SOL-USD at 12-22 (60.407288) - the pass wrote it as the current price."""
        row = {"ticker": "SOL-USD", "price": "59.07", "close": "59.07", "closeyest": "60.407288", "closeyest_date": "2026-12-22",
               "changepct": "-2.214636", "date": "2026-12-23", "bar_date": "2026-12-23", "fetched_at": "2026-12-23T23:45:07+00:00"}
        before = dict(row)
        bars = {"SOL-USD": [bar("2026-12-19", 57.1), bar("2026-12-20", 57.9), bar("2026-12-21", 58.006687),
                            bar("2026-12-22", 60.407288, 58.006687, 2936986831)]}
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:00:07"))
        self.assertEqual(ok, 0)
        self.assertEqual(row, before)                                   # last good values, last fetched_at
        self.assertEqual(stats["held"], ["SOL-USD 2026-12-22 (older)"])
        # the same batch before this release (no bar_date on the row): crypto's bar must still be today's
        row2 = {k: v for k, v in before.items() if k not in ("bar_date", "closeyest_date")}
        ok, stats = self.run_pass([row2], bars, at("2026-12-24T00:00:07"))
        self.assertEqual(ok, 0)
        self.assertEqual(stats["held"], ["SOL-USD 2026-12-22 (not today)"])
        # what the old pass did with it
        old = dict(row2)
        _old_refresh([old], bars, "2026-12-24T00:00:07+00:00")
        self.assertEqual((old["price"], old["closeyest"], old["date"]), ("60.407288", "58.006687", "2026-12-22"))

    def test_fx_reverting_at_midnight_is_held(self):
        """12-05 00:00Z: USDMXN=X went to 19.5599 (12-03's close) after showing 12-04's session."""
        row = {"ticker": "USDMXN=X", "price": "19.7033", "date": "2026-12-04", "bar_date": "2026-12-04",
               "closeyest": "19.5599", "fetched_at": "2026-12-04T23:45:05+00:00"}
        before = dict(row)
        bars = {"USDMXN=X": [bar("2026-12-01", 19.71), bar("2026-12-02", 19.6574), bar("2026-12-03", 19.5599)]}
        ok, stats = self.run_pass([row], bars, at("2026-12-05T00:00:07"))
        self.assertEqual((ok, row), (0, before))
        self.assertEqual(stats["held"], ["USDMXN=X 2026-12-03 (older)"])

    def test_crypto_bar_of_the_day_that_just_ended_counts_only_briefly(self):
        bars = {"ETH-USD": [bar("2026-12-21", 1485.674), bar("2026-12-22", 1545.010254), bar("2026-12-23", 1544.79)]}
        row = {"ticker": "ETH-USD", "bar_date": "2026-12-23"}
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:10:00"))
        self.assertEqual(ok, 1)
        self.assertEqual((row["date"], row["closeyest"], row["closeyest_date"]), ("2026-12-23", "1545.010254", "2026-12-22"))
        row = {"ticker": "ETH-USD", "bar_date": "2026-12-23"}
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:30:00"))
        self.assertEqual(ok, 0)
        self.assertEqual(stats["held"], ["ETH-USD 2026-12-23 (not today)"])

    # ---- the previous close is the session before ------------------------------------------------------------------
    def test_sol_missing_middle_day_takes_the_close_from_history(self):
        """12-23 09:00Z: the batch had SOL-USD 12-21 then 12-23 - 12-21's 58.01 was taken (tape: up ~2 %, really down ~2 %)."""
        self.history("SOL-USD", {"2026-12-20": 57.9, "2026-12-21": 58.006687, "2026-12-22": 60.407288})
        bars = {"SOL-USD": [bar("2026-12-19", 57.1), bar("2026-12-20", 57.9), bar("2026-12-21", 58.006687),
                            bar("2026-12-23", 59.0, 60.4065)]}
        row = {"ticker": "SOL-USD", "bar_date": "2026-12-22"}
        ok, stats = self.run_pass([row], bars, at("2026-12-23T09:00:05"))
        self.assertEqual(ok, 1)
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("60.407288", "2026-12-22"))
        self.assertAlmostEqual(float(row["changepct"]), (59.0 / 60.407288 - 1) * 100, places=4)
        self.assertLess(float(row["changepct"]), 0)
        self.assertEqual(stats["prev_history"], ["SOL-USD"])
        old = {"ticker": "SOL-USD"}
        _old_refresh([old], bars, "x")
        self.assertGreater(float(old["changepct"]), 0)                  # the sign the tape showed

    def test_btc_previous_close_not_known_yet_is_blank_not_two_days_old(self):
        """12-24 00:00:07Z: BTC-USD's batch had 12-22 then 12-24 - the pass measured 12-24 against 12-22 (-2.07 %)."""
        self.history("BTC-USD", {"2026-12-21": 44984.3203, "2026-12-22": 47983.5195})
        bars = {"BTC-USD": [bar("2026-12-21", 44984.320312), bar("2026-12-22", 47983.519531),
                            bar("2026-12-24", 46992.390625, 47973.511719, 22991388672)]}
        row = {"ticker": "BTC-USD", "price": "47180.41", "closeyest": "47983.519531", "closeyest_date": "2026-12-22",
               "change": "-803.11", "changepct": "-1.673722", "date": "2026-12-23", "bar_date": "2026-12-23",
               "fetched_at": "2026-12-23T23:45:07+00:00"}
        before = dict(row)
        # the first minutes of the UTC day: the last good row stays (its price and change agree with each other)
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:00:07"))
        self.assertEqual((ok, row), (0, before))
        self.assertEqual(stats["held"], ["BTC-USD 2026-12-24 (previous close not known yet)"])
        # still unknown later: the price is written, the change is blank - never measured against 12-22
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:30:07"))
        self.assertEqual(ok, 1)
        self.assertEqual((row["price"], row["date"], row["bar_date"]), ("46992.390625", "2026-12-24", "2026-12-24"))
        self.assertEqual((row["closeyest"], row["change"], row["changepct"]), ("", "", ""))
        self.assertNotIn("closeyest_date", row)
        self.assertEqual(stats["prev_none"], ["BTC-USD"])
        # once the book's history has 12-23 (the nightly) it is used
        fq._HIST.clear()
        self.history("BTC-USD", {"2026-12-22": 47983.5195, "2026-12-23": 47100.25})
        ok, stats = self.run_pass([row], bars, at("2026-12-24T00:45:07"))
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("47100.25", "2026-12-23"))
        # a later pass of the same session whose batch lacks the day again keeps what an earlier pass had
        fq._HIST.clear()
        self.history("BTC-USD", {"2026-12-22": 47983.5195})
        ok, stats = self.run_pass([row], bars, at("2026-12-24T01:00:07"))
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("47100.25", "2026-12-23"))
        self.assertEqual(stats["prev_kept"], ["BTC-USD"])

    def test_a_group_session_missing_from_one_ticker_comes_from_its_history(self):
        self.history("USDJPY=X", {"2026-12-02": 160.71, "2026-12-03": 160.578})
        d4 = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]
        bars = {"EURUSD=X": [bar(d, 1.08 + i / 1000) for i, d in enumerate(d4)],
                "GBPUSD=X": [bar(d, 1.29 + i / 1000) for i, d in enumerate(d4)],
                "USDJPY=X": [bar("2026-12-01", 160.2), bar("2026-12-02", 160.71), bar("2026-12-04", 160.935)]}
        rows = [{"ticker": t} for t in bars]
        ok, stats = self.run_pass(rows, bars, at("2026-12-04T15:00:00"))
        self.assertEqual(ok, 3)
        jpy = rows[2]
        self.assertEqual((jpy["closeyest"], jpy["closeyest_date"]), ("160.578", "2026-12-03"))
        self.assertEqual(rows[0]["closeyest"], "1.082")                 # the others: the bar before, as always

    def test_fx_whole_group_missing_the_day_that_ended(self):
        """00:00Z with the new FX day in the batch but the one that just ended left out for every pair - the consensus
        can't see it; the rows themselves showed that day (bar_date), so the two-session-old close is not used."""
        days = ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-19"]      # 12-18 left out for all
        bars = {t: [bar(d, base + i / 1000) for i, d in enumerate(days)]
                for t, base in (("EURUSD=X", 1.07), ("GBPUSD=X", 1.28), ("USDJPY=X", 161.0))}
        rows = [{"ticker": t, "price": "1", "closeyest": "0.9", "closeyest_date": "2026-12-17", "date": "2026-12-18",
                 "bar_date": "2026-12-18", "fetched_at": "2026-12-18T23:45:00+00:00"} for t in bars]
        before = [dict(r) for r in rows]
        ok, stats = self.run_pass(rows, bars, at("2026-12-19T00:00:07"))
        self.assertEqual((ok, rows), (0, before))
        self.assertEqual(len(stats["held"]), 3)
        self.assertTrue(all(h.endswith("(previous close not known yet)") for h in stats["held"]))
        ok, stats = self.run_pass(rows, bars, at("2026-12-19T01:00:07"))     # later: the price, the change blank
        self.assertEqual((ok, rows[0]["price"], rows[0]["closeyest"], rows[0]["changepct"]), (3, "1.073", "", ""))
        # with the ended day in the book's history, its close is used
        fq._HIST.clear()
        self.history("GBPUSD=X", {"2026-12-17": 1.282, "2026-12-18": 1.2835})
        row = {"ticker": "GBPUSD=X", "bar_date": "2026-12-18"}
        self.run_pass([row], bars, at("2026-12-19T00:00:07"))
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("1.2835", "2026-12-18"))

    def test_index_previous_session_dropped_again_later_in_the_session(self):
        """z283 (SR-82): TRAPP2-1's US indices on 12-23 - an earlier pass found 12-22's close; a later batch left 12-22 out
        for the whole group again and the bar before (12-21) was taken: ^IXIC -0.28 % on the tape at 13:47 ET while it was
        ~+0.8 %; at 19:16 ET the same prices showed +0.40 % / +0.05 %, at 19:47 ET +0.82 % / +1.14 %."""
        days = ["2026-12-17", "2026-12-18", "2026-12-21", "2026-12-23"]           # 12-22 left out for every index
        bars = {"^GSPC": [bar("2026-12-17", 7301.0), bar("2026-12-18", 7330.0), bar("2026-12-21", 7346.0), bar("2026-12-23", 7378.44)],
                "^IXIC": [bar("2026-12-17", 24900.0), bar("2026-12-18", 25010.0), bar("2026-12-21", 25016.5), bar("2026-12-23", 24952.27)],
                "^DJI": [bar(d, 49700 + i) for i, d in enumerate(days)]}
        rows = [{"ticker": "^GSPC", "closeyest": "7318.069824", "closeyest_date": "2026-12-22", "bar_date": "2026-12-23"},
                {"ticker": "^IXIC", "closeyest": "24745.980469", "closeyest_date": "2026-12-22", "bar_date": "2026-12-23"},
                {"ticker": "^DJI", "closeyest": "49781.230469", "closeyest_date": "2026-12-22", "bar_date": "2026-12-23"}]
        ok, stats = self.run_pass(rows, bars, at("2026-12-23T18:47:00"))
        self.assertEqual(ok, 3)
        ixic = rows[1]
        self.assertEqual((ixic["closeyest"], ixic["closeyest_date"]), ("24745.980469", "2026-12-22"))
        self.assertAlmostEqual(float(ixic["changepct"]), (24952.27 / 24745.980469 - 1) * 100, places=4)
        self.assertGreater(float(ixic["changepct"]), 0)
        self.assertEqual(sorted(stats["prev_kept"]), ["^DJI", "^GSPC", "^IXIC"])
        old = [{"ticker": "^IXIC"}]
        _old_refresh(old, bars, "x")
        self.assertLess(float(old[0]["changepct"]), 0)                  # the sign the tape showed
        # with 12-22 in the book's history the history close is used (the same number)
        fq._HIST.clear()
        self.history("^GSPC", {"2026-12-21": 7346.0, "2026-12-22": 7318.0698})
        row = {"ticker": "^GSPC", "closeyest": "7318.069824", "closeyest_date": "2026-12-22", "bar_date": "2026-12-23"}
        ok, stats = self.run_pass([row], {"^GSPC": bars["^GSPC"]}, at("2026-12-24T00:03:30"))
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("7318.0698", "2026-12-22"))
        self.assertEqual(stats["prev_history"], ["^GSPC"])
        # once the batch has 12-22 again, the bars decide - a wrong earlier closeyest_date never sticks
        fq._HIST.clear()
        full = [bar("2026-12-18", 7330.0), bar("2026-12-21", 7346.0), bar("2026-12-22", 7318.0698), bar("2026-12-23", 7378.44)]
        row = {"ticker": "^GSPC", "closeyest": "7346", "closeyest_date": "2026-12-21", "bar_date": "2026-12-23"}
        self.run_pass([row], {"^GSPC": full}, at("2026-12-23T19:00:00"))
        self.assertEqual((row["closeyest"], row["closeyest_date"]), ("7318.0698", "2026-12-22"))

    def test_a_halted_stock_keeps_the_bar_before(self):
        """A session the group traded but this ticker did not (no history row that day) - the older bar IS its last close."""
        self.history("CCC", {"2026-12-01": 10.0, "2026-12-02": 10.5})
        d4 = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]
        bars = {"AAA": [bar(d, 50 + i) for i, d in enumerate(d4)], "BBB": [bar(d, 20 + i) for i, d in enumerate(d4)],
                "CCC": [bar("2026-12-01", 10.0), bar("2026-12-02", 10.5), bar("2026-12-04", 9.1)]}
        rows = [{"ticker": t} for t in bars]
        self.run_pass(rows, bars, at("2026-12-04T15:00:00"))
        self.assertEqual((rows[2]["closeyest"], rows[2]["closeyest_date"]), ("10.5", "2026-12-02"))

    def test_a_holiday_is_no_gap_and_reads_no_history(self):
        days = ["2026-12-22", "2026-12-23", "2026-12-24", "2026-12-26"]          # 12-25 closed
        bars = {t: [bar(d, 100 + i) for i, d in enumerate(days)] for t in ("AAA", "BBB", "CCC")}
        rows = [{"ticker": t} for t in bars]
        self.run_pass(rows, bars, at("2026-12-26T15:00:00"))
        self.assertEqual(rows[0]["closeyest"], "102")
        self.assertEqual(fq._HIST, {})

    def test_pre_market_rows_still_show_the_last_close(self):
        """Before the US open a stock's newest bar is yesterday's - written as before (the last print is right)."""
        bars = {"AAPL": [bar("2026-12-22", 270.1), bar("2026-12-23", 271.4)]}
        row = {"ticker": "AAPL", "bar_date": "2026-12-23", "date": "2026-12-23"}
        ok, _ = self.run_pass([row], bars, at("2026-12-24T09:00:00"))
        self.assertEqual((ok, row["price"], row["closeyest"], row["fetched_at"]), (1, "271.4", "270.1", "2026-12-24T09:00:00+00:00"))

    def test_ordinary_days_are_written_exactly_as_before(self):
        days = ["2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22", "2026-12-23"]
        bars = {}
        for k, t in enumerate(("AAPL", "MSFT", "NVDA", "EURUSD=X", "GBPUSD=X", "GC=F", "CL=F", "^GSPC", "7203.T")):
            bars[t] = [bar(d, 100 + k + i * 0.5, 99 + k + i * 0.5, 1e6 + i) for i, d in enumerate(days)]
        bars["BTC-USD"] = [bar(d, 47000 + i * 10) for i, d in enumerate(["2026-12-19", "2026-12-20", "2026-12-21", "2026-12-22", "2026-12-23"])]
        bars["NEW"] = [bar("2026-12-23", 12.0)]
        new = [{"ticker": t, "closeyest": "11.5" if t == "NEW" else ""} for t in bars]
        old = [dict(r) for r in new]
        now = at("2026-12-23T16:00:00")
        ok, stats = self.run_pass(new, bars, now)
        _old_refresh(old, bars, now.isoformat(timespec="seconds"))
        self.assertEqual(ok, len(bars))
        self.assertEqual(stats["held"], [])
        for a, b in zip(new, old):
            self.assertEqual({k: a.get(k) for k in QUOTE}, {k: b.get(k) for k in QUOTE}, a["ticker"])
            self.assertEqual(a["bar_date"], "2026-12-23")
        self.assertEqual(fq._HIST, {})

    def test_summary_line(self):
        s = fq.z281_summary({"held": ["SOL-USD 2026-12-22 (older)"], "prev_none": ["BTC-USD"]})
        self.assertIn("1 held on their last good bar (SOL-USD 2026-12-22 (older))", s)
        self.assertIn("left blank", s)
        self.assertEqual(fq.z281_summary({"held": []}), "")

    def test_groups(self):
        self.assertEqual([fq._group(t) for t in ("EURUSD=X", "GC=F", "DX-Y.NYB", "^N225", "7203.T", "BRK-B", "AAPL")],
                         ["fx", "fut", "fut", "idx", ".T", "us", "us"])
        self.assertTrue(fq.is_24_7("SOL-USD"))
        self.assertFalse(fq.is_24_7("BRK-B"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
