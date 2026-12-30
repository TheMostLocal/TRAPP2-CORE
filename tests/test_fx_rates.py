#!/usr/bin/env python3
"""z408 - pipeline/fx_rates.py: where each rate comes from, what is not believed, what stays when a source is down, and the file
main() leaves for the book's Nightly. No network."""
import json
import os
import sys
import tempfile
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))
import fx_rates as fx  # noqa: E402

DAY = "2026-12-30"
OFF = {"rates": {"TWD": {"usdPer": 0.0304, "date": DAY, "src": "Federal Reserve H.10"}, "EUR": {"usdPer": 1.1742, "date": DAY, "src": "ECB"}, "GBP": {"usdPer": 1.3411, "date": DAY, "src": "ECB"},
                 "BAD": {"usdPer": None}, "WRS": {"usdPer": -1}, "ODD": 3}}
ROWS = [{"ticker": "TSM", "currency": "USD", "financialCurrency": "TWD"}, {"ticker": "GGAL", "currency": "USD", "financialCurrency": "ARS"}, {"ticker": "BATS.L", "currency": "GBp", "financialCurrency": "GBP"},
        {"ticker": "X", "currency": "", "financialCurrency": None}, {"ticker": "Y"}, "not a row"]


def test_which_currencies_a_book_needs():
    assert fx.needed(ROWS) == {"TWD", "ARS", "GBP"} and fx.needed(None) == set() and fx.needed([{"currency": "ZAc"}, {"currency": "usd"}, {"currency": "N/A"}]) == {"ZAR"}


def test_the_official_rate_then_yahoo_for_the_rest():
    asked = []
    doc, notes = fx.build(OFF, None, {"TWD", "ARS", "XXX"}, lambda c: asked.append(list(c)) or {"ARS": (1 / 1480.0, DAY), "GBP": (9.0, DAY)}, today=DAY)
    r = doc["rates"]
    assert asked == [["ARS", "XXX"]] and list(r) == ["ARS", "EUR", "GBP", "TWD"], r
    assert r["TWD"] == {"usdPer": 0.0304, "date": DAY, "src": "Federal Reserve H.10"} and abs(r["ARS"]["usdPer"] * 1480 - 1) < 1e-6 and "Yahoo USDARS=X" in r["ARS"]["src"]
    assert r["GBP"]["usdPer"] == 1.3411, "only what was asked for is taken from Yahoo"
    assert notes == ["no rate for XXX: their companies' ratios across two currencies stay blank"], notes


def test_a_bad_print_is_not_believed_and_a_lost_source_keeps_the_last_rate():
    prev = {"rates": {"EUR": {"usdPer": 1.17, "date": "2026-12-29", "src": "ECB"}, "ARS": {"usdPer": 0.00068, "date": "2026-12-24", "src": "Yahoo"}, "CLP": {"usdPer": 0.0011, "date": "2026-12-19", "src": "Yahoo"},
                      "PEN": {"usdPer": 0.27, "date": "2026-12-29", "src": "Yahoo"}, "JUNK": "x"}}

    def down(c):
        raise OSError("429")
    doc, notes = fx.build({"rates": {"EUR": {"usdPer": 0.0117, "date": DAY}}}, prev, {"EUR", "ARS", "CLP", "PEN"}, down, today=DAY)
    r = doc["rates"]
    assert r["EUR"]["usdPer"] == 1.17 and r["ARS"]["usdPer"] == 0.00068 and r["PEN"]["date"] == "2026-12-29" and "CLP" not in r, r
    assert any("EUR: 0.0117 USD is far from the 1.17 of 2026-12-29" in x for x in notes) and any("Yahoo: OSError" in x for x in notes) and any(x.startswith("no rate for CLP") for x in notes), notes
    doc, notes = fx.build(OFF, prev, {"PEN"}, lambda c: {"PEN": (0.0027, DAY)}, today=DAY)
    assert doc["rates"]["PEN"]["usdPer"] == 0.27 and doc["rates"]["EUR"]["usdPer"] == 1.1742
    # a real jump gets through once the old rate has run out
    doc, _ = fx.build(OFF, {"rates": {"PEN": {"usdPer": 0.27, "date": "2026-12-10"}}}, {"PEN"}, lambda c: {"PEN": (0.1, DAY)}, today=DAY)
    assert "PEN" not in doc["rates"]
    assert fx.build(OFF, doc, {"PEN"}, lambda c: {"PEN": (0.1, DAY)}, today=DAY)[0]["rates"]["PEN"]["usdPer"] == 0.1


class Col(list):
    nlevels = 2


class Series:
    """What yfinance hands back, as far as yahoo() reads it."""
    def __init__(self, v, d):
        self.v, self.index = v, d

    @property
    def iloc(self):
        return self.v

    def dropna(self):
        k = [(v, d) for v, d in zip(self.v, self.index) if v == v]
        return Series([v for v, _ in k], [d for _, d in k])


def test_yahoo_is_asked_for_units_per_dollar():
    asked = []

    class DF(dict):
        columns = Col()

    def download(pairs, **k):
        asked.append(pairs)
        return DF({"USDCOP=X": {"Close": Series([4100.0, 4120.0, float("nan")], ["2026-12-28", "2026-12-29", "2026-12-30"])}, "USDARS=X": {"Close": Series([], [])}})
    keep = sys.modules.get("yfinance")
    sys.modules["yfinance"] = types.SimpleNamespace(download=download)
    try:
        got = fx.yahoo(["COP", "ARS", "PEN"])
        assert asked == [["USDCOP=X", "USDARS=X", "USDPEN=X"]] and list(got) == ["COP"] and abs(got["COP"][0] - 1 / 4120) < 1e-15 and got["COP"][1] == "2026-12-29", got

        class One(dict):
            class columns:
                nlevels = 1
        sys.modules["yfinance"] = types.SimpleNamespace(download=lambda pairs, **k: One(Close=Series([1480.0], ["2026-12-30"])))
        assert abs(fx.yahoo(["ARS"])["ARS"][0] - 1 / 1480) < 1e-15
    finally:
        sys.modules.pop("yfinance", None)
        if keep:
            sys.modules["yfinance"] = keep


def test_main_from_end_to_end():
    keep = (fx.MASTER, fx.OUT, fx.official, fx.yahoo, os.environ.get("GITHUB_REPOSITORY"))
    calls = []
    try:
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            fx.MASTER, fx.OUT = td / "master.json", td / "fx" / "rates.json"
            fx.official = lambda: calls.append("official") or OFF
            fx.yahoo = lambda c: calls.append(tuple(c)) or {"ARS": (1 / 1480.0, DAY)}
            os.environ["GITHUB_REPOSITORY"] = "TheMostLocal/TRAPP2-6"
            assert fx.main() == 0 and not fx.OUT.exists() and calls == []                          # a book without rows yet
            fx.MASTER.write_text(json.dumps(ROWS))
            os.environ["GITHUB_REPOSITORY"] = "TheMostLocal/TRAPP2-1"
            assert fx.main() == 0 and not fx.OUT.exists() and calls == []                          # it writes its own, every 15 minutes
            os.environ["GITHUB_REPOSITORY"] = "TheMostLocal/TRAPP2-6"
            assert fx.main() == 0 and calls == ["official", ("ARS",)]
            d = json.loads(fx.OUT.read_text())
            assert set(d["rates"]) == {"TWD", "EUR", "GBP", "ARS"} and all(v["usdPer"] > 0 and v["date"] == DAY for v in d["rates"].values())
            assert fx.main() == 0 and len(calls) == 2                                              # not again in the next pass
            d["asOf"] = (datetime.now(timezone.utc) - timedelta(hours=fx.EVERY_H, minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            fx.OUT.write_text(json.dumps(d))
            was = fx.OUT.read_text()

            def down():
                raise OSError("503")
            fx.official = down
            assert fx.main() == 0 and fx.OUT.read_text() == was                                    # GitHub down: the file stays, the next pass asks again
            fx.official = lambda: OFF
            assert fx.main() == 0 and fx.OUT.read_text() != was
            # z410: a currency this book needs is missing: asked again after 25 minutes, not after four hours
            d = json.loads(was)
            del d["rates"]["ARS"]
            for minutes, again in ((10, False), (fx.AGAIN_MIN + 1, True)):
                d["asOf"] = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
                fx.OUT.write_text(json.dumps(d))
                n = len(calls)
                assert fx.main() == 0 and (len(calls) > n) == again and ("ARS" in json.loads(fx.OUT.read_text())["rates"]) == again, minutes
            fx.OUT.write_text("{ half a file")
            assert fx.main() == 0 and "TWD" in json.loads(fx.OUT.read_text())["rates"]
    finally:
        fx.MASTER, fx.OUT, fx.official, fx.yahoo = keep[:4]
        os.environ.pop("GITHUB_REPOSITORY", None)
        if keep[4]:
            os.environ["GITHUB_REPOSITORY"] = keep[4]


def test_the_loop_runs_it_and_saves_the_file():
    loop = (ROOT / "pipeline" / "intraday_loop.sh").read_text(encoding="utf-8")
    body = loop[loop.index("\none_pass() {"):loop.index("\n}", loop.index("\none_pass() {"))]
    assert body.index("fx_rates.py") < body.index("fetch_quotes_fast.py") and " data/fx\"" in loop


if __name__ == "__main__":
    tests = [(k, v) for k, v in list(globals().items()) if k.startswith("test_") and callable(v)]
    for k, f in tests:
        f()
        print("ok  ", k)
    print(f"test_fx_rates: {len(tests)} passed")
