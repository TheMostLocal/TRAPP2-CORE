#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE       FILE PATH: pipeline/fx_rates.py
#
#  z408 - EVERY BOOK KEEPS THE EXCHANGE RATES ITS NIGHTLY NEEDS. A foreign company's price-to-book, price-to-sales and EV ratios
#  need its statements in USD. Each book's fetch_data.py takes the rates from its own data/fx/rates.json when there is one, else
#  from TRAPP2-1's on GitHub - which has answered 404 since GitHub disabled that repo on 11-24. Its last resort, Yahoo, can't
#  work for more than one currency at a time (_close_of() skips every column that is named 'Close', and all of them are). So
#  from 11-24 on 226 companies had none of these ratios in the books: TSM, ASML, TM, RY, SAP, BABA, NVO ... (TRAPP2-4: 0 rows on
#  11-23, 176 on 11-25). Every book's 15-minute loop runs this before its quotes; it writes that file, and the Nightly reads it.
#
#  WHERE FROM: TRAPP2-ANALYTICS data/fx/official.json - the European Central Bank's reference rates of the day, TWD and LKR from
#  the Federal Reserve, checked there against a second source (z251, z310). For a currency of this book's own companies that isn't
#  in it (ARS, CLP, COP, PEN): Yahoo's daily close of USD<CCY>=X. A rate that suddenly differs by half from the one on file is not
#  taken (a bad print), and one that can't be read keeps its last value for KEEP_DAYS. Every rate has its date and its source.
#
#    python pipeline/fx_rates.py      looks again when the file is older than EVERY_H hours, else does nothing. z410: after AGAIN_MIN
#                                     minutes when a currency this book needs is missing (12-30 18:30 ET: Yahoo's answer for
#                                     TRAPP2-5 lacked ARS, TRAPP2-4's twenty seconds later had it)
#  Never fails the pass. TRAPP2-1 writes its own file (every 15 minutes) and is left alone. tests/test_fx_rates.py: no network.
# ============================================================
import json
import os
import sys
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MASTER = ROOT / "data" / "master.json"
OUT = ROOT / "data" / "fx" / "rates.json"
OWNER = (os.environ.get("VALUATIO_OWNER") or os.environ.get("GITHUB_REPOSITORY_OWNER") or "TheMostLocal").strip()
OFFICIAL = f"https://raw.githubusercontent.com/{OWNER}/TRAPP2-ANALYTICS/main/data/fx/official.json"
EVERY_H, AGAIN_MIN = 4, 25
KEEP_DAYS = 10
SUBUNIT = {"GBp": "GBP", "GBX": "GBP", "ZAc": "ZAR", "ZAC": "ZAR", "ILA": "ILS", "ILa": "ILS", "USX": "USD", "USd": "USD"}      # quoted in hundredths; the rate is the main unit's


def log(msg):
    print(f"[fx-rates] {msg}", flush=True)


def read(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and 0 < f < 1e6 else None


def needed(rows):
    """The currencies this book's companies are quoted in and report in."""
    out = set()
    for r in rows if isinstance(rows, list) else []:
        for k in ("currency", "financialCurrency"):
            c = str((r or {}).get(k) or "").strip() if isinstance(r, dict) else ""
            c = SUBUNIT.get(c, c.upper())
            if len(c) == 3 and c.isalpha() and c != "USD":
                out.add(c)
    return out


def official():
    req = urllib.request.Request(f"{OFFICIAL}?t={int(time.time() // 300)}", headers={"User-Agent": "valuatio-fx-rates"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode("utf-8"))


def yahoo(ccys):
    """{CCY: (USD per unit, the day)} from the daily close of USD<CCY>=X: units per dollar, so small currencies keep their digits."""
    import yfinance as yf
    pairs = {c: f"USD{c}=X" for c in ccys}
    df = yf.download(list(pairs.values()), period="5d", interval="1d", group_by="ticker", auto_adjust=False, progress=False, threads=True)
    out = {}
    for c, p in pairs.items():
        try:
            sub = df[p] if getattr(df.columns, "nlevels", 1) > 1 else df
            s = sub["Close"].dropna()
            per = num(s.iloc[-1])
            if per:
                out[c] = (1.0 / per, str(s.index[-1])[:10])
        except (KeyError, IndexError, TypeError):
            continue
    return out


def build(off, prev, need, ask=None, today=None):
    """-> the file. off: official.json (or None: it couldn't be read); prev: this book's file as it is; need: the currencies it uses;
    ask: yahoo() for the ones the official rates don't have."""
    today = today or date.today().isoformat()
    old = {c: v for c, v in ((prev or {}).get("rates") or {}).items() if isinstance(v, dict) and num(v.get("usdPer"))}
    floor = (date.fromisoformat(today) - timedelta(days=KEEP_DAYS)).isoformat()
    rates, notes = {}, []

    def odd(c, v):
        was = num((old.get(c) or {}).get("usdPer"))
        if was and not 2 / 3 <= v / was <= 1.5:
            notes.append(f"{c}: {v:.6g} USD is far from the {was:.6g} of {old[c].get('date')} - not taken")
            return True
        return False
    for c, v in ((off or {}).get("rates") or {}).items():
        x = num((v or {}).get("usdPer")) if isinstance(v, dict) else None
        if x and not odd(c, x):
            rates[c] = {"usdPer": x, "date": v.get("date"), "src": v.get("src") or "official"}
    miss = sorted(need - set(rates))
    if miss and ask:
        try:
            got = ask(miss)
        except Exception as e:                                       # noqa: BLE001 - the last known rate stays
            got = {}
            notes.append(f"Yahoo: {type(e).__name__}: {str(e)[:100]}")
        for c, (x, day) in got.items():
            if c in miss and num(x) and not odd(c, x):
                rates[c] = {"usdPer": round(x, 12), "date": day, "src": f"Yahoo USD{c}=X, daily close"}
    for c, v in old.items():
        if c not in rates and str(v.get("date") or "") >= floor:
            rates[c] = v
    none = sorted(need - set(rates))
    if none:
        notes.append(f"no rate for {', '.join(none)}: their companies' ratios across two currencies stay blank")
    return {"by": "TRAPP2-CORE fx_rates.py z408", "asOf": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "note": "USD per 1 unit of each currency, for this book's Nightly (fetch_data.py). Daily rates, not live quotes.",
            "rates": dict(sorted(rates.items()))}, notes


def main():
    if os.environ.get("GITHUB_REPOSITORY", "").endswith("/TRAPP2-1") or not MASTER.exists():
        return 0
    prev, need = read(OUT), needed(read(MASTER))
    try:
        age = datetime.now(timezone.utc) - datetime.fromisoformat(str((prev or {}).get("asOf")).replace("Z", "+00:00"))
        if timedelta(0) <= age < (timedelta(minutes=AGAIN_MIN) if need - set((prev or {}).get("rates") or {}) else timedelta(hours=EVERY_H)):
            return 0
    except (ValueError, TypeError):
        pass
    try:
        off = official()
    except Exception as e:                                           # noqa: BLE001
        off = None
        log(f"the official rates couldn't be read ({type(e).__name__}: {str(e)[:80]})")
    doc, notes = build(off, prev, need, yahoo)
    for x in notes:
        log(x)
    if not doc["rates"] or (off is None and prev):                   # nothing new to say: the file stays, the next pass tries again
        return 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    used = [doc["rates"][c].get("date") or "" for c in need if c in doc["rates"]]
    log(f"{len(doc['rates'])} rates, {len(used)} of the {len(need)} currencies this book uses" + (f", dated {min(used)} to {max(used)}" if used else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
