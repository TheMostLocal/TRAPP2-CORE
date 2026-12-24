#!/usr/bin/env python3
"""
fetch_quotes_fast.py — 15-minute quote refresh in ONE batched request (z102).
Shared, identical in TRAPP2 / TRAPP2-1 / TRAPP2-2 / TRAPP2-3.

Why: intraday.yml ran the full fetch_data.py every 15 minutes - per-ticker
yfinance calls (fast_info + .info when the profile cache is stale) for ~290
tickers, sequentially. That regularly ran past the job's 12-minute timeout, the
run was killed before the "append intraday tape" + commit steps, and the tape
ended up with 1-3 points a day instead of ~26.

What: take the rows already in data/master.json (fundamentals stay as the
nightly full fetch left them) and refresh only the quote fields from a batched
yf.download(period="5d", interval="1d") - Yahoo updates the current day's daily
bar live, so its Close is the latest price during the session:
    price, close, priceopen, high, low, volume      <- today's bar
    closeyest                                        <- previous bar's close
    change, changepct (percent, like fetch_data.py), date, fetched_at
    marketcap                                        <- scaled by the price move
    pe, dividend_yield, priceToBook, priceToSales,   <- z187: re-priced with it, so no ratio lags the price
    evToRevenue, evToEbitda                             (see reprice_valuation)
Tickers the batch can't price keep their previous values.

Exit 0 when >= 80% of rows were refreshed; exit 2 otherwise so the workflow
falls back to the full fetch_data.py (`fetch_quotes_fast.py || fetch_data.py`).

z195: data/tickers.txt is the list, within one pass. A ticker added there gets its row on the next pass - built the
way the nightly builds it (the book's own fetch_data.fetch_quote: quote + profile + valuation), as soon as it trades
(a new listing: from its first trade); a ticker removed there (commented out) leaves master on the next pass.
Until z195 both waited for the nightly full fetch (an IPO added in the morning appeared that evening, a removed
symbol stayed all day). Nothing else is deleted: history, profiles and archives stay. A damaged or half-read list
never empties the book - more than max(3, 5 %) of the rows missing from it is left for the nightly.

z281 (SR-77): a bar is written only when it is the newest the row has seen, and the previous close is the session before
it. At the 00:00 UTC pass Yahoo's 5-day batch often lacks the day that just ended: the pass wrote an older bar as the
current price with a fresh fetched_at (12-24 00:00Z SOL-USD 59.07 -> 60.41, 12-22's close; BTC-USD 12-05 45,774 ->
52,761; FX the same, USDMXN 12-05 -> 12-03's close), and a day missing in the middle made the previous close two sessions
old (SOL-USD all of 12-23: 12-21's 58.01, not 12-22's 60.41 - the tape showed it up ~2 % while it was down ~2 %). Now:
  * bar_date (written here) is the date of the bar a row's price comes from; a bar older than it is not written - the row
    keeps its last good values and its fetched_at, so the tape and the bot see it age instead of a jump back in time;
  * crypto (-USD) trades every day: its bar must be today's (UTC), or yesterday's in the first DAY_GRACE_MIN minutes;
  * the previous close is the session before the bar: crypto's is the calendar day before; for the rest, a date most of
    the ticker's group has a bar on (fx, futures, indices, US, each foreign suffix) that falls between the last two bars
    is looked up in the book's own data/history/<T>.json, and its close is used when the ticker traded that day (a halt
    leaves no history row - the older bar stays right); a session the row itself showed (its bar_date) counts too, as
    the 00:00 UTC batch can leave the ended day out for a whole group, and (z283) so does the previous session the row
    already holds for the same bar (closeyest_date) - a later pass whose batch drops it again keeps that close (from
    history, else the row's own) instead of the older bar's (TRAPP2-1's ^IXIC, 12-23). A previous close that isn't known yet is never
    taken from an older day: in the first DAY_GRACE_MIN minutes of the UTC day the row keeps its last good values, after
    that the price is written and closeyest / change / changepct are left blank; closeyest_date names closeyest's session.
"""
import csv
import json
import math
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
MASTER_JSON = DATA / "master.json"
MASTER_CSV = DATA / "master.csv"
CHUNK = 100
MIN_OK = 0.80
SYNC_MAX_ADD = 25          # z195: new tickers built per pass (each is one quote + one profile call)
SYNC_MAX_DROP = 0.05       # z195: at most this share of the rows (or 3) leaves in a fast pass
HISTORY_DIR = DATA / "history"
DAY_GRACE_MIN = int(os.environ.get("QUOTES_DAY_GRACE_MIN", "20"))   # z281: crypto - yesterday's bar still counts this long after 00:00 UTC
SESSION_SHARE = 0.5        # z281: a date is a session of a group when at least this share of its tickers has a bar on it


def log(*a):
    print("[quotes-fast]", *a, flush=True)


def fmt_num(v):
    if v is None or v == "":
        return ""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    if f != f:          # NaN
        return ""
    return f"{f:.6f}".rstrip("0").rstrip(".")


def _num(v):
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def bars_for(frame, ticker, single):
    """[(date, open, high, low, close, volume)] oldest->newest, NaN rows dropped."""
    try:
        sub = frame if single else frame[ticker]
    except Exception:
        return []
    out = []
    for idx, row in sub.iterrows():
        c = _num(row.get("Close"))
        if c is None:
            continue
        out.append((str(idx)[:10], _num(row.get("Open")), _num(row.get("High")), _num(row.get("Low")), c, _num(row.get("Volume"))))
    return out


def download(tickers):
    """z158: Alpaca first (official, hundreds of symbols per call) for US stocks / ETFs; Yahoo for the rest
    and for anything Alpaca didn't return. z273: the order and the Alpaca plan come from feeds.py (TRAPP2-CORE
    pipeline/feeds.json - the one switch); what served what goes to data/intraday/feeds.json. Without feeds.py:
    the fixed order below, as before."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    try:
        import feeds
    except Exception as e:
        log(f"  feeds.py unavailable ({type(e).__name__}) - Alpaca, then Yahoo")
        return _download_fixed(tickers)
    seen = {"eligible": 0, "keys": True}

    def _alpaca(syms):
        import alpaca_data
        seen["eligible"] = sum(1 for t in syms if alpaca_data.eligible(t))
        if not alpaca_data.enabled():
            seen["keys"] = False
            return {}
        got = alpaca_data.daily(syms)
        log(f"  Alpaca: {len(got)} of {seen['eligible']} US symbols")
        return got

    frames, info = feeds.serve("quotes", tickers, {"alpaca": _alpaca, "yahoo": _yahoo_download}, log=log)
    if not seen["keys"]:
        info.setdefault("notes", {})["alpaca"] = "keys not set"
    feeds.record("quotes", info, eligible=seen["eligible"] if seen["keys"] else 0)
    log(f"  {feeds.describe('quotes')} · served {info['served']}" + (f" · {info['missing']} not priced" if info["missing"] else ""))
    return frames


def _download_fixed(tickers):
    """The order before z273 (Alpaca, then Yahoo) - used only when feeds.py can't be imported."""
    frames = {}
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import alpaca_data
        if alpaca_data.enabled():
            frames = alpaca_data.daily(tickers)
            log(f"  Alpaca: {len(frames)} of {sum(1 for t in tickers if alpaca_data.eligible(t))} US symbols")
    except Exception as e:
        log(f"  Alpaca unavailable ({type(e).__name__}: {str(e)[:120]}) - Yahoo for everything")
        frames = {}
    rest = [t for t in tickers if t not in frames]
    if rest:
        frames.update(_yahoo_download(rest))
    return frames


def _yahoo_download(tickers):
    import yfinance as yf
    frames = {}
    for i in range(0, len(tickers), CHUNK):
        chunk = tickers[i:i + CHUNK]
        try:
            df = yf.download(chunk, period="5d", interval="1d", group_by="ticker", auto_adjust=False,
                             threads=True, progress=False)
        except Exception as e:
            log(f"  chunk {i // CHUNK + 1} failed: {type(e).__name__}: {e}")
            continue
        single = len(chunk) == 1
        for t in chunk:
            b = bars_for(df, t, single)
            if b:
                frames[t] = b
    return frames


def split_like(k):
    """z187: a price move that looks like a split / reverse split (x2, x1/3, x10 ...) - market cap and the ratios don't
    move with it; the nightly refreshes the profile on the other side of it."""
    if not k or k <= 0 or abs(math.log(k)) < math.log(1.4):
        return False
    r = k if k > 1 else 1 / k
    return any(abs(r / n - 1) < 0.04 for n in (1.5, 2, 2.5, 3, 4, 5, 6, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100))


def reprice_valuation(r, pulled, old_px, new_px):
    """z187: every price-dependent field follows the price the way fetch_data.py computed it at the nightly:
         market cap x (new / old), P/E x (new / old), dividend yield / (new / old)
         P/B = market cap (USD) / bookUSD, P/S = market cap (USD) / revenueUSD,
         EV/Revenue, EV/EBITDA = (market cap (USD) + netDebtUSD) / revenueUSD, ebitdaUSD
       from the USD anchors the nightly writes on each equity row (fxQuote = USD per unit of the market cap's
       currency). A ratio the nightly left blank (negative book, EV for a bank) stays blank. A row written before
       z187 (no anchors) scales its P/B with the price and keeps its EV ratios. Returns 'anchored' / 'scaled' /
       'split' / ''."""
    if not (old_px and new_px and old_px > 0 and new_px > 0):
        return ""
    k = new_px / old_px
    if split_like(k):
        return "split"
    get = lambda col: _num(pulled.get(col, r.get(col)))
    mc = get("marketcap")
    if mc and mc > 0:
        mc = mc * k
        _set(r, "marketcap", fmt_num(round(mc)))
    pe = get("pe")
    if pe and pe > 0:
        _set(r, "pe", fmt_num(pe * k))
    dy = get("dividend_yield")
    if dy and dy > 0:
        _set(r, "dividend_yield", fmt_num(dy / k))
    fxq = _num(r.get("fxQuote"))
    mc_usd = mc * fxq if (mc and mc > 0 and fxq and fxq > 0) else None
    if mc_usd is None:
        pb = get("priceToBook")
        if pb and pb > 0:
            _set(r, "priceToBook", fmt_num(pb * k))
        return "scaled"
    book, rev = _num(r.get("bookUSD")), _num(r.get("revenueUSD"))
    ebitda, nd = _num(r.get("ebitdaUSD")), _num(r.get("netDebtUSD"))
    has = lambda col: str(pulled.get(col, r.get(col)) or "").strip() != ""
    if book and book > 0 and has("priceToBook"):
        _set(r, "priceToBook", fmt_num(mc_usd / book))
    if rev and rev > 0 and has("priceToSales"):
        _set(r, "priceToSales", fmt_num(mc_usd / rev))
    if nd is not None:
        ev = mc_usd + nd
        if rev and rev > 0 and has("evToRevenue"):
            _set(r, "evToRevenue", fmt_num(ev / rev))
        if ebitda and ebitda > 0 and has("evToEbitda"):
            _set(r, "evToEbitda", fmt_num(ev / ebitda))
    return "anchored"


def _set(r, col, val):
    """Write a fresh pulled value. If a human (XTRAPP) override owns this field,
    the override stays in place and the fresh value goes to _pulled - which is
    what human_corrections.py expects (it re-applies right after this step)."""
    pulled = r.get("_pulled") if isinstance(r.get("_pulled"), dict) else None
    if pulled is not None and col in pulled:
        pulled[col] = val
    else:
        r[col] = val


def is_24_7(t):
    """z281: crypto (BTC-USD, ETH-USD, SOL-USD ...) trades every day; Yahoo's daily bars for it are UTC days."""
    return str(t or "").upper().endswith("-USD")


def _group(t):
    """z281: tickers that share a trading calendar, to see a day missing from one ticker's bars."""
    t = str(t or "").upper()
    if t.endswith("=X"):
        return "fx"
    if t.endswith("=F") or t.endswith(".NYB"):
        return "fut"
    if t.startswith("^"):
        return "idx"
    m = re.search(r"\.([A-Z]{1,3})$", t)
    return "." + m.group(1) if m else "us"


def _sessions(bars):
    """z281: per group, the dates at least SESSION_SHARE of its tickers (with 2+ bars) have a bar on. Crypto is left
    out - its sessions are calendar days."""
    count, n = {}, {}
    for t, b in bars.items():
        if is_24_7(t) or not b or len(b) < 2:
            continue
        g = _group(t)
        n[g] = n.get(g, 0) + 1
        per = count.setdefault(g, {})
        for d in {x[0] for x in b}:
            per[d] = per.get(d, 0) + 1
    return {g: {d for d, k in per.items() if k >= SESSION_SHARE * n[g]} for g, per in count.items()}


_HIST = {}


def history_closes(t):
    """z281: {date: close} from the book's own data/history/<T>.json - read only for a ticker whose bars miss a session,
    once a pass. {} when the file is missing or unreadable."""
    if t in _HIST:
        return _HIST[t]
    out = {}
    try:
        raw = json.loads((HISTORY_DIR / f"{t}.json").read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = next((raw[k] for k in (t, "history", "prices", "data") if isinstance(raw.get(k), list)), [])
        for e in raw if isinstance(raw, list) else []:
            if not isinstance(e, dict):
                continue
            d = str(e.get("date") or e.get("Date") or "")[:10]
            c = _num(e.get("close") if e.get("close") is not None else e.get("price"))
            if len(d) == 10 and c is not None and c > 0:
                out[d] = c
    except Exception:
        out = {}
    _HIST[t] = out
    return out


def _day(d):
    return datetime.strptime(str(d)[:10], "%Y-%m-%d").date()


def _early_utc_day(now):
    """z281: within DAY_GRACE_MIN minutes after 00:00 UTC - when Yahoo's batch is often still missing the day that ended."""
    u = now.astimezone(timezone.utc)
    return u - datetime(u.year, u.month, u.day, tzinfo=timezone.utc) <= timedelta(minutes=DAY_GRACE_MIN)


def bar_is_current(t, d, r, now):
    """z281: '' when the bar dated d may be written to row r at `now`, else why not ('older' / 'not today')."""
    seen = str(r.get("bar_date") or "")[:10]
    if seen and str(d) < seen:
        return "older"            # the row already shows a newer bar: the batch left the newest day out
    if is_24_7(t):
        today = now.astimezone(timezone.utc).date()
        dd = _day(d)
        if dd < today and not (dd == today - timedelta(days=1) and _early_utc_day(now)):
            return "not today"
    return ""


def previous_close(t, b, sessions, seen="", seen_prev=""):
    """z281: (close, date, how) of the session before the newest bar b[-1]. how: 'bars' / 'history' (the batch left that
    day out, the book's history has it) / 'none' (that session's close isn't known yet) / 'kept' (z283: the row's own
    closeyest, which an earlier pass of this same session established) / 'one-bar' (the caller keeps the row's closeyest,
    as before). A session is known to be missing when it is crypto's calendar day before, when most of the ticker's group
    has a bar on it, when the row itself showed it (`seen`, its bar_date) - the 00:00 UTC batch can leave the day that
    just ended out for a whole group (all of FX) - or (z283) when it is the previous session the row already holds for
    this same bar (`seen_prev`, its closeyest_date): TRAPP2-1's US indices on 12-23 - the batch left 12-22 out again on
    later passes, so the bar before it (12-21) was taken and ^IXIC showed -0.28 % while it was ~+0.8 %."""
    d = b[-1][0]
    if is_24_7(t):
        want = (_day(d) - timedelta(days=1)).isoformat()
        have = {x[0]: x[4] for x in b[:-1]}
        if want in have:
            return have[want], want, "bars"
        c = history_closes(t).get(want)
        if c is not None:
            return c, want, "history"
        return None, want, "none"
    if len(b) < 2:
        return None, None, "one-bar"
    pd = b[-2][0]
    shown = bool(seen) and pd < seen < d
    known = bool(seen_prev) and seen == d and pd < seen_prev < d       # z283
    if shown or known or any(pd < x < d for x in sessions.get(_group(t), ())):
        h = history_closes(t)
        traded = [x for x in h if pd < x < d]
        if traded:
            w = max(traded)
            return h[w], w, "history"
        if known:
            return None, seen_prev, "kept"   # z283: this session's previous close, as an earlier pass of it found it
        if shown:
            return None, seen, "none"        # it traded that session (the row showed it); its close isn't known yet
    return b[-2][4], pd, "bars"


def refresh(rows, bars, now_iso, stats=None, now=None):
    ok = 0
    stats = stats if stats is not None else {}
    now = now or datetime.fromisoformat(now_iso)
    sessions = _sessions(bars)
    held = stats.setdefault("held", [])
    for r in rows:
        t = str(r.get("ticker") or "")
        b = bars.get(t)
        if not b:
            continue
        d, o, h, lo, c, v = b[-1]
        why = bar_is_current(t, d, r, now)                    # z281
        if why:
            held.append(f"{t} {d} ({why})")
            continue
        prev, prev_date, src = previous_close(t, b, sessions, str(r.get("bar_date") or "")[:10],
                                              str(r.get("closeyest_date") or "")[:10])
        if src == "one-bar":
            prev, prev_date = _num(r.get("closeyest")), (str(r.get("closeyest_date") or "")[:10] or None)
        elif src == "kept":                                   # z283
            prev = _num(r.get("closeyest"))
            if not prev:
                src = "none"
        elif src == "none" and str(r.get("bar_date") or "")[:10] == str(d) and \
                str(r.get("closeyest_date") or "")[:10] == prev_date and _num(r.get("closeyest")):
            prev, src = _num(r.get("closeyest")), "kept"     # an earlier pass of this session had it
        if src == "none" and _early_utc_day(now):
            held.append(f"{t} {d} (previous close not known yet)")   # the last good row, at most ~35 minutes old
            continue
        if src in ("history", "none", "kept"):
            stats["prev_" + src] = stats.get("prev_" + src, [])
            stats["prev_" + src].append(t)
        pulled = r.get("_pulled") if isinstance(r.get("_pulled"), dict) else {}
        old_px = _num(pulled.get("price", r.get("price")))
        for col, val in (("price", fmt_num(c)), ("close", fmt_num(c)), ("priceopen", fmt_num(o)),
                         ("high", fmt_num(h)), ("low", fmt_num(lo))):
            _set(r, col, val)
        if v is not None:
            _set(r, "volume", fmt_num(v))
        if prev:
            _set(r, "closeyest", fmt_num(prev))
            _set(r, "change", fmt_num(c - prev))
            _set(r, "changepct", fmt_num((c - prev) / prev * 100))
            if prev_date:
                r["closeyest_date"] = prev_date
            else:
                r.pop("closeyest_date", None)
        elif src == "none":                                   # z281: unknown, not an older day's close
            for col in ("closeyest", "change", "changepct"):
                _set(r, col, "")
            r.pop("closeyest_date", None)
        how = reprice_valuation(r, pulled, old_px, c)         # z187: market cap + every ratio at the new price
        if how:
            stats[how] = stats.get(how, 0) + 1
        _set(r, "date", d)
        r["bar_date"] = str(d)[:10]                           # z281: the bar this price is from
        r["fetched_at"] = now_iso
        ok += 1
    return ok


def z281_summary(stats):
    """z281: one log line - rows held on their last good bar, previous closes taken from history or left blank."""
    parts = []
    held = stats.get("held") or []
    if held:
        parts.append(f"{len(held)} held on their last good bar ({', '.join(held[:8])}{' ...' if len(held) > 8 else ''})")
    for k, label in (("prev_history", "previous close from the book's history (a day missing in the batch)"),
                     ("prev_none", "previous close left blank (that day's close not known yet)"),
                     ("prev_kept", "previous close kept from this session's earlier pass")):
        v = stats.get(k) or []
        if v:
            parts.append(f"{label}: {', '.join(v[:8])}{' ...' if len(v) > 8 else ''}")
    return " · ".join(parts)


def sync_with_list(rows):
    """z195: bring master in line with data/tickers.txt (+ the book's reference tickers) - see the module note.
    Every book's list also carries dead symbols (acquired, delisted, typos: 2-46 a book on 11-19) that the nightly
    can't price, so "listed but no row" is not "new". One batched Yahoo request asks which of them trade at all; only a
    ticker with a fresh bar gets its row built (the book's fetch_quote). Returns (rows, added, dropped, unpriced).
    Any failure leaves the rows exactly as they were."""
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import fetch_data as fd                       # the book's own script: its list, its classifier, its row builder
        want = [str(t).upper() for t in fd.load_tickers() if t]
    except Exception as e:
        log(f"  list sync skipped ({type(e).__name__}: {str(e)[:120]})")
        return rows, [], [], []
    if not want:
        return rows, [], [], []
    wanted = set(want)
    have = {str(r.get("ticker") or "").upper() for r in rows}
    dropped = [str(r.get("ticker")) for r in rows if str(r.get("ticker") or "").upper() not in wanted]
    if dropped and (len(dropped) > max(3, SYNC_MAX_DROP * len(rows)) or len(wanted) < 0.5 * len(have)):
        log(f"  ⚠ list sync: {len(dropped)} rows are not in tickers.txt - too many for a fast pass, left for the nightly "
            f"({', '.join(dropped[:10])}{' …' if len(dropped) > 10 else ''})")
        dropped = []
    if dropped:
        gone = {t.upper() for t in dropped}
        rows = [r for r in rows if str(r.get("ticker") or "").upper() not in gone]
        log(f"  list sync: {', '.join(dropped)} left master (removed from tickers.txt; history and archives kept)")
    missing = [t for t in want if t not in have]
    added, unpriced = [], []
    if not missing:
        return rows, added, dropped, unpriced
    try:
        bars = _yahoo_download(missing)               # one batched request: which of them trade at all
    except Exception as e:
        log(f"  list sync: price check failed ({type(e).__name__}: {str(e)[:100]}) - next pass")
        return rows, added, dropped, missing
    today = datetime.now(timezone.utc).date()
    live = []
    for t in missing:
        b = bars.get(t)
        try:
            fresh = bool(b) and (today - datetime.strptime(b[-1][0], "%Y-%m-%d").date()).days <= 5
        except ValueError:
            fresh = False
        (live if fresh else unpriced).append(t)
    if live:
        try:
            fd.load_fx_rates(())
        except Exception as e:
            log(f"  list sync: FX rates unavailable ({type(e).__name__}) - a new non-USD row keeps its cross-currency ratios blank")
        cache = dict(fd.load_profile_cache())          # a copy: the profile cache file is the nightly's, never rewritten here
        for t in live[:SYNC_MAX_ADD]:
            try:
                row = fd.fetch_quote(t, cache)
            except Exception as e:
                log(f"  list sync: {t} failed ({type(e).__name__}: {str(e)[:100]}) - next pass")
                row = None
            if not row:
                unpriced.append(t)
                continue
            row.pop("_noProfile", None)
            row.setdefault("ticker", t)
            rows.append(row)
            added.append(t)
        if added:
            log(f"  list sync: {', '.join(added)} added from tickers.txt (row built like the nightly's)")
        if len(live) > SYNC_MAX_ADD:
            log(f"  list sync: {len(live) - SYNC_MAX_ADD} more new tickers follow on the next passes")
    if unpriced:
        log(f"  list sync: {len(unpriced)} listed ticker(s) with no row and no price - dead symbols, or a listing that "
            f"hasn't traded yet (asked again next pass): {', '.join(unpriced[:8])}{' …' if len(unpriced) > 8 else ''}")
    return rows, added, dropped, unpriced


def main():
    if not MASTER_JSON.exists():
        log("no data/master.json yet — run the full fetch")
        return 2
    rows = json.loads(MASTER_JSON.read_text())
    rows, added, dropped, _ = sync_with_list(rows)                       # z195
    tickers = [str(r.get("ticker")) for r in rows if r.get("ticker")]
    if not tickers:
        log("master.json has no tickers")
        return 2
    t0 = datetime.now(timezone.utc)
    bars = download(tickers)
    stats = {}
    ok = refresh(rows, bars, datetime.now(timezone.utc).isoformat(timespec="seconds"), stats)
    secs = (datetime.now(timezone.utc) - t0).total_seconds()
    log(f"refreshed {ok}/{len(rows)} rows in {secs:.0f}s · valuation re-priced: {stats.get('anchored', 0)} from USD anchors, "
        f"{stats.get('scaled', 0)} scaled (rows from before z187)"
        + (f" · {stats['split']} split-like moves left for the nightly" if stats.get("split") else "")
        + (f" · list sync: +{len(added)} -{len(dropped)}" if (added or dropped) else ""))
    z281 = z281_summary(stats)
    if z281:
        log(f"  z281: {z281}")
    if ok < MIN_OK * len(rows):
        log(f"fewer than {MIN_OK:.0%} priced — leaving files untouched, falling back to the full fetch")
        return 2                                  # (the full fetch reads tickers.txt itself: adds / removals land there)
    MASTER_JSON.write_text(json.dumps(rows, separators=(",", ":")))
    if MASTER_CSV.exists():
        with MASTER_CSV.open(encoding="utf-8") as f:
            header = next(csv.reader(f), None)
        if header:
            with MASTER_CSV.open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=header, extrasaction="ignore")
                w.writeheader()
                for r in rows:
                    # master.csv stays PURE-PULLED (the app layers corrections itself)
                    pulled = r.get("_pulled") if isinstance(r.get("_pulled"), dict) else {}
                    w.writerow({k: (pulled[k] if k in pulled else r.get(k, "")) for k in header})
    return 0


if __name__ == "__main__":
    sys.exit(main())
