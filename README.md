# TRAPP2-CORE — the shared pipeline (z158)

One copy of every script the four book repos (TRAPP2, TRAPP2-1, TRAPP2-2, TRAPP2-3) used to carry byte-identical.
(z377: the books are TRAPP2, TRAPP2-1, TRAPP2-2, TRAPP2-3, TRAPP2-4, TRAPP2-5 and TRAPP2-6; at most 800 tickers each.)
Each book's workflows check this repo out at `_core/` and copy `pipeline/` over their own before running, so a fix
ships **once**. If this repo can't be checked out, the books fall back to their own copies — nothing stops.

Also here: **Alpaca market data** (`pipeline/alpaca_data.py`) — official US stock / ETF data, hundreds of symbols per
request. With the repo secrets `ALPACA_KEY_ID` / `ALPACA_SECRET_KEY` set in a book, its quotes and 5-minute bars come
from Alpaca (consolidated SIP to 16 minutes ago + IEX since) and Yahoo covers only what Alpaca doesn't (indices, FX,
futures, crypto, foreign listings, anything missing).

Book-specific scripts (`fetch_data.py`, `fetch_macro.py`, `fetch_financials.py`, `regime_certainty.py`,
`fetch_options.py`) stay in their books.

## What really overlays this repo (z271, checked 12-23)

Only each book's **intraday** workflow copies `pipeline/` over the book's own (`cp -r _core/pipeline/. pipeline/`); the
Nightly, 20-year history and company-facts workflows run the book's own copies. So a script the intraday loop runs
(`human_corrections.py` on every pass) must be the newest version **here**, or the intraday passes run an older one:
z239 changed the books' `human_corrections.py` (XTRAPP read through the API with `PRIVATE_READ_TOKEN`) but not this
copy, so every intraday pass ran the pre-z239 file until z271. Keep the shared scripts here equal to the books' newest
(`human_corrections.py`, `fetch_history.py`, `fetch_company_facts.py` + `company_identity.py` are as of z271).

**Merging a book PR while its loop runs (z279).** The overlay leaves the book's own copies of those scripts changed in the
running job. Until z279 a merge on GitHub that touched one of them (12-23, 12:54-12:59 ET: the books' PRs #6-#8,
`pipeline/fetch_history.py`) made every later sync of that job abort silently: each pass was rejected five times and the
book's GitHub data stood still until the job ended - TRAPP2 12:45-16:16 ET. Now `intraday_loop.sh` puts the book's
`pipeline/` back before each sync and the overlay after it (`pipeline_to_head`, `sync_origin`), says when a sync fails,
lands the pass over origin when no merge can be made (`own_over_origin`), and ends the job red when any pass's push
failed. `tests/test_loop_sync.sh` rebuilds the 12-23 case. Merging mid-session is safe again; the change takes effect at
each book's next intraday job.

**The 15-minute quotes never go back in time (z281).** At the 00:00 UTC pass Yahoo's 5-day batch often lacks the day
that just ended; `fetch_quotes_fast.py` wrote the older bar as the current price with a fresh `fetched_at` (12-24 SOL-USD
59.07 → 60.41, 12-22's close; BTC-USD 12-05 45,774 → 52,761; FX the same), and a day missing in the middle made the
previous close two sessions old (SOL-USD all of 12-23). Each row now carries `bar_date` (the bar its price is from) and
`closeyest_date` (the session of `closeyest`); a bar older than `bar_date` is not written, a crypto bar must be today's
(UTC), and the previous close is the session before - from the bars, else the book's `data/history/<T>.json`, else not
known yet (never an older day's: the row keeps its last good values for the first 20 minutes of the UTC day, then the
price is written with the change blank). A missing session is crypto's calendar day, a date most of the ticker's group
has, or the session the row itself showed (`bar_date`). Ordinary days are written exactly as before
(`tests/test_quotes_fast.py`). z283 (SR-82): a later pass of the same session whose batch drops the previous session
again keeps the close an earlier pass found (`closeyest_date`; history first, else the row's own) - TRAPP2-1's US indices
on 12-23 took 12-21's close on some passes (^IXIC -0.28 % on the tape while it was ~+0.8 %).

**An accepted ticker goes into its book's list by itself (z405).** Collin presses Accept in Review on a company the news
names and no book has; TRAPP2-ANALYTICS `pipeline/news_tickers.py` records it with the book it belongs in
(`data/intake/decisions.json`, the split's sector rule, at most 800 a book). Before its quotes, every pass of the loop runs
`pipeline/take_tickers.py`: a symbol meant for this book that no book lists becomes the last line of `data/tickers.txt`,
`SKHY  # accepted in Review 2026-12-30 (z405)`, and the same pass builds its row. Taken back in Review, the line is commented
out again (never deleted), unless a trader still holds the company. Only lines with the mark `(z405)` are ever changed: every
other line is Collin's. It writes through GitHub's API against the version it has just read, so a save of his in the same
minute always wins; the loop itself never commits the list. `TAKE_TICKERS=0` in a book's workflow turns it off,
`TAKE_DRY=1` only says what it would do. `tests/test_take_tickers.py`, case 7 of `tests/test_loop_sync.sh`.

**Every book keeps the exchange rates its Nightly needs (z408).** `fetch_data.py` in each book reads the book's own
`data/fx/rates.json` when there is one, else TRAPP2-1's on GitHub, which has been gone since 11-24: 226 foreign companies had no
price-to-book, price-to-sales or EV ratio from that day on (TRAPP2-4: 0 rows on 11-23, 176 on 11-25). The loop now runs
`pipeline/fx_rates.py` before the quotes. Every four hours it writes that file from TRAPP2-ANALYTICS `data/fx/official.json`
(the ECB's reference rates) and, for the few currencies that aren't in there, Yahoo's daily close. The books' own fallback in
`fetch_data.py` (`_close_of`) can't work for more than one currency at a time; fix it with the next change there.
`tests/test_fx_rates.py`.

## TRAPP2-1 (z271) — `t21/`

GitHub disabled TRAPP2-1 on 11-24, so no pull request reaches it. Its jobs run on the owner's laptop (the local runner,
`~/valuatio/runner`) from the 11-24 copy at `~/valuatio/TRAPP2-1`; the runner keeps this repository fresh on the laptop
(`valuatio core-update`, and by itself at 0340 ET). `t21/` is how a book fix reaches that copy:

```
valuatio core-update
python3 "$(find ~/valuatio -maxdepth 4 -path '*/t21/update.py' 2>/dev/null | head -1)"            # check only
python3 "$(find ~/valuatio -maxdepth 4 -path '*/t21/update.py' 2>/dev/null | head -1)" --apply    # replace what is behind
```

- `t21/updates.json` — each update: the script, the versions it replaces (`from`, git blob ids the books carried) and
  the newest version of the same lineage (`to` + its blob id); `with` = a file it needs beside it.
- `t21/known.json` — every version of every book / CORE `pipeline/` script since 10-01 (blob id → repo, first / last day).
- `t21/files/` — the `to` files that aren't already in `pipeline/` here (the TRAPP2 / TRAPP2-3 lineage, financials).
- `t21/update.py` — replaces a TRAPP2-1 script only when it is exactly a known `from`; anything else is left alone and
  named. Atomic, compile-checked, old copies in `TRAPP2-1/.t21-backup/<stamp>/`, `--undo`, `--diff FILE`. Writes
  `data/code_inventory.json` (blob ids, null closes in history, PRIVATE_READ_TOKEN set yes / no, the runner's jobs by
  name with their scripts and key names - never a value), which the runner publishes to the mirror.
- `t21/update.py --grant NAME` (z272) — gives a key from the runner's key file to the jobs that apply the XTRAPP
  corrections (for XTRAPP going private: `--grant PRIVATE_READ_TOKEN`, then `--apply`, then
  `systemctl --user restart valuatio-runner`). Only when the key file sets NAME, only where jobs.json already keeps key
  lists (it stops when that isn't clear), the runner's own `jobs` command must accept the file before and after (else
  it is put back); the old jobs.json is kept and `--undo` restores it. The inventory also carries jobs.json's outline
  (no values) and splits history nulls into the newest session's (the next fetch_history run fills them) and older ones.
- `t21/test_update.py` — run by `check.yml`: every payload is the version named, every `from` is a known book version,
  and **every known version of an updated script is classified** - a build that changes a shared script adds its new
  `to` (and moves the old one into `from`) or this check goes red.
- **z284 — the laptop runner runs TRAPP2-1's own copies, not CORE's.** Its jobs (valuatio-local z211) never overlay
  `pipeline/` (TRAPP2-1 has never written `data/intraday/feeds.json`, and its `fetch_quotes_fast.py` was the books'
  10-25 on-disk copy, which the books themselves never run), so a CORE fix reaches TRAPP2-1 only through an update here.
  z284 adds two: `pipeline/fetch_quotes_fast.py` (z281 / z283, with z187, z195, z273) and `pipeline/fetch_intraday_bars.py`
  (z273), each with `feeds.py`, `feeds.json` and `alpaca_data.py` beside it (`t21/files/*.a.*`, frozen at z283 - a later
  CORE change to them needs a new update). `intraday_loop.sh` stays TRAPP2-1's own: the runner runs one pass per slot and
  TRAPP2-1 has no git remote, so the z279 push handling doesn't apply there.

## Data inputs as swappable adapters (z273, build order #23)

`pipeline/feeds.json` is THE switch for where every book's quotes and 5-minute bars come from - TRAPP2, -2, -3, -4 on
GitHub (their intraday job copies `pipeline/` over the book's own) and TRAPP2-1 on the laptop runner through `t21/` (z284:
the runner runs TRAPP2-1's own copies, so it holds a frozen copy of this file - env `FEEDS_*` / `ALPACA_PLAN` overrides it). Each input has an
order of sources (`alpaca`, `yahoo`), a maximum age, and the fallback is simply the next source in the order.
`pipeline/feeds.py` reads it (most specific first: env `FEEDS_QUOTES` / `FEEDS_BARS` / `ALPACA_PLAN` > the book's
`config/feeds.json` > this file > built-in defaults = the behaviour before z273), and every pass writes what served
what to the book's `data/intraday/feeds.json` (served counts per source, errors, whether the fallback carried it, the
Alpaca plan and its delay).

- **Alpaca's paid real-time plan:** set `providers.alpaca.plan` to `"sip"` here (SIP to now, latest trade from SIP, no
  16-minute delay, no IEX request) - one line, merged once, every book follows at its next intraday start.
- **A source out for a while:** drop it from an input's `order` (e.g. `["yahoo"]`).
- **Not in this chip:** the nightly full fetch (`fetch_data.py`, book-specific), daily history (`fetch_history.py`),
  filings / fundamentals (TRAPP2-ANALYTICS, SEC first already), macro (TRAPP2-1, FRED) and QUANT (its own `QUANT_FEED`).
