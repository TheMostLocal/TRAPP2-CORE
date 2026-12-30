#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE       FILE PATH: pipeline/take_tickers.py
#
#  z405 - A TICKER COLLIN ACCEPTED IN REVIEW GOES INTO ITS BOOK'S LIST BY ITSELF (12-30: "I want this automatically added into
#  TRAPP2-6 is that possible?"). The news names a company no book has (z376), he presses Accept, and TRAPP2-ANALYTICS
#  pipeline/news_tickers.py records the answer with the book the company belongs in: data/intake/decisions.json (public). Until
#  now he then pasted the line himself. Every book's 15-minute loop (intraday_loop.sh) runs this before its quotes:
#
#    ADD      an accepted symbol whose 'book' is this repo and that no book lists yet -> a line at the end of data/tickers.txt:
#                 SKHY  # accepted in Review 2026-12-30 (z405)
#             Its row follows in the same pass once it trades (fetch_quotes_fast.py, z195), its profile and history at night.
#    TAKE BACK an answer he put back or changed to no in Review -> the line THIS job wrote is commented out, never deleted; its
#             files are set aside, not lost (archive_gone.py, z373). A line without the mark (z405) is his: it is never touched.
#             While a trader still holds the company the line stays, so the position keeps its price.
#
#  THE LIMITS: at most MAX_LINES (800, Collin 12-30) symbols in a list; "in no book" has to be certain, so a book whose list
#  can't be read stops the add until the next pass; a symbol has to look like a US listing; MAX_A_PASS lines at a time.
#  HOW IT WRITES: through GitHub's API with the version of the file it has just read, so the change lands only on that version.
#  When he saves the file himself in the same minute GitHub refuses this one and it starts again from his: no line of his can be
#  lost, and the loop's own merges never touch the list. The token is the job's own (contents: write), no new secret.
#
#    python pipeline/take_tickers.py          exit 0 nothing to do (or not now) · 10 the list on GitHub changed: sync, then quotes
#  Env: GITHUB_REPOSITORY (owner/repo) · GH_TOKEN · GITHUB_REF_NAME (main) · TAKE_TICKERS=0 off · TAKE_DRY=1 say it, don't write
#       GITHUB_API_URL / RAW_URL (tests). Standard library only; tests/test_take_tickers.py needs no network.
# ============================================================
import base64
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

MARK = "(z405)"
MAX_LINES = 800                       # Collin 12-30: "I think 800 should be max for a repo to hold"
MAX_A_PASS = 50
TRIES = 4
CHANGED = 10
BOOKS = ("TRAPP2", "TRAPP2-2", "TRAPP2-3", "TRAPP2-4", "TRAPP2-5", "TRAPP2-6")      # TRAPP2-1's list isn't on GitHub; news_tickers.py checks it
LIST = "data/tickers.txt"
LOCAL = Path(__file__).resolve().parent.parent / "data" / "tickers.txt"
SYMBOL = re.compile(r"^[A-Z]{1,5}(?:-[A-Z])?$")
DAY = re.compile(r"^\d{4}-\d{2}-\d{2}")
SCHEMA = "valuatio-ticker-decisions/v1"


def log(msg):
    print(f"[take-tickers] {msg}", flush=True)


# ------------------------------------------------------------------------------------------------- the list ---
def norm(t):
    """BRK.B and BRK-B are one line (the books' own rule, z178)."""
    t = str(t or "").strip("\ufeff \t\r\n").upper()
    m = re.fullmatch(r"([A-Z]{1,5})\.([A-C]|V)", t)
    return f"{m.group(1)}-{m.group(2)}" if m else t


def symbols(text):
    """tickers.txt -> the symbols it lists, in order. '#' starts a comment."""
    out = {}
    for line in str(text or "").splitlines():
        s = norm(line.split("#", 1)[0])
        if s:
            out[s] = True
    return list(out)


def mine(text):
    """{symbol: the day it was accepted} for the lines this job wrote."""
    out = {}
    for line in str(text or "").splitlines():
        code, _, note = line.partition("#")
        s = norm(code)
        if s and note.rstrip().endswith(MARK):
            d = re.search(r"\d{4}-\d{2}-\d{2}", note)
            out[s] = d.group(0) if d else ""
    return out


def edited(text, add, drop):
    """The list with `add` {symbol: day} at its end and this job's lines for `drop` {symbol: day} commented out. Every other
    line, its order and its line ends stay as they are."""
    end = "\r\n" if "\r\n" in text else "\n"
    out = []
    for line in text.splitlines(keepends=True):
        code, _, note = line.partition("#")
        s = norm(code)
        if s in drop and note.rstrip().endswith(MARK):
            tail = line[len(line.rstrip("\r\n")):]
            line = f"# {s}  taken back in Review {drop[s]} {MARK}{tail}"
        out.append(line)
    text = "".join(out)
    if add:
        if text and not text.endswith(("\n", "\r")):
            text += end
        text += "".join(f"{s}  # accepted in Review {day} {MARK}{end}" for s, day in add.items())
    return text


# --------------------------------------------------------------------------------------------- what to change ---
def day_of(row, *keys):
    for k in keys:
        m = DAY.match(str((row or {}).get(k) or ""))
        if m:
            return m.group(0)
    return time.strftime("%Y-%m-%d", time.gmtime())


def wanted(doc, book):
    """decisions.json -> {symbol: day accepted} that belong in this book and are on no list yet."""
    out = {}
    rows = (doc or {}).get("decisions")
    for s, r in sorted((rows if isinstance(rows, dict) else {}).items(), key=lambda x: (str((x[1] or {}).get("at") or "") if isinstance(x[1], dict) else "", x[0])):
        if isinstance(r, dict) and r.get("answer") == "accepted" and r.get("book") == book and not r.get("addedTo") and SYMBOL.match(str(s)):
            out[s] = day_of(r, "at")
    return out


def withdrawn(doc, have):
    """{symbol: day} of this job's lines (have: {symbol: day accepted}) whose Accept no longer stands."""
    rows = (doc or {}).get("decisions")
    rows = rows if isinstance(rows, dict) else {}
    out = {}
    for e in (doc or {}).get("earlier") or []:
        s = str((e or {}).get("symbol") or "") if isinstance(e, dict) else ""
        if s in have and e.get("answer") == "accepted" and (rows.get(s) or {}).get("answer") != "accepted" and day_of(e, "until") >= have[s]:
            out[s] = max(out.get(s, ""), day_of(e, "until"))
    return out


# ------------------------------------------------------------------------------------------------- GitHub ---
def raw(repo, path, owner, may_be_missing=False):
    """A public file, or None. ('?t=' asks past the five minutes GitHub's servers may keep an older copy.)"""
    base = os.environ.get("RAW_URL") or "https://raw.githubusercontent.com"
    req = urllib.request.Request(f"{base}/{owner}/{repo}/main/{path}?t={int(time.time())}", headers={"User-Agent": "valuatio-take-tickers", "Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(req, timeout=12) as r:
            return r.read().decode("utf-8")
    except (OSError, ValueError, http.client.HTTPException) as e:     # no such file, a timeout, a file that isn't text
        if not (may_be_missing and getattr(e, "code", None) == 404):
            log(f"{repo}/{path}: {type(e).__name__}: {str(e)[:80]}")
        return None


def api(method, path, body=None):
    base = os.environ.get("GITHUB_API_URL") or "https://api.github.com"
    req = urllib.request.Request(f"{base}{path}", method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": f"Bearer {os.environ.get('GH_TOKEN', '')}", "Accept": "application/vnd.github+json",
                                          "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "valuatio-take-tickers", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read() or b"{}")


def held(owner):
    """Every symbol a trader of TRAPP2-BOT has open, or None when that can't be read: VAL's in the bot's journal, the others' in
    the books the floor file names."""
    def doc(path):
        return json.loads(raw("TRAPP2-BOT", path, owner) or "")
    out = set()
    try:
        for t in doc("data/bot_training_data.json")["openPositions"]:
            out.add(norm(t.get("ticker")))
        for m in doc("data/floor/floor.json")["members"]:
            path = (m.get("book") or {}).get("file")
            for t in (doc(path)["trades"] if path else []):
                if t.get("status") == "open":
                    out |= {norm(x.get("ticker")) for x in [t] + [g for g in t.get("legs") or [] if isinstance(g, dict)]}
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        log(f"the traders' positions couldn't be read ({type(e).__name__})")
        return None
    return out - {""}


def message(add, drop):
    def names(d):
        return ", ".join(list(d)[:8]) + (f" and {len(d) - 8} more" if len(d) > 8 else "")
    parts = ([f"+ {names(add)} (accepted in Review)"] if add else []) + ([f"- {names(drop)} (taken back in Review)"] if drop else [])
    return f"tickers: {'; '.join(parts)} [skip ci]"


def main():
    if os.environ.get("TAKE_TICKERS", "1") == "0":
        return 0
    owner, _, book = os.environ.get("GITHUB_REPOSITORY", "").partition("/")
    if book not in BOOKS or not os.environ.get("GH_TOKEN"):
        return 0
    text = raw("TRAPP2-ANALYTICS", "data/intake/decisions.json", owner, may_be_missing=True)          # written with the first answer
    try:
        doc = json.loads(text) if text else None
    except ValueError:
        doc = None
    if not isinstance(doc, dict) or doc.get("_schema") != SCHEMA:
        return 0                                                    # no answer was ever recorded, or the file can't be read now
    want = wanted(doc, book)
    try:                                                            # the loop's own copy, one pass old at most: usually nothing is left to do
        here = LOCAL.read_text(encoding="utf-8")
        if all(s in symbols(here) for s in want) and not withdrawn(doc, mine(here)):
            return 0
    except (OSError, ValueError):
        pass
    others, sent = None, False
    for k in range(TRIES):
        try:
            f = api("GET", f"/repos/{owner}/{book}/contents/{LIST}?ref={os.environ.get('GITHUB_REF_NAME') or 'main'}")
            now = base64.b64decode(f["content"]).decode("utf-8")
        except (OSError, KeyError, ValueError, http.client.HTTPException) as e:
            log(f"{LIST} couldn't be read ({type(e).__name__}: {str(e)[:80]}) - next pass")
            return 0
        have = symbols(now)
        add = {s: d for s, d in want.items() if s not in have}
        drop = withdrawn(doc, mine(now))
        if add and others is None:
            others = {}
            for b in BOOKS:
                if b != book:
                    t = raw(b, LIST, owner)
                    if t is None:
                        log(f"{b}'s list couldn't be read, so nothing is added in this pass: a ticker belongs in one book only")
                        others = None
                        break
                    others.update({s: b for s in symbols(t)})
        if add and others is None:
            add, want = {}, {}
        for s in [s for s in add if s in others] if add else []:
            log(f"{s} is on {others[s]}'s list already - not added here")
            del add[s]
        room = MAX_LINES - (len(have) - len(drop))
        if len(add) > max(0, room):
            log(f"{book} lists {len(have)} of at most {MAX_LINES}: room for {max(0, room)} of {len(add)}")
        add = dict(list(add.items())[:max(0, min(room, MAX_A_PASS))])
        if drop:
            open_ = held(owner)
            for s in [s for s in drop if open_ is None or s in open_]:
                log(f"{s} was taken back in Review, but " + ("a trader holds it: its line stays until the position is closed" if open_ is not None else "whether a trader holds it isn't known: next pass"))
                del drop[s]
        if not add and not drop:
            return CHANGED if sent else 0                            # sent: the answer to an earlier try was lost, the change wasn't
        new = edited(now, add, drop)
        gone = [s for s in have if s not in symbols(new) and s not in drop]                       # can't happen; a list is never written with a line lost
        if gone or len(symbols(new)) > max(MAX_LINES, len(have)):
            log(f"::warning::the new list failed its own check ({len(have)} -> {len(symbols(new))}) - nothing written")
            return 0
        say = message(add, drop)
        if os.environ.get("TAKE_DRY") == "1":
            log(f"dry run: {say}")
            return 0
        try:
            api("PUT", f"/repos/{owner}/{book}/contents/{LIST}", {"message": say, "content": base64.b64encode(new.encode("utf-8")).decode("ascii"), "sha": f["sha"],
                                                                  "branch": os.environ.get("GITHUB_REF_NAME") or "main",
                                                                  "committer": {"name": "github-actions[bot]", "email": "41898282+github-actions[bot]@users.noreply.github.com"}})
        except urllib.error.HTTPError as e:
            if e.code in (409, 422) and k < TRIES - 1:              # the file or the branch moved since it was read: again, from the new one
                time.sleep(1 + 2 * k)
                continue
            log(f"::warning::GitHub refused the change ({e.code}) - next pass")
            return 0
        except (OSError, ValueError, http.client.HTTPException) as e:        # no answer: it may have landed, so look again
            log(f"no answer from GitHub ({type(e).__name__}) - looking again")
            sent = True
            time.sleep(1 + 2 * k)
            continue
        log(f"{say.replace(' [skip ci]', '')} · {book} lists {len(symbols(new))} now")
        return CHANGED
    return 0


if __name__ == "__main__":
    sys.exit(main())
