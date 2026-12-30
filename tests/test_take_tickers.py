#!/usr/bin/env python3
"""z405 - pipeline/take_tickers.py against a small stand-in for GitHub (raw files + the contents API, which refuses a save made
from an older version of the file). No network. Every test runs the program itself, main() included, as the loop does."""
import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import re
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PIPE = ROOT / "pipeline"
sys.path.insert(0, str(PIPE))
import take_tickers as tt  # noqa: E402

OWNER, ME = "TheMostLocal", "TRAPP2-6"
SEED = "# TRAPP2-6 Tracked Tickers\n# One ticker per line.\n\nABEV\nAKO.A\nZVIA"              # like the real one: no line end after the last


class GitHub:
    """The files of every repo, and what was asked."""
    def __init__(self, files=None, before_put=None):
        self.files = {f"{b}/{tt.LIST}": "# list\n" + b.replace("-", "") + "X\n" for b in tt.BOOKS}
        self.files[f"{ME}/{tt.LIST}"] = SEED
        self.files["TRAPP2-BOT/data/bot_training_data.json"] = json.dumps({"openPositions": [{"ticker": "KO"}]})
        self.files["TRAPP2-BOT/data/floor/floor.json"] = json.dumps({"members": [{"id": "VAL", "book": None}, {"id": "VINCE", "book": {"file": "data/floor/books/VINCE.json"}}]})
        self.files["TRAPP2-BOT/data/floor/books/VINCE.json"] = json.dumps({"trades": [{"ticker": "FNB", "status": "open"}, {"ticker": "OLD", "status": "closed"}]})
        self.files.update(files or {})
        self.before_put, self.asked, self.puts, self.fail = list(before_put or []), [], [], None

    def sha(self, path):
        return hashlib.sha1(self.files[path].encode()).hexdigest()

    def list(self, book=ME):
        return self.files[f"{book}/{tt.LIST}"]


def server(gh):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def out(self, code, body):
            body = body if isinstance(body, bytes) else body.encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def path_of(self):
            p = self.path.split("?")[0]
            m = re.match(rf"^/repos/{OWNER}/([^/]+)/contents/(.+)$", p)
            if m:
                return "api", f"{m.group(1)}/{m.group(2)}"
            m = re.match(rf"^/{OWNER}/([^/]+)/main/(.+)$", p)
            return ("raw", f"{m.group(1)}/{m.group(2)}") if m else ("?", p)

        def do_GET(self):
            kind, path = self.path_of()
            gh.asked.append((kind, path))
            if path not in gh.files:
                return self.out(404, "Not Found")
            if kind == "raw":
                return self.out(200, gh.files[path])
            if self.headers.get("Authorization") != "Bearer t0ken":
                return self.out(401, "{}")
            c = base64.encodebytes(gh.files[path].encode()).decode()          # GitHub breaks it into lines, too
            return self.out(200, json.dumps({"content": c, "sha": gh.sha(path)}))

        def do_PUT(self):
            kind, path = self.path_of()
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            gh.puts.append(body)
            if gh.before_put:
                gh.before_put.pop(0)(gh, path)
            if gh.fail:
                code, lands = gh.fail.pop(0) if isinstance(gh.fail, list) and gh.fail else (None, None)
                if code:
                    return self.out(code, "{}")
                if lands:                                                   # the save lands, its answer never arrives
                    gh.files[path] = base64.b64decode(body["content"]).decode()
                    self.close_connection = True
                    self.connection.close()
                    return None
            if body["sha"] != gh.sha(path):
                return self.out(409, "{}")
            assert body["branch"] == "main" and body["message"].endswith("[skip ci]") and "@" in body["committer"]["email"]
            gh.files[path] = base64.b64decode(body["content"]).decode()
            return self.out(200, "{}")
    s = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    return s


def decisions(rows=None, earlier=None):
    return json.dumps({"_schema": tt.SCHEMA, "decisions": rows or {}, **({"earlier": earlier} if earlier else {})})


def yes(book=ME, at="2026-12-30T22:20:11.000Z", **more):
    return {"answer": "accepted", "at": at, "book": book, **more}


def run(gh, book=ME, here=None, **env):
    """The program as the loop starts it -> (exit code, what it said). here: the loop's own copy of the list (default: the same as GitHub's)."""
    s = server(gh)
    base = f"http://127.0.0.1:{s.server_port}"
    old = dict(os.environ)
    os.environ.update({"GITHUB_REPOSITORY": f"{OWNER}/{book}", "GH_TOKEN": "t0ken", "GITHUB_REF_NAME": "main", "GITHUB_API_URL": base, "RAW_URL": base, **{k: v for k, v in env.items() if v is not None}})
    for k in [k for k, v in env.items() if v is None]:
        os.environ.pop(k, None)
    said = io.StringIO()
    sleep, tt.time.sleep = tt.time.sleep, lambda *_: None
    local = tt.LOCAL
    with tempfile.TemporaryDirectory() as d:
        tt.LOCAL = Path(d) / "tickers.txt"
        text = gh.files.get(f"{book}/{tt.LIST}") if here is None else here
        if text is not None:
            tt.LOCAL.write_text(text, encoding="utf-8")
        try:
            with contextlib.redirect_stdout(said):
                rc = tt.main()
        finally:
            os.environ.clear()
            os.environ.update(old)
            tt.LOCAL, tt.time.sleep = local, sleep
            s.shutdown()
            s.server_close()
    return rc, said.getvalue()


D = "TRAPP2-ANALYTICS/data/intake/decisions.json"


def test_an_accepted_ticker_becomes_the_last_line():
    gh = GitHub({D: decisions({"SKHY": yes(), "CTAS": yes("TRAPP2-5"), "LOW": {"answer": "declined", "at": "2026-12-30T22:00:00Z"}, "NOPE": {"answer": "declined", "at": "2026-12-30T22:00:00Z", "book": ME}, "HD": yes(addedTo="TRAPP2-6", addedOn="2026-12-30"),
                               "ADSK": yes(at="2026-12-30T21:00:00Z"), "WAY TOO; LONG": yes(), "BF-B": yes(at="2026-12-31T01:00:00Z"), "NOBOOK": yes(None)})})
    rc, said = run(gh)
    assert rc == 10, said
    assert gh.list() == SEED + "\nADSK  # accepted in Review 2026-12-30 (z405)\nSKHY  # accepted in Review 2026-12-30 (z405)\nBF-B  # accepted in Review 2026-12-31 (z405)\n", gh.list()
    assert gh.puts[0]["message"] == "tickers: + ADSK, SKHY, BF-B (accepted in Review) [skip ci]" and len(gh.puts) == 1
    assert "TRAPP2-6 lists 6 now" in said
    assert all(gh.list(b) == "# list\n" + b.replace("-", "") + "X\n" for b in tt.BOOKS if b != ME)
    # the next pass: the list has them, so not even the API is asked, whether or not the job behind Review has noted it
    gh.asked.clear()
    rc, said = run(gh)
    assert (rc, said) == (0, "") and gh.asked == [("raw", D)], (rc, said, gh.asked)


def test_nothing_to_do_costs_one_small_read():
    for doc in (decisions({"CTAS": yes("TRAPP2-5")}), decisions(), "not json", "[]", json.dumps({"_schema": "other", "decisions": {"SKHY": yes()}}), None):
        gh = GitHub({D: doc} if doc is not None else {})
        rc, said = run(gh)
        assert rc == 0 and not gh.puts and [a for a in gh.asked if a[0] == "api"] == [] and len(gh.asked) == 1 and said == "", (doc, said, gh.asked)
    for env in ({"TAKE_TICKERS": "0"}, {"GH_TOKEN": None}, {"book": "TRAPP2-1"}, {"book": "TRAPP2-ANALYTICS"}):
        gh = GitHub({D: decisions({"SKHY": yes()})})
        assert run(gh, **env)[0] == 0 and gh.asked == [], env
    gh = GitHub({D: decisions({"SKHY": yes()})})
    rc, said = run(gh, TAKE_DRY="1")
    assert rc == 0 and not gh.puts and "dry run: tickers: + SKHY" in said and gh.list() == SEED


def test_his_own_save_in_the_same_minute_wins():
    """He pastes two lines while the job is about to save: GitHub refuses the older version, the job starts again from his."""
    def paste(gh, path):
        gh.files[path] += "\nAAA\nBBB\n"
    gh = GitHub({D: decisions({"SKHY": yes()})}, before_put=[paste])
    rc, said = run(gh)
    assert rc == 10 and len(gh.puts) == 2, said
    assert gh.list() == SEED + "\nAAA\nBBB\nSKHY  # accepted in Review 2026-12-30 (z405)\n"
    # he pasted the very same ticker: nothing is left to do, and it isn't there twice
    gh = GitHub({D: decisions({"SKHY": yes()})}, before_put=[lambda g, p: g.files.__setitem__(p, g.files[p] + "\nSKHY")])
    rc, said = run(gh)
    assert rc == 0 and gh.list() == SEED + "\nSKHY" and len(gh.puts) == 1, said
    # GitHub keeps refusing: four tries, then the next pass
    gh = GitHub({D: decisions({"SKHY": yes()})}, before_put=[lambda g, p: g.files.__setitem__(p, g.files[p] + "\n")] * 9)
    rc, said = run(gh)
    assert rc == 0 and len(gh.puts) == tt.TRIES and "SKHY" not in gh.list() and "GitHub refused the change (409)" in said


def test_a_lost_answer_is_not_a_second_line():
    gh = GitHub({D: decisions({"SKHY": yes()})})
    gh.fail = [(None, True)]
    rc, said = run(gh)
    assert rc == 10 and len(gh.puts) == 1 and gh.list().count("SKHY") == 1, said
    gh = GitHub({D: decisions({"SKHY": yes()})})
    gh.fail = [(403, None)]
    rc, said = run(gh)
    assert rc == 0 and len(gh.puts) == 1 and gh.list() == SEED and "refused the change (403)" in said


def test_a_ticker_is_in_one_book_only():
    gh = GitHub({D: decisions({"SKHY": yes(), "BF-B": yes(), "ADSK": yes()}), "TRAPP2-3/data/tickers.txt": "ZM\nSKHY\n", "TRAPP2/data/tickers.txt": "BF.B  # both classes\n"})
    rc, said = run(gh)
    assert rc == 10 and tt.symbols(gh.list())[-1] == "ADSK" and "SKHY is on TRAPP2-3's list already" in said and "BF-B is on TRAPP2's list already" in said
    assert "SKHY" not in gh.list() and "BF" not in gh.list()
    gh = GitHub({D: decisions({"SKHY": yes()})})                                       # one list can't be read: 'in no book' isn't certain
    del gh.files["TRAPP2-4/data/tickers.txt"]
    rc, said = run(gh)
    assert rc == 0 and not gh.puts and "TRAPP2-4's list couldn't be read" in said


def test_never_more_than_800():
    full = "# list\n" + "\n".join(f"A{chr(65 + i // 26 // 26)}{chr(65 + i // 26 % 26)}{chr(65 + i % 26)}" for i in range(799))
    gh = GitHub({D: decisions({"SKHY": yes(at="2026-12-30T10:00:00Z"), "ADSK": yes(at="2026-12-30T11:00:00Z")}), f"{ME}/{tt.LIST}": full})
    rc, said = run(gh)
    assert rc == 10 and len(tt.symbols(gh.list())) == 800 and tt.symbols(gh.list())[-1] == "SKHY" and "room for 1 of 2" in said
    rc, said = run(gh)
    assert rc == 0 and len(gh.puts) == 1 and "room for 0 of 1" in said
    big = {f"Q{chr(65 + i // 26)}{chr(65 + i % 26)}": yes() for i in range(120)}
    gh = GitHub({D: decisions(big)})
    n = [run(gh)[0] and len(tt.symbols(gh.list())) for _ in range(4)]
    assert n == [53, 103, 123, 0], n                                                 # 50 at a time


BACK = [{"symbol": "SKHY", "answer": "accepted", "answeredAt": "2026-12-30T22:20:11Z", "until": "2026-12-31T14:00:00Z", "why": "put back"}]
LINE = "SKHY  # accepted in Review 2026-12-30 (z405)\n"


def test_taken_back_the_line_goes_again():
    gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": SEED + "\n" + LINE + "ADSK  # accepted in Review 2026-12-30 (z405)\n"})
    rc, said = run(gh)
    assert rc == 10, said
    assert gh.list() == SEED + "\n# SKHY  taken back in Review 2026-12-31 (z405)\nADSK  # accepted in Review 2026-12-30 (z405)\n", gh.list()
    assert gh.puts[0]["message"] == "tickers: - SKHY (taken back in Review) [skip ci]"
    rc, said = run(gh)                                                                 # and that is all: nothing on the next pass
    assert rc == 0 and len(gh.puts) == 1
    # accepted once more: a new line, and the old 'taken back' doesn't touch it
    gh.files[D] = decisions({"SKHY": yes(at="2026-12-31T20:00:00Z")}, BACK)
    rc, said = run(gh)
    assert rc == 10 and gh.list().endswith("\nSKHY  # accepted in Review 2026-12-31 (z405)\n") and tt.symbols(gh.list()).count("SKHY") == 1
    gh.files[D] = decisions({"SKHY": yes(at="2026-12-31T20:00:00Z", addedTo=ME)}, BACK)
    assert run(gh)[0] == 0
    # changed to no
    gh.files[D] = decisions({"SKHY": {"answer": "declined", "at": "2027-01-02T15:00:00Z"}}, BACK + [dict(BACK[0], until="2027-01-02T15:00:00Z", why="changed")])
    rc, said = run(gh)
    assert rc == 10 and "SKHY" not in tt.symbols(gh.list()) and "taken back in Review 2027-01-02" in gh.list()


def test_a_line_of_his_is_never_touched():
    for line in ("SKHY\n", "SKHY  # mine\n", "SKHY  # accepted in Review\n"):
        gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": SEED + "\n" + line})
        rc, said = run(gh)
        assert rc == 0 and not gh.puts, (line, said)
    gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": "SKHY  # mine\n" + LINE})     # both: only the job's own line goes
    assert run(gh)[0] == 10 and gh.list().startswith("SKHY  # mine\n# SKHY  taken back")
    # an accept of a later day than the 'taken back' is not its business either
    gh = GitHub({D: decisions(earlier=[dict(BACK[0], until="2026-12-29T14:00:00Z")]), f"{ME}/{tt.LIST}": SEED + "\n" + LINE})
    assert run(gh)[0] == 0 and not gh.puts


def test_a_held_company_stays_until_it_is_sold():
    for path, doc in (("TRAPP2-BOT/data/bot_training_data.json", {"openPositions": [{"ticker": "SKHY"}]}),
                      ("TRAPP2-BOT/data/floor/books/VINCE.json", {"trades": [{"ticker": "SKHY", "status": "open"}]}),
                      ("TRAPP2-BOT/data/floor/books/VINCE.json", {"trades": [{"ticker": "KO", "status": "open", "legs": [{"ticker": "SKHY"}]}]})):
        gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": SEED + "\n" + LINE, path: json.dumps(doc)})
        rc, said = run(gh)
        assert rc == 0 and not gh.puts and "a trader holds it" in said, (path, said)
    for path, doc in (("TRAPP2-BOT/data/bot_training_data.json", "{"), ("TRAPP2-BOT/data/floor/floor.json", "{}"), ("TRAPP2-BOT/data/floor/books/VINCE.json", None)):
        gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": SEED + "\n" + LINE})
        if doc is None:
            del gh.files[path]
        else:
            gh.files[path] = doc
        rc, said = run(gh)
        assert rc == 0 and not gh.puts and "isn't known" in said, (path, said)
    gh = GitHub({D: decisions(earlier=BACK), f"{ME}/{tt.LIST}": SEED + "\n" + LINE, "TRAPP2-BOT/data/floor/books/VINCE.json": json.dumps({"trades": [{"ticker": "SKHY", "status": "closed"}]})})
    assert run(gh)[0] == 10                                                            # sold since: now it goes


def test_an_add_and_a_take_back_in_one_save_and_windows_line_ends():
    text = "# TRAPP2-6\r\nABEV\r\nSKHY  # accepted in Review 2026-12-30 (z405)\r\nZVIA"
    gh = GitHub({D: decisions({"ADSK": yes(at="2026-12-31T15:00:00Z")}, BACK), f"{ME}/{tt.LIST}": text})
    rc, said = run(gh)
    assert rc == 10 and len(gh.puts) == 1, said
    assert gh.list() == "# TRAPP2-6\r\nABEV\r\n# SKHY  taken back in Review 2026-12-31 (z405)\r\nZVIA\r\nADSK  # accepted in Review 2026-12-31 (z405)\r\n", repr(gh.list())
    assert gh.puts[0]["message"] == "tickers: + ADSK (accepted in Review); - SKHY (taken back in Review) [skip ci]"


def test_an_old_copy_here_doesnt_matter():
    """The loop's own copy is a pass old: GitHub's is what is read and changed."""
    gh = GitHub({D: decisions({"SKHY": yes()}), f"{ME}/{tt.LIST}": SEED + "\nSKHY\n"})
    assert run(gh, here=SEED)[0] == 0 and not gh.puts
    gh = GitHub({D: decisions({"SKHY": yes()})})
    rc, said = run(gh, here="")
    assert rc == 10 and gh.list().startswith(SEED)


def _load(name):
    spec = importlib.util.spec_from_file_location(f"t_{name}", PIPE / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_every_reader_of_the_list_reads_the_line_as_the_plain_symbol():
    text = tt.edited(SEED, {"SKHY": "2026-12-30", "BF-B": "2026-12-30"}, {}) + "# LAZR  taken back in Review 2026-12-31 (z405)\n"
    want = {"ABEV", "AKO-A", "ZVIA", "SKHY", "BF-B"}
    with tempfile.TemporaryDirectory() as d:
        p = Path(d) / "tickers.txt"
        p.write_text(text, encoding="utf-8")
        import archive_gone
        assert want <= archive_gone.listed(p) and "LAZR" not in archive_gone.listed(p)
        seen = 0
        for name in ("fetch_history", "fetch_company_facts", "cleanup_history_orphans"):
            try:
                m = _load(name)
            except ImportError as e:                                                  # yfinance isn't installed for this check
                print(f"  ({name} not loaded here: {e})")
                continue
            m.TICKERS_FILE = p
            read = getattr(m, "load_tickers", None) or getattr(m, "load_valid", None)
            if read:
                got = {str(t).upper() for t in read()}
                assert want <= got and "LAZR" not in got and not any("#" in t or " " in t for t in got), (name, sorted(got)[:12])
                seen += 1
        assert seen >= 1, "no reader could be checked"
    assert set(tt.symbols(text)) == want


def test_the_loop_runs_it_before_the_quotes():
    loop = (PIPE / "intraday_loop.sh").read_text(encoding="utf-8")
    body = loop[loop.index("\none_pass() {"):loop.index("\n}", loop.index("\none_pass() {"))]
    assert body.index("take_tickers") < body.index("fetch_quotes_fast.py")
    own = re.search(r'^  OWN="([^"]+)"', loop, re.M).group(1)
    assert "tickers.txt" not in own, "the loop must never commit the list itself: its merges keep its own side"


if __name__ == "__main__":
    tests = [(k, v) for k, v in list(globals().items()) if k.startswith("test_") and callable(v)]
    for k, f in tests:
        f()
        print("ok  ", k)
    print(f"test_take_tickers: {len(tests)} passed")
