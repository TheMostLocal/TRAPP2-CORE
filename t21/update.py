#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE
#  >>> FILE PATH:   t21/update.py
#
#  z271 - TRAPP2-1 ON THE SAME SCRIPTS AS THE OTHER BOOKS. GitHub disabled TRAPP2-1 on 11-24, so no pull request can
#  reach it: its jobs run on the owner's laptop (the local runner, ~/valuatio/runner) from the 11-24 copy of the
#  repository (~/valuatio/TRAPP2-1). The runner keeps THIS repository fresh on the laptop (`valuatio core-update`,
#  and by itself at 0340 ET), so TRAPP2-CORE is the way a fix reaches TRAPP2-1. This script is the bridge:
#
#      python3 update.py                 check only - which TRAPP2-1 scripts are behind; nothing is changed
#      python3 update.py --apply         replace the scripts that are behind (the old copies are kept)
#      python3 update.py --undo [STAMP]  put back the copies kept by the last (or that) --apply
#      python3 update.py --diff FILE     what --apply would change in one file, e.g. pipeline/fetch_history.py
#      python3 update.py --grant NAME    which runner jobs.json entries would get the key NAME (with --apply: give it)
#
#  Rules (t21/updates.json):
#    - a TRAPP2-1 script is replaced only when it is byte-for-byte a version the GitHub books carried ('from': git blob
#      ids; t21/known.json lists every version of every book / CORE script since 10-01), and only by the newest version
#      of the same lineage ('to'), whose blob id is checked before it is written;
#    - a script that matches no known version is left as it is and named (it may hold TRAPP2-1's own changes);
#    - a file an update needs beside it ('with', e.g. company_identity.py) is added only when it is missing or already
#      that version; otherwise the update waits;
#    - each write is atomic and compile-checked (put back if it doesn't compile); the old copies go to
#      TRAPP2-1/.t21-backup/<UTC stamp>/ - never deleted by this script; a script is never added that no update names.
#  Every run writes data/code_inventory.json in TRAPP2-1: git blob ids and line counts of its pipeline scripts and
#  which book version each one is, the updates' state, history files whose newest rows have no close, whether the
#  runner's key file sets PRIVATE_READ_TOKEN (yes / no - never the value), and the runner's jobs by name with the
#  scripts and key NAMES they use. No paths outside the two repositories, no values. The runner publishes it with
#  the rest of data/ (at 0340 ET, or now with `valuatio publish`), so the build chats can read TRAPP2-1's code state.
#  z272 - the inventory also carries jobs.json's outline (its structure with every value that isn't a script path, a key
#  name, a number, a time or a short word replaced by "…"), and history nulls are split into the newest session's (the
#  next fetch_history run fills them) and older ones (Yahoo has no close for them). --grant NAME gives a key from the
#  runner's key file to the jobs that apply the XTRAPP corrections (human_corrections.py, fetch_company_facts.py,
#  intraday_loop.sh): only when the key file sets NAME, only where jobs.json's own key lists live (it stops when that
#  isn't clear), the runner's own `jobs` command must accept the file before and after (else it is put back), the old
#  jobs.json is kept with the other copies and --undo puts it back. Then restart the runner so it reads it.
#  Options: --repo PATH (default $T21_REPO or ~/valuatio/TRAPP2-1), --runner PATH (default $T21_RUNNER or
#  ~/valuatio/runner), --no-inventory, --json (print the inventory). Stdlib only; Python 3.8+.
# ============================================================
import argparse
import difflib
import hashlib
import json
import math
import os
import py_compile
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

VERSION = "z272"
HERE = Path(__file__).resolve().parent
CORE = HERE.parent
BACKUP_DIR = ".t21-backup"
INVENTORY = "data/code_inventory.json"
SCRIPT_RE = re.compile(r"(?:ext:[A-Za-z0-9_.-]+/)?(?:pipeline|quant|scripts|tests)/[A-Za-z0-9_./-]+\.(?:py|sh)")
KEY_NAME_RE = re.compile(r"^[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+$")          # FRED_API_KEY - names only: always an underscore
CORRECTIONS = ("human_corrections.py", "intraday_loop.sh", "fetch_company_facts.py")
WORD_RE = re.compile(r"\d{1,2}:\d{2}|\*:\d{2}|[A-Za-z][A-Za-z-]{0,19}(?:,[A-Za-z][A-Za-z-]{0,19})*")  # times, tz, days, lanes


# ---------------------------------------------------------------- small helpers
def blob_id(data):
    """git's id for a file's bytes (git hash-object)."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def now_utc():
    return datetime.now(timezone.utc)


def short(b):
    return (b or "")[:10]


def tilde(p):
    """A path for the owner's own terminal, with the home folder as ~ (never written to the inventory)."""
    p = str(p)
    home = str(Path.home())
    return "~" + p[len(home):] if p == home or p.startswith(home + os.sep) else p


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def write_atomic(path, data, mode=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".t21-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if mode is not None:
            os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def compiles(path):
    """(ok, why). Python through py_compile (the .pyc goes to a temp folder, never into the repository); shell through
    `bash -n` when bash is there; anything else is taken as it is."""
    path = Path(path)
    if path.suffix == ".py":
        with tempfile.TemporaryDirectory() as td:
            try:
                py_compile.compile(str(path), cfile=os.path.join(td, "x.pyc"), doraise=True)
                return True, ""
            except py_compile.PyCompileError as e:
                return False, str(e).strip().splitlines()[-1][:200]
    if path.suffix == ".sh" and shutil.which("bash"):
        r = subprocess.run(["bash", "-n", str(path)], capture_output=True, text=True)
        return r.returncode == 0, (r.stderr or "").strip()[:200]
    return True, ""


# ---------------------------------------------------------------- the tables
def load_tables(core=CORE):
    updates = load_json(core / "t21" / "updates.json", {}) or {}
    known = (load_json(core / "t21" / "known.json", {}) or {}).get("files", {})
    return updates, known


def known_label(known, rel, blob):
    """'TRAPP2 10-28..12-22, TRAPP2-3 10-28..12-22' for a known version, else None."""
    ent = (known.get(rel) or {}).get(blob)
    if not ent:
        return None
    return ", ".join(f"{repo} {a[5:]}..{b[5:]}" for repo, (a, b) in sorted(ent.items()))


def payload(core, rel, want_blob):
    """The bytes of a 'to' file in TRAPP2-CORE, or (None, why) when it's missing or not the version the table names."""
    p = core / rel
    if not p.is_file():
        return None, f"payload {rel} is missing from TRAPP2-CORE"
    data = p.read_bytes()
    if blob_id(data) != want_blob:
        return None, f"payload {rel} is {short(blob_id(data))}, the table names {short(want_blob)} - run `valuatio core-update`"
    return data, ""


def assess(repo, core, updates, known):
    """One row per update: state current / behind / unknown / missing / blocked / payload, with what --apply would do."""
    rows = []
    for u in updates.get("updates", []):
        rel = u["file"]
        f = repo / rel
        row = {"id": u["id"], "file": rel, "what": u.get("what", ""), "needs": u.get("needs")}
        if not f.is_file():
            row.update(state="missing", note="not in TRAPP2-1 - nothing to update")
            rows.append(row)
            continue
        data = f.read_bytes()
        b = blob_id(data)
        b_lf = blob_id(data.replace(b"\r\n", b"\n")) if b"\r\n" in data else b
        row.update(blob=b, lines=data.count(b"\n"), crlf=b != b_lf)
        cur = [ln for ln in u["lineages"] if ln["blob"] in (b, b_lf)]
        frm = [ln for ln in u["lineages"] if b in ln["from"] or b_lf in ln["from"]]
        if cur:
            row.update(state="current", lineage=cur[0]["name"])
        elif frm:
            ln = frm[0]
            data_to, why = payload(core, ln["to"], ln["blob"])
            row.update(lineage=ln["name"], to=ln["to"], to_blob=ln["blob"], was=known_label(known, rel, b) or
                       known_label(known, rel, b_lf))
            if data_to is None:
                row.update(state="payload", note=why)
            else:
                withs, blocked = [], None
                for w in u.get("with", []):
                    wf = repo / w["file"]
                    wdata, wwhy = payload(core, w["to"], w["blob"])
                    if wdata is None:
                        blocked = wwhy
                        break
                    if wf.is_file():
                        wb = blob_id(wf.read_bytes())
                        if wb == w["blob"]:
                            continue
                        blocked = (f"{w['file']} is in TRAPP2-1 as {short(wb)}, a version the books never had - "
                                   f"left for a look (python3 update.py --diff {w['file']})")
                        break
                    withs.append(w)
                if blocked:
                    row.update(state="blocked", note=blocked)
                else:
                    row.update(state="behind", adds=[w["file"] for w in withs])
        else:
            row.update(state="unknown", was=known_label(known, rel, b),
                       note="a version the books never had (TRAPP2-1's own changes?) - left as it is")
        rows.append(row)
    return rows


# ---------------------------------------------------------------- apply / undo
def apply(repo, core, updates, rows, stamp, log=print):
    """Replace every 'behind' script (and add its 'with' files); returns the rows with state updated / failed."""
    todo = [r for r in rows if r["state"] == "behind"]
    if not todo:
        return rows, None
    bdir = repo / BACKUP_DIR / stamp
    by_id = {u["id"]: u for u in updates.get("updates", [])}
    manifest = {"at": stamp, "by": f"t21/update.py {VERSION}", "files": []}
    for r in todo:
        u = by_id[r["id"]]
        writes = [(r["file"], r["to"], r["to_blob"])]
        writes += [(w["file"], w["to"], w["blob"]) for w in u.get("with", []) if w["file"] in r.get("adds", [])]
        done = []
        ok, why = True, ""
        for rel, src, want in writes:
            dst = repo / rel
            new, why = payload(core, src, want)
            if new is None:
                ok = False
                break
            old = dst.read_bytes() if dst.is_file() else None
            mode = dst.stat().st_mode & 0o777 if old is not None else 0o644
            if old is not None:
                write_atomic(bdir / rel, old, mode)
            write_atomic(dst, new, mode)
            done.append((rel, old, mode))
            good, cwhy = compiles(dst)
            if not good or blob_id(dst.read_bytes()) != want:
                ok, why = False, f"{rel} did not compile: {cwhy}" if not good else f"{rel} read back as another version"
                break
        if not ok:
            for rel, old, mode in reversed(done):          # put the update back as a whole
                if old is None:
                    try:
                        (repo / rel).unlink()
                    except OSError:
                        pass
                else:
                    write_atomic(repo / rel, old, mode)
            r.update(state="failed", note=why + " - put back as it was")
            log(f"  ✗ {r['id']:<10} {r['file']}: {r['note']}")
            continue
        for rel, old, _ in done:
            manifest["files"].append({"file": rel, "before": blob_id(old) if old is not None else None,
                                      "after": blob_id((repo / rel).read_bytes()), "update": r["id"]})
        r.update(state="updated", blob=r["to_blob"])
        added = f" (+ {', '.join(r['adds'])})" if r.get("adds") else ""
        log(f"  ✓ {r['id']:<10} {r['file']} → {short(r['to_blob'])} ({r['lineage']}){added}")
    if manifest["files"]:
        write_atomic(bdir / "backup.json", (json.dumps(manifest, indent=1) + "\n").encode())
        return rows, bdir
    return rows, None


def undo(repo, stamp=None, log=print, runner=None):
    """Put back the files kept by one --apply (the newest, or STAMP). A file changed since that --apply is left alone."""
    root = repo / BACKUP_DIR
    sets = sorted(p for p in root.glob("*") if (p / "backup.json").is_file()) if root.is_dir() else []
    if stamp:
        sets = [p for p in sets if p.name == stamp]
    if not sets:
        log("  nothing to undo" + (f" (no backup {stamp})" if stamp else ""))
        return []
    bdir = sets[-1]
    man = load_json(bdir / "backup.json", {}) or {}
    if man.get("undone"):
        log(f"  {bdir.name} was already put back ({man['undone']})")
        return []
    out = []
    for ent in man.get("files", []):
        base = runner if ent.get("root") == "runner" else repo
        if base is None:
            log(f"  - {ent['file']}: the runner folder isn't known - left as it is")
            out.append((ent["file"], "skipped"))
            continue
        dst = base / ent["file"]
        cur = blob_id(dst.read_bytes()) if dst.is_file() else None
        if cur != ent["after"]:
            log(f"  - {ent['file']}: changed since {bdir.name} - left as it is")
            out.append((ent["file"], "skipped"))
            continue
        if ent["before"] is None:                          # a 'with' file the --apply added: set aside, not deleted
            write_atomic(bdir / "added" / ent["file"], dst.read_bytes())
            dst.unlink()
            log(f"  ↩ {ent['file']}: removed (it was added; a copy is in {BACKUP_DIR}/{bdir.name}/added/)")
        else:
            src = bdir / ("runner" if ent.get("root") == "runner" else "") / ent["file"]
            write_atomic(dst, src.read_bytes(), dst.stat().st_mode & 0o777)
            log(f"  ↩ {ent['file']} → {short(ent['before'])}")
        out.append((ent["file"], "restored"))
    man["undone"] = now_utc().strftime("%Y-%m-%dT%H:%M:%SZ")
    write_atomic(bdir / "backup.json", (json.dumps(man, indent=1) + "\n").encode())
    return out


# ---------------------------------------------------------------- inventory
ROW_RE = re.compile(rb'\{[^{}]*"date"\s*:\s*"\d{4}-\d{2}-\d{2}"[^{}]*\}')


def tail_rows(path, nbytes=4096, keep=10):
    """The newest rows of a data/history file without reading the whole file (they run to 300 KB)."""
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - nbytes))
            buf = f.read()
    except OSError:
        return []
    rows = []
    for m in ROW_RE.finditer(buf):
        try:
            rows.append(json.loads(m.group(0)))
        except ValueError:
            continue
    return rows[-keep:]


def _finite(x):
    try:
        return x is not None and math.isfinite(float(x))
    except (TypeError, ValueError):
        return False


def history_scan(repo, limit=20):
    """History files whose newest rows have a row with no close (z269's bug), and how many newest closes came from
    the day tape (z269's fill, src: tape). z272: 'newestOnly' = the only null is the file's newest row (the next
    fetch_history run fills it); 'older' = a null before that (Yahoo has had no close for it)."""
    hdir = repo / "data" / "history"
    files = sorted(hdir.glob("*.json")) if hdir.is_dir() else []
    bad, tape, newest_only, older = [], 0, 0, []
    for p in files:
        rows = tail_rows(p)
        nulls = [r.get("date") for r in rows if not _finite(r.get("close"))]
        tape += sum(1 for r in rows if r.get("src") == "tape")
        if nulls:
            bad.append({"file": p.name, "dates": nulls[-3:]})
            if rows and nulls == [rows[-1].get("date")]:
                newest_only += 1
            else:
                older.append({"file": p.name, "dates": [d for d in nulls if d != rows[-1].get("date")][-3:]})
    return {"files": len(files), "withNullClose": len(bad), "newestOnly": newest_only, "older": older[:limit],
            "examples": bad[:limit], "tapeRows": tape}


def walk_jobs(doc):
    """{job: {scripts, keys}} from the runner's jobs.json, whatever its exact shape: the scripts are strings that look
    like pipeline/… or ext:<Repo>/… paths; the keys are NAMES (CAPS with an underscore) used as dict keys or listed under
    a field whose name says key / secret / env - never a value."""
    if isinstance(doc, dict) and isinstance(doc.get("jobs"), (dict, list)):
        doc = doc["jobs"]
    if isinstance(doc, dict):
        items = [(k, v) for k, v in doc.items() if isinstance(v, (dict, list))]
    elif isinstance(doc, list):
        items = [((j.get("name") or j.get("id") or f"#{i}"), j) for i, j in enumerate(doc) if isinstance(j, dict)]
    else:
        return None
    out = {}
    for name, job in items:
        scripts, keys = set(), set()

        def rec(x, field=""):
            if isinstance(x, dict):
                for k, v in x.items():
                    if isinstance(k, str) and KEY_NAME_RE.match(k) and len(k) <= 48:
                        keys.add(k)
                    rec(v, str(k))
            elif isinstance(x, list):
                for v in x:
                    rec(v, field)
            elif isinstance(x, str):
                scripts.update(SCRIPT_RE.findall(x))
                if (KEY_NAME_RE.match(x) and len(x) <= 48 and
                        re.search(r"key|secret|env|token|cred|needs|as$", field, re.I)):
                    keys.add(x)
        rec(job)
        out[str(name)[:60]] = {"scripts": sorted(scripts)[:40], "keys": sorted(keys)[:40]}
    return out


def key_file_has(runner, name="PRIVATE_READ_TOKEN"):
    """(found a key file, sets NAME to something). Reads *.env files beside the runner, never prints or keeps a value."""
    cands = []
    for d in (runner, runner.parent, Path.home() / ".config" / "valuatio"):
        if d.is_dir():
            cands += [p for p in sorted(d.glob("*.env")) if p.is_file()]
    found, has = bool(cands), False
    pat = re.compile(r"^\s*(?:export\s+)?" + re.escape(name) + r"\s*=\s*(.*)$")
    for p in cands:
        try:
            for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
                m = pat.match(line)
                if m and m.group(1).strip().strip("'\"").strip():
                    has = True
        except OSError:
            continue
    return found, has


def outline(x, depth=0):
    """jobs.json's shape without its values: script paths, key names, numbers, booleans, times and short words stay;
    every other string becomes "…" (jobs.json holds no keys - they are in the key file - but nothing else is copied)."""
    if depth > 12:
        return "…"
    if isinstance(x, dict):
        return {str(k)[:48]: outline(v, depth + 1) for k, v in list(x.items())[:60]}
    if isinstance(x, list):
        return [outline(v, depth + 1) for v in x[:30]]
    if x is None or isinstance(x, (bool, int, float)):
        return x
    if isinstance(x, str):
        m = SCRIPT_RE.search(x)
        if m:
            return m.group(0) + (" …" if x.strip() != m.group(0) else "")
        if (KEY_NAME_RE.match(x) and len(x) <= 48) or WORD_RE.fullmatch(x):
            return x
        return "…"
    return "…"


def _dicts(x, path=()):
    if isinstance(x, dict):
        yield path, x
        for k, v in x.items():
            yield from _dicts(v, path + (k,))
    elif isinstance(x, list):
        for i, v in enumerate(x):
            yield from _dicts(v, path + (i,))


def _own_scripts(d):
    """Scripts a dict names in its own string values (a step like {"run": "pipeline/x.py", "keys": [...]})."""
    return [m for v in d.values() if isinstance(v, str) for m in SCRIPT_RE.findall(v)]


def _listed_scripts(d):
    """Scripts a dict names in its own lists of strings (a job like {"steps": ["pipeline/x.py", ...]})."""
    return [m for v in d.values() if isinstance(v, list) for s in v if isinstance(s, str) for m in SCRIPT_RE.findall(s)]


def _job_items(doc):
    """[(name, path, job)] the same way walk_jobs reads jobs.json."""
    base = ()
    if isinstance(doc, dict) and isinstance(doc.get("jobs"), (dict, list)):
        doc, base = doc["jobs"], ("jobs",)
    if isinstance(doc, dict):
        return [(str(k), base + (k,), v) for k, v in doc.items() if isinstance(v, dict)]
    if isinstance(doc, list):
        return [(str(j.get("name") or j.get("id") or f"#{i}"), base + (i,), j) for i, j in enumerate(doc) if isinstance(j, dict)]
    return []


def grant_plan(doc, name, targets=CORRECTIONS):
    """Where NAME goes so the jobs that apply the XTRAPP corrections get it: (field, [(job, path, 'add' | 'has')]) or
    (None, why). The field is the one jobs.json already uses for key lists (one name, or it stops); the level is where
    those lists already live - beside a step's own script ({"run": …, "keys": […]}) or on the job. It stops when a
    target sits where no key list can go (e.g. a plain string step while the lists live on steps)."""
    fields = {}
    for _, d in _dicts(doc):
        for k, v in d.items():
            if isinstance(v, list) and v and all(isinstance(s, str) and KEY_NAME_RE.match(s) for s in v):
                fields[k] = fields.get(k, 0) + 1
    if len(fields) != 1:
        return None, f"jobs.json keeps key lists under {sorted(fields) or 'no field'} - not one clear place"
    F = next(iter(fields))
    holders = [d for _, d in _dicts(doc) if isinstance(d.get(F), list)]
    step_level = all(_own_scripts(d) for d in holders)
    job_level = not any(_own_scripts(d) for d in holders)
    if not (step_level or job_level):
        return None, f"'{F}' lists sit both on steps and on jobs - not one clear place"
    plan = []
    for jname, jpath, job in _job_items(doc):
        if step_level:
            units = [(jpath + p, d) for p, d in _dicts(job) if any(s.endswith(targets) for s in _own_scripts(d))]
            strays = [s for s in _listed_scripts(job) if s.endswith(targets)]
            for _, d in _dicts(job):
                strays += [s for s in _listed_scripts(d) if s.endswith(targets)] if d is not job else []
            if strays and not units:
                return None, f"job '{jname}' runs {strays[0]} as a plain string step - add {name} there by hand"
        else:
            named = _own_scripts(job) + _listed_scripts(job) + [s for _, d in _dicts(job) for s in _own_scripts(d)]
            units = [(jpath, job)] if any(s.endswith(targets) for s in named) else []
        for p, d in units:
            plan.append((jname, p, "has" if name in (d.get(F) or []) else "add"))
    if not plan:
        return None, "no job in jobs.json runs " + " / ".join(targets)
    return (F, plan), ""


def _at(doc, path):
    for k in path:
        doc = doc[k]
    return doc


def runner_check(runner):
    """(ok, tail) from the runner's own `jobs` command - it reads jobs.json the way the scheduler does; (None, why)
    when there is no way to ask it."""
    cmds = []
    v = shutil.which("valuatio")
    if v:
        cmds.append([v, "jobs"])
    if (runner / "runner.py").is_file():
        cmds.append([sys.executable, str(runner / "runner.py"), "jobs"])
    for c in cmds:
        try:
            r = subprocess.run(c, capture_output=True, text=True, timeout=90, cwd=str(runner))
        except Exception:
            continue
        return r.returncode == 0, ((r.stdout or "") + (r.stderr or "")).strip()[-300:]
    return None, "neither `valuatio jobs` nor runner.py could be asked"


def grant(repo, runner, name, do_apply, stamp, log=print, check=runner_check):
    """--grant NAME: show (or, with do_apply, make) the jobs.json change; returns True when jobs.json now gives NAME to
    every target job."""
    jf = runner / "jobs.json"
    if not jf.is_file():
        log(f"grant: no jobs.json in {tilde(runner)} (pass --runner PATH)")
        return False
    found, has = key_file_has(runner, name)
    if not has:
        log(f"grant: the runner's key file doesn't set {name} yet - add a line {name}=… to it first (it stays on the "
            "laptop; nothing here reads or prints its value)")
        return False
    raw = jf.read_bytes()
    try:
        doc = json.loads(raw)
    except ValueError as e:
        log(f"grant: jobs.json doesn't parse ({e}) - left as it is")
        return False
    res, why = grant_plan(doc, name)
    if res is None:
        log(f"grant: {why}. Left as it is.")
        return False
    F, plan = res
    for jname, path, what in plan:
        where = "/".join(str(x) for x in path)
        log(f"  {'+' if what == 'add' else '='} {jname:<22} {where} - {F} {'+ ' + name if what == 'add' else 'has ' + name}")
    todo = [(j, p) for j, p, w in plan if w == "add"]
    if not todo:
        log(f"grant: every job that applies the corrections already gets {name}")
        return True
    if not do_apply:
        log(f"grant: check only - nothing changed. To give it: add --apply (then restart the runner: "
            "systemctl --user restart valuatio-runner)")
        return False
    ok0, tail0 = check(runner)
    if not ok0:
        log(f"grant: the runner's own check doesn't pass on the current jobs.json ({tail0 or 'no answer'}) - left as it is")
        return False
    for _, p in todo:
        unit = _at(doc, p)
        unit.setdefault(F, [])
        if name not in unit[F]:
            unit[F].append(name)
    text = raw.decode("utf-8", errors="replace")
    m = re.search(r"\n([ \t]+)\S", text)
    indent = (m.group(1).replace("\t", "    ") if m else "  ")
    new = (json.dumps(doc, indent=len(indent), ensure_ascii=False) + ("\n" if text.endswith("\n") else "")).encode()
    mode = jf.stat().st_mode & 0o777
    bdir = repo / BACKUP_DIR / stamp
    write_atomic(bdir / "runner" / "jobs.json", raw, mode)
    write_atomic(jf, new, mode)
    ok1, tail1 = check(runner)
    if not ok1:
        write_atomic(jf, raw, mode)
        log(f"grant: the runner's check failed on the new jobs.json ({tail1 or 'no answer'}) - put back as it was")
        return False
    man_p = bdir / "backup.json"
    man = load_json(man_p, None) or {"at": stamp, "by": f"t21/update.py {VERSION}", "files": []}
    man["files"].append({"file": "jobs.json", "root": "runner", "before": blob_id(raw), "after": blob_id(new),
                         "update": f"grant {name}"})
    write_atomic(man_p, (json.dumps(man, indent=1) + "\n").encode())
    log(f"grant: {name} given to {len(todo)} entr{'y' if len(todo) == 1 else 'ies'}; old jobs.json kept in "
        f"{tilde(bdir / 'runner')}. Now restart the runner: systemctl --user restart valuatio-runner")
    return True


def runner_facts(runner):
    if not runner.is_dir():
        return {"found": False}
    out = {"found": True, "files": {}}
    for n in ("runner.py", "mirror.py", "jobs.json", "setup.sh"):
        p = runner / n
        if p.is_file():
            out["files"][n] = blob_id(p.read_bytes())
    txt = (runner / "runner.py").read_text(encoding="utf-8", errors="replace") if (runner / "runner.py").is_file() else ""
    m = re.search(r"^VERSION\s*=\s*['\"]([^'\"]{1,20})['\"]", txt, re.M)
    out["version"] = m.group(1) if m else None
    jdoc = load_json(runner / "jobs.json") if (runner / "jobs.json").is_file() else None
    jobs = walk_jobs(jdoc) if jdoc is not None else None
    out["jobs"] = jobs
    out["jobsOutline"] = outline(jdoc) if jdoc is not None else None
    found, has = key_file_has(runner)
    corr = sorted(j for j, v in (jobs or {}).items() if any(s.endswith(CORRECTIONS) for s in v["scripts"]) or
                  j.startswith("intraday"))
    withk = sorted(j for j, v in (jobs or {}).items() if "PRIVATE_READ_TOKEN" in v["keys"])
    out["privateReadToken"] = {"keyFile": found, "set": has, "correctionsJobs": corr, "jobsWithIt": withk}
    return out


def core_head(core):
    try:
        r = subprocess.run(["git", "-C", str(core), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=10)
        return r.stdout.strip() or None
    except Exception:
        return None


def inventory(repo, core, rows, known, runner, mode, stamp=None):
    files = {}
    pdir = repo / "pipeline"
    for p in sorted(pdir.rglob("*")) if pdir.is_dir() else []:
        if p.is_file() and p.suffix in (".py", ".sh") and "__pycache__" not in p.parts:
            rel = p.relative_to(repo).as_posix()
            data = p.read_bytes()
            b = blob_id(data)
            files[rel] = {"blob": b, "lines": data.count(b"\n"), "known": known_label(known, rel, b)}
    upd = [{k: r.get(k) for k in ("id", "file", "state", "lineage", "blob", "to_blob", "was", "note", "adds") if r.get(k)}
           for r in rows]
    return {
        "kind": "t21-code-inventory", "by": f"TRAPP2-CORE t21/update.py {VERSION}", "mode": mode,
        "at": now_utc().strftime("%Y-%m-%dT%H:%M:%SZ"), "backup": stamp, "core": core_head(core),
        "summary": {s: sum(1 for r in rows if r["state"] == s) for s in
                    ("current", "behind", "updated", "unknown", "missing", "blocked", "failed", "payload")},
        "updates": upd, "files": files, "history": history_scan(repo), "runner": runner_facts(runner),
    }


# ---------------------------------------------------------------- the command
def brief(label, n=2):
    """'TRAPP2 10-28..12-22, TRAPP2-3 10-28..12-22 +2' - the first n places a version was seen."""
    parts = (label or "").split(", ")
    return ", ".join(parts[:n]) + (f" +{len(parts) - n}" if len(parts) > n else "")


def say_rows(rows, log=print):
    for r in rows:
        st = r["state"]
        if st == "current":
            line = f"current ({r.get('lineage')})"
        elif st == "behind":
            add = f" + adds {', '.join(r['adds'])}" if r.get("adds") else ""
            line = (f"behind - is {brief(r.get('was')) or short(r.get('blob'))} → will take {short(r['to_blob'])} "
                    f"({r['lineage']}){add}")
        elif st in ("updated", "failed"):
            continue
        else:
            line = f"{st} - {r.get('note', '')}" + (f" [is {short(r.get('blob'))}]" if r.get("blob") else "")
        log(f"  {r['id']:<10} {r['file']:<34} {line}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="Bring the laptop copy of TRAPP2-1 to the books' scripts (z271).")
    ap.add_argument("--apply", action="store_true", help="replace the scripts that are behind (old copies kept)")
    ap.add_argument("--undo", nargs="?", const="", default=None, metavar="STAMP", help="put back the last (or STAMP) --apply")
    ap.add_argument("--diff", metavar="FILE", help="what --apply would change in FILE (e.g. pipeline/fetch_history.py)")
    ap.add_argument("--grant", metavar="NAME", help="give the runner's key NAME to the jobs that apply the corrections "
                                                    "(check only without --apply)")
    ap.add_argument("--repo", default=os.environ.get("T21_REPO") or str(Path.home() / "valuatio" / "TRAPP2-1"))
    ap.add_argument("--runner", default=os.environ.get("T21_RUNNER") or str(Path.home() / "valuatio" / "runner"))
    ap.add_argument("--core", default=str(CORE), help=argparse.SUPPRESS)
    ap.add_argument("--no-inventory", action="store_true", help="don't write data/code_inventory.json")
    ap.add_argument("--json", action="store_true", help="print the inventory")
    a = ap.parse_args(argv)
    repo, runner, core = Path(a.repo).expanduser(), Path(a.runner).expanduser(), Path(a.core)
    if not (repo / "pipeline").is_dir():
        print(f"TRAPP2-1 not found at {tilde(repo)} (no pipeline/ folder) - pass --repo PATH")
        return 2
    updates, known = load_tables(core)
    head = core_head(core)
    print(f"TRAPP2-1 updater {VERSION} · TRAPP2-CORE {short(head) or '?'} · TRAPP2-1 at {tilde(repo)}")

    if a.diff:
        rel = a.diff.strip("/")
        u = next((x for x in updates.get("updates", []) if x["file"] == rel or
                  any(w["file"] == rel for w in x.get("with", []))), None)
        f = repo / rel
        if not u:
            print(f"  no update names {rel}")
            return 0
        old = f.read_text(encoding="utf-8", errors="replace").splitlines(True) if f.is_file() else []
        lns = u["lineages"] if u["file"] == rel else [{"name": "with", "to": w["to"], "blob": w["blob"]}
                                                       for w in u.get("with", []) if w["file"] == rel]
        b = blob_id(f.read_bytes()) if f.is_file() else None
        pick = next((ln for ln in lns if b in ln.get("from", [])), lns[0])
        new_b, why = payload(core, pick["to"], pick["blob"])
        if new_b is None:
            print("  " + why)
            return 1
        new = new_b.decode("utf-8", errors="replace").splitlines(True)
        sys.stdout.writelines(difflib.unified_diff(old, new, f"TRAPP2-1/{rel}", f"{pick['to']} ({pick['name']})"))
        return 0

    if a.grant:
        print(f"grant {a.grant}:")
        stamp = now_utc().strftime("%Y%m%dT%H%M%SZ")
        done = grant(repo, runner, a.grant.strip(), a.apply, stamp)
        if not a.no_inventory and (repo / "data").is_dir():
            rows = assess(repo, core, updates, known)
            inv = inventory(repo, core, rows, known, runner, "grant", stamp if done and a.apply else None)
            write_atomic(repo / INVENTORY, (json.dumps(inv, indent=1, sort_keys=True) + "\n").encode())
            print(f"inventory: TRAPP2-1/{INVENTORY}")
        return 0 if done or not a.apply else 1

    if a.undo is not None:
        print("undo:")
        undo(repo, a.undo or None, runner=runner)
        rows = assess(repo, core, updates, known)
        mode, stamp = "undo", None
    else:
        rows = assess(repo, core, updates, known)
        say_rows(rows)
        stamp = None
        mode = "check"
        if a.apply:
            mode = "apply"
            stamp = now_utc().strftime("%Y%m%dT%H%M%SZ")
            if any(r["state"] == "behind" for r in rows):
                print("apply:")
                rows, bdir = apply(repo, core, updates, rows, stamp)
                if bdir:
                    print(f"  old copies kept in {tilde(bdir)} (undo: python3 {tilde(Path(__file__))} --undo)")
                else:
                    stamp = None
            else:
                print("apply: nothing is behind")
                stamp = None

    inv = inventory(repo, core, rows, known, runner, mode, stamp)
    h = inv["history"]
    if h["files"]:
        ex = ", ".join(f"{e['file'][:-5]} {e['dates'][-1]}" for e in h["examples"][:5])
        older = ", ".join(e["file"][:-5] for e in h["older"][:5])
        print(f"history: {h['withNullClose']} of {h['files']} files have a row with no close among the newest ten"
              + (f" ({ex}{' …' if h['withNullClose'] > 5 else ''}) - {h['newestOnly']} only on the newest session (the next "
                 f"fetch_history run fills those)" + (f", older ones in {older}" if older else "") if h["withNullClose"] else "")
              + (f"; {h['tapeRows']} newest close(s) from the day tape" if h["tapeRows"] else ""))
    rf = inv["runner"]
    if rf.get("found"):
        pr = rf["privateReadToken"]
        if not pr["set"]:
            print("runner: PRIVATE_READ_TOKEN is not in its key file - XTRAPP corrections keep working while XTRAPP is "
                  "public; add it before XTRAPP goes private (z239)")
        elif pr["correctionsJobs"] and set(pr["correctionsJobs"]) - set(pr["jobsWithIt"]):
            print("runner: PRIVATE_READ_TOKEN is in the key file; jobs.json doesn't give it to "
                  + ", ".join(sorted(set(pr["correctionsJobs"]) - set(pr["jobsWithIt"]))) + " yet")
    else:
        print(f"runner: not found at {tilde(runner)} (pass --runner PATH) - its facts are left out")
    if mode == "check":
        n = sum(1 for r in rows if r["state"] == "behind")
        print(f"check only - nothing changed. {n} script(s) behind" + (" - to update: python3 " + tilde(Path(__file__))
                                                                        + " --apply" if n else ""))
    if not a.no_inventory and (repo / "data").is_dir():
        write_atomic(repo / INVENTORY, (json.dumps(inv, indent=1, sort_keys=True) + "\n").encode())
        print(f"inventory: TRAPP2-1/{INVENTORY} (the runner publishes it at 0340 ET; `valuatio publish` sends it now)")
    if a.json:
        print(json.dumps(inv, indent=1, sort_keys=True))
    return 1 if any(r["state"] == "failed" for r in rows) else 0


if __name__ == "__main__":
    sys.exit(main())
