#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE
#  >>> FILE PATH:   t21/test_update.py
#
#  z271 - tests for the TRAPP2-1 updater (t21/update.py) and its tables. Stdlib only, no network:
#      python t21/test_update.py          (CORE's check.yml runs it on every push)
#  TestTables keeps the tables honest as the shared scripts change: every payload is the version the table names, every
#  'from' is a version the books really carried, and every known version of an updated script is classified - so a
#  build that changes a shared script can't forget TRAPP2-1.
# ============================================================
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import update as U  # noqa: E402

CORE = HERE.parent


def blob(data):
    return U.blob_id(data)


class TestTables(unittest.TestCase):
    def setUp(self):
        self.updates, self.known = U.load_tables(CORE)

    def test_payloads_are_the_named_versions(self):
        self.assertTrue(self.updates.get("updates"))
        for u in self.updates["updates"]:
            for ln in u["lineages"] + u.get("with", []):
                p = CORE / ln["to"]
                self.assertTrue(p.is_file(), ln["to"])
                self.assertEqual(blob(p.read_bytes()), ln["blob"], f"{u['id']}: {ln['to']} is not the version the table names")
                ok, why = U.compiles(p)
                self.assertTrue(ok, f"{ln['to']}: {why}")

    def test_every_from_is_a_known_book_version(self):
        for u in self.updates["updates"]:
            kv = self.known.get(u["file"], {})
            seen = set()
            for ln in u["lineages"]:
                for b in ln["from"]:
                    self.assertIn(b, kv, f"{u['id']}: {short(b)} is not a version any book carried")
                    self.assertNotIn(b, seen, f"{u['id']}: {short(b)} is in two lineages")
                    seen.add(b)
                self.assertNotIn(ln["blob"], ln["from"])

    def test_every_known_version_is_classified(self):
        for u in self.updates["updates"]:
            covered = {b for ln in u["lineages"] for b in ln["from"]} | {ln["blob"] for ln in u["lineages"]}
            for b, repos in self.known.get(u["file"], {}).items():
                self.assertIn(b, covered, f"{u['file']}: {short(b)} ({repos}) is in known.json but no lineage takes it")


def short(b):
    return b[:10]


class Sandbox:
    """A fake TRAPP2-CORE (its own t21 tables and payloads), a fake TRAPP2-1 and a fake runner, under one temp folder;
    HOME points there too, so nothing outside is read."""

    def __init__(self):
        self.td = tempfile.TemporaryDirectory()
        root = Path(self.td.name)
        self.core, self.repo, self.runner = root / "core", root / "valuatio" / "TRAPP2-1", root / "valuatio" / "runner"
        for d in (self.core / "t21" / "files", self.core / "pipeline", self.repo / "pipeline", self.repo / "data" / "history",
                  self.runner):
            d.mkdir(parents=True, exist_ok=True)
        self.old_home = os.environ.get("HOME")
        os.environ["HOME"] = str(root)
        self.old = b"def f():\n    return 1\n"
        self.new = b"def f():\n    return 2\n"
        self.helper = b"X = 1\n"
        (self.core / "pipeline" / "s.py").write_bytes(self.new)
        (self.core / "pipeline" / "helper.py").write_bytes(self.helper)
        self.table = {"version": "t", "updates": [
            {"id": "zA", "file": "pipeline/s.py", "what": "test",
             "lineages": [{"name": "L", "from": [blob(self.old)], "to": "pipeline/s.py", "blob": blob(self.new)}],
             "with": [{"file": "pipeline/helper.py", "to": "pipeline/helper.py", "blob": blob(self.helper)}]}]}
        self.write_table()
        (self.core / "t21" / "known.json").write_text(json.dumps({"files": {"pipeline/s.py": {
            blob(self.old): {"TRAPP2": ["2026-11-01", "2026-12-01"]}}}}))

    def write_table(self):
        (self.core / "t21" / "updates.json").write_text(json.dumps(self.table))

    def run(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = U.main(["--repo", str(self.repo), "--runner", str(self.runner), "--core", str(self.core), *args])
        return rc, out.getvalue()

    def inv(self):
        return json.loads((self.repo / "data" / "code_inventory.json").read_text())

    def close(self):
        if self.old_home is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = self.old_home
        self.td.cleanup()


class TestUpdater(unittest.TestCase):
    def setUp(self):
        self.s = Sandbox()

    def tearDown(self):
        self.s.close()

    def test_check_changes_nothing(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        rc, out = s.run()
        self.assertEqual(rc, 0)
        self.assertIn("behind", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.old)
        self.assertFalse((s.repo / "pipeline" / "helper.py").exists())
        inv = s.inv()
        self.assertEqual(inv["mode"], "check")
        self.assertEqual(inv["summary"]["behind"], 1)
        self.assertEqual(inv["files"]["pipeline/s.py"]["known"], "TRAPP2 11-01..12-01")
        self.assertNotIn(str(Path(s.td.name)), json.dumps(inv), "no absolute paths in the inventory")

    def test_apply_then_current_then_undo(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        rc, out = s.run("--apply")
        self.assertEqual(rc, 0, out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.new)
        self.assertEqual((s.repo / "pipeline" / "helper.py").read_bytes(), s.helper)
        sets = list((s.repo / U.BACKUP_DIR).glob("*"))
        self.assertEqual(len(sets), 1)
        self.assertEqual((sets[0] / "pipeline" / "s.py").read_bytes(), s.old)
        self.assertEqual(s.inv()["summary"]["updated"], 1)
        rc, out = s.run("--apply")                         # idempotent
        self.assertIn("current", out)
        self.assertIn("nothing is behind", out)
        self.assertEqual(len(list((s.repo / U.BACKUP_DIR).glob("*"))), 1)
        rc, out = s.run("--undo")
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.old)
        self.assertFalse((s.repo / "pipeline" / "helper.py").exists(), "the added file is set aside")
        self.assertTrue((sets[0] / "added" / "pipeline" / "helper.py").is_file(), "…not deleted")
        rc, out = s.run("--undo")
        self.assertIn("already put back", out)

    def test_undo_leaves_a_file_changed_since(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        s.run("--apply")
        (s.repo / "pipeline" / "s.py").write_bytes(b"def f():\n    return 3\n")
        rc, out = s.run("--undo")
        self.assertIn("changed since", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), b"def f():\n    return 3\n")

    def test_unknown_version_left_alone(self):
        s = self.s
        mine = b"def f():\n    return 99  # TRAPP2-1's own\n"
        (s.repo / "pipeline" / "s.py").write_bytes(mine)
        rc, out = s.run("--apply")
        self.assertIn("unknown", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), mine)
        self.assertFalse((s.repo / U.BACKUP_DIR).exists())

    def test_crlf_copy_of_a_known_version(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old.replace(b"\n", b"\r\n"))
        rc, out = s.run("--apply")
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.new)

    def test_missing_script_is_not_added(self):
        s = self.s
        rc, out = s.run("--apply")
        self.assertIn("missing", out)
        self.assertFalse((s.repo / "pipeline" / "s.py").exists())
        self.assertFalse((s.repo / "pipeline" / "helper.py").exists())

    def test_compile_failure_puts_everything_back(self):
        s = self.s
        bad = b"def f(:\n"
        (s.core / "pipeline" / "s.py").write_bytes(bad)
        s.table["updates"][0]["lineages"][0]["blob"] = blob(bad)
        s.write_table()
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        rc, out = s.run("--apply")
        self.assertEqual(rc, 1)
        self.assertIn("did not compile", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.old)
        self.assertFalse((s.repo / "pipeline" / "helper.py").exists(), "the companion is taken out again")
        self.assertEqual(s.inv()["summary"]["failed"], 1)

    def test_payload_not_the_named_version(self):
        s = self.s
        (s.core / "pipeline" / "s.py").write_bytes(b"def f():\n    return 4\n")
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        rc, out = s.run("--apply")
        self.assertIn("core-update", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.old)

    def test_companion_of_an_unknown_version_blocks(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        (s.repo / "pipeline" / "helper.py").write_bytes(b"X = 'mine'\n")
        rc, out = s.run("--apply")
        self.assertIn("blocked", out)
        self.assertEqual((s.repo / "pipeline" / "s.py").read_bytes(), s.old)

    def test_diff(self):
        s = self.s
        (s.repo / "pipeline" / "s.py").write_bytes(s.old)
        rc, out = s.run("--diff", "pipeline/s.py")
        self.assertIn("-    return 1", out)
        self.assertIn("+    return 2", out)

    def test_no_repo(self):
        s = self.s
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = U.main(["--repo", str(Path(s.td.name) / "nope"), "--core", str(s.core)])
        self.assertEqual(rc, 2)


class TestInventoryParts(unittest.TestCase):
    def test_history_tail(self):
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            h = repo / "data" / "history"
            h.mkdir(parents=True)
            rows = [{"date": f"2026-12-{d:02d}", "close": 10.0 + d, "volume": 100} for d in range(1, 20)]
            (h / "OK.json").write_text(json.dumps(rows))
            bad = rows + [{"date": "2026-12-22", "close": None, "volume": 87467}]
            (h / "GPGI.json").write_text(json.dumps(bad))
            tape = rows + [{"date": "2026-12-22", "close": 17.23, "volume": 0, "src": "tape"}]
            (h / "T.json").write_text(json.dumps(tape, indent=1))
            out = U.history_scan(repo)
            self.assertEqual(out["files"], 3)
            self.assertEqual(out["withNullClose"], 1)
            self.assertEqual(out["examples"][0], {"file": "GPGI.json", "dates": ["2026-12-22"]})
            self.assertEqual(out["tapeRows"], 1)

    def test_jobs_any_shape_names_only(self):
        a = {"jobs": {
            "nightly": {"steps": ["pipeline/fetch_data.py", "pipeline/human_corrections.py master",
                                  "ext:TRAPP2-ANALYTICS/pipeline/sync_analytics_to_supabase.py --only t21"],
                        "keys": ["FRED_API_KEY", "PRIVATE_READ_TOKEN"], "env": {"T21_DATA_DIR": "{repo}/data"}},
            "fx-crypto": {"steps": [{"run": "pipeline/fetch_fx.py"}], "note": "PKABCDEF1234567890XY",
                          "secrets_as": {"FED_API_KEY": "FRED_API_KEY"}}}}
        j = U.walk_jobs(a)
        self.assertEqual(j["nightly"]["scripts"], ["ext:TRAPP2-ANALYTICS/pipeline/sync_analytics_to_supabase.py",
                                                   "pipeline/fetch_data.py", "pipeline/human_corrections.py"])
        self.assertEqual(j["nightly"]["keys"], ["FRED_API_KEY", "PRIVATE_READ_TOKEN", "T21_DATA_DIR"])
        self.assertEqual(j["fx-crypto"]["keys"], ["FED_API_KEY", "FRED_API_KEY"])
        self.assertNotIn("PKABCDEF1234567890XY", json.dumps(j), "a value is never taken for a name")
        b = [{"name": "intraday", "lane": "quotes", "run": ["bash pipeline/intraday_loop.sh"]}]
        self.assertEqual(U.walk_jobs(b), {"intraday": {"scripts": ["pipeline/intraday_loop.sh"], "keys": []}})
        self.assertIsNone(U.walk_jobs("nonsense"))

    def test_key_file_presence_never_the_value(self):
        with tempfile.TemporaryDirectory() as td:
            old = os.environ.get("HOME")
            os.environ["HOME"] = td
            try:
                runner = Path(td) / "valuatio" / "runner"
                runner.mkdir(parents=True)
                (runner / "jobs.json").write_text(json.dumps({"jobs": {"nightly": {"steps": ["pipeline/human_corrections.py"],
                                                                                   "keys": ["FRED_API_KEY"]}}}))
                self.assertEqual(U.key_file_has(runner), (False, False))
                (Path(td) / "valuatio" / "trapp2-1.env").write_text("FRED_API_KEY=abc\nPRIVATE_READ_TOKEN='github_pat_SECRET'\n")
                self.assertEqual(U.key_file_has(runner), (True, True))
                facts = U.runner_facts(runner)
                self.assertEqual(facts["privateReadToken"], {"keyFile": True, "set": True, "correctionsJobs": ["nightly"],
                                                             "jobsWithIt": []})
                self.assertNotIn("SECRET", json.dumps(facts))
                (Path(td) / "valuatio" / "trapp2-1.env").write_text("PRIVATE_READ_TOKEN=\n")
                self.assertEqual(U.key_file_has(runner), (True, False))
            finally:
                if old is None:
                    os.environ.pop("HOME", None)
                else:
                    os.environ["HOME"] = old


STEP_SHAPE = {"jobs": {
    "nightly": {"at": ["00:30"], "tz": "UTC", "steps": [{"run": "pipeline/fetch_data.py"},
                                                         {"run": "pipeline/human_corrections.py master"}]},
    "fed-monitor": {"steps": [{"run": "pipeline/fetch_fed_monitor.py", "keys": ["FRED_API_KEY"],
                               "secrets_as": {"FED_API_KEY": "FRED_API_KEY"}}]},
    "company-facts": {"steps": [{"run": "pipeline/fetch_company_facts.py", "keys": ["SEC_USER_AGENT"]}]},
    "intraday": {"lane": "quotes", "steps": [{"run": "pipeline/fetch_quotes_fast.py", "keys": ["ALPACA_KEY_ID"]},
                                             {"run": "pipeline/human_corrections.py master", "env": {"X_Y": "1"}}]}}}
JOB_SHAPE = {"jobs": [
    {"name": "nightly", "steps": ["pipeline/fetch_data.py", "pipeline/human_corrections.py master"]},
    {"name": "fed-monitor", "keys": ["FRED_API_KEY"], "steps": ["pipeline/fetch_fed_monitor.py"]}]}


class TestGrant(unittest.TestCase):
    def test_plan_step_level(self):
        (F, plan), why = U.grant_plan(STEP_SHAPE, "PRIVATE_READ_TOKEN")
        self.assertEqual(F, "keys")
        self.assertEqual([(j, "/".join(map(str, p)), w) for j, p, w in plan],
                         [("nightly", "jobs/nightly/steps/1", "add"), ("company-facts", "jobs/company-facts/steps/0", "add"),
                          ("intraday", "jobs/intraday/steps/1", "add")])

    def test_plan_job_level(self):
        (F, plan), why = U.grant_plan(JOB_SHAPE, "PRIVATE_READ_TOKEN")
        self.assertEqual((F, [(j, w) for j, _, w in plan]), ("keys", [("nightly", "add")]))

    def test_plan_stops_when_unclear(self):
        two = json.loads(json.dumps(STEP_SHAPE))
        two["jobs"]["fed-monitor"]["steps"][0]["secrets"] = ["FRED_API_KEY"]
        self.assertIsNone(U.grant_plan(two, "PRIVATE_READ_TOKEN")[0])
        mixed = json.loads(json.dumps(STEP_SHAPE))
        mixed["jobs"]["nightly"]["steps"] = ["pipeline/human_corrections.py master"]
        res, why = U.grant_plan(mixed, "PRIVATE_READ_TOKEN")
        self.assertIsNone(res)
        self.assertIn("plain string step", why)

    def _sandbox(self, doc, keyline="PRIVATE_READ_TOKEN=github_pat_SECRET\n"):
        s = Sandbox()
        (s.runner / "jobs.json").write_text(json.dumps(doc, indent=2) + "\n")
        if keyline is not None:
            (s.runner.parent / "trapp2-1.env").write_text(keyline)
        return s

    def test_grant_needs_the_key_first(self):
        s = self._sandbox(STEP_SHAPE, keyline="FRED_API_KEY=abc\n")
        try:
            before = (s.runner / "jobs.json").read_bytes()
            out = []
            self.assertFalse(U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", True, "S1", log=out.append,
                                     check=lambda r: (True, "")))
            self.assertIn("doesn't set PRIVATE_READ_TOKEN", " ".join(out))
            self.assertEqual((s.runner / "jobs.json").read_bytes(), before)
        finally:
            s.close()

    def test_grant_check_only_then_apply_then_undo(self):
        s = self._sandbox(STEP_SHAPE)
        try:
            before = (s.runner / "jobs.json").read_bytes()
            out = []
            self.assertFalse(U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", False, "S1", log=out.append))
            self.assertEqual((s.runner / "jobs.json").read_bytes(), before, "check only changes nothing")
            calls = []
            ok = U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", True, "S2", log=out.append,
                         check=lambda r: (calls.append(1) or True, ""))
            self.assertTrue(ok)
            self.assertEqual(len(calls), 2, "the runner is asked before and after")
            doc = json.loads((s.runner / "jobs.json").read_text())
            self.assertEqual(doc["jobs"]["nightly"]["steps"][1]["keys"], ["PRIVATE_READ_TOKEN"])
            self.assertEqual(doc["jobs"]["intraday"]["steps"][1]["keys"], ["PRIVATE_READ_TOKEN"])
            self.assertEqual(doc["jobs"]["company-facts"]["steps"][0]["keys"], ["SEC_USER_AGENT", "PRIVATE_READ_TOKEN"])
            self.assertEqual(doc["jobs"]["fed-monitor"], STEP_SHAPE["jobs"]["fed-monitor"], "other jobs untouched")
            self.assertNotIn("SECRET", (s.runner / "jobs.json").read_text())
            self.assertTrue(U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", True, "S3", log=out.append,
                                    check=lambda r: (True, "")), "a second grant finds it done")
            U.undo(s.repo, "S2", log=out.append, runner=s.runner)
            self.assertEqual((s.runner / "jobs.json").read_bytes(), before)
        finally:
            s.close()

    def test_grant_put_back_when_the_runner_refuses(self):
        s = self._sandbox(STEP_SHAPE)
        try:
            before = (s.runner / "jobs.json").read_bytes()
            seq = iter([(True, ""), (False, "jobs.json: unknown field")])
            out = []
            self.assertFalse(U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", True, "S4", log=out.append,
                                     check=lambda r: next(seq)))
            self.assertEqual((s.runner / "jobs.json").read_bytes(), before)
            self.assertIn("put back", " ".join(out))
            seq0 = iter([(False, "broken already")])
            self.assertFalse(U.grant(s.repo, s.runner, "PRIVATE_READ_TOKEN", True, "S5", log=out.append,
                                     check=lambda r: next(seq0)))
            self.assertEqual((s.runner / "jobs.json").read_bytes(), before)
        finally:
            s.close()

    def test_outline_keeps_shape_not_values(self):
        doc = {"jobs": {"supabase-t21": {"at": ["*:20"], "days": "trading,thu", "dom": [5, 16],
                                         "steps": [{"run": "ext:TRAPP2-ANALYTICS/pipeline/sync_analytics_to_supabase.py --only t21",
                                                    "keys": ["SUPABASE_URL"], "env": {"T21_DATA_DIR": "{repo}/data"},
                                                    "note": "eyJhbGciOiJIUzI1NiJ9.something.secretish"}]}}}
        o = U.outline(doc)
        st = o["jobs"]["supabase-t21"]["steps"][0]
        self.assertEqual(st["run"], "ext:TRAPP2-ANALYTICS/pipeline/sync_analytics_to_supabase.py …")
        self.assertEqual(st["keys"], ["SUPABASE_URL"])
        self.assertEqual(st["env"], {"T21_DATA_DIR": "…"})
        self.assertEqual(st["note"], "…")
        self.assertEqual(o["jobs"]["supabase-t21"]["at"], ["*:20"])
        self.assertEqual(o["jobs"]["supabase-t21"]["days"], "trading,thu")
        self.assertEqual(o["jobs"]["supabase-t21"]["dom"], [5, 16])

    def test_history_newest_only_vs_older(self):
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            h = repo / "data" / "history"
            h.mkdir(parents=True)
            rows = [{"date": f"2026-12-{d:02d}", "close": 10.0 + d} for d in range(1, 20)]
            (h / "^GSPC.json").write_text(json.dumps(rows + [{"date": "2026-12-22", "close": None}]))
            old = rows[:15] + [{"date": "2026-12-16", "close": None}] + rows[16:]
            (h / "MOEX.ME.json").write_text(json.dumps(old))
            out = U.history_scan(repo)
            self.assertEqual((out["withNullClose"], out["newestOnly"]), (2, 1))
            self.assertEqual(out["older"], [{"file": "MOEX.ME.json", "dates": ["2026-12-16"]}])


if __name__ == "__main__":
    unittest.main(verbosity=1)
