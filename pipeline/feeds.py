# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE
#  >>> FILE PATH:   pipeline/feeds.py
#
#  z273 - DATA INPUTS AS SWAPPABLE ADAPTERS (build order #23, §1i "real time later, as a re-wire of inputs - design for
#  it now"). One place says, for each input the books fetch, which sources serve it, in what order, how old their data
#  is, and what the fallback is - so moving to a real-time or paid feed is a setting, not a rewrite.
#
#  Inputs (chip 1 - the two the 15-minute pass fetches):
#    quotes - each symbol's daily bar for the pass (fetch_quotes_fast.py)       alpaca -> yahoo
#    bars   - today's 5-minute bars, 0400 ET on (fetch_intraday_bars.py)        alpaca -> yahoo
#  Providers:
#    alpaca - official US stock / ETF data. plan "free": consolidated (SIP) history up to sipDelayMin (16) minutes ago,
#             the last minutes and the latest trade from IEX; plan "sip" (a paid real-time plan): SIP all the way, no
#             delay, latest trade from SIP. Only US-listed stocks / ETFs (alpaca_data.eligible) - the rest falls through.
#    yahoo  - everything else, and anything Alpaca didn't return (indices, FX, futures, crypto, foreign listings).
#
#  The setting, most specific first:
#    env      FEEDS_QUOTES / FEEDS_BARS = "alpaca,yahoo" (an order; unknown names are dropped) · ALPACA_PLAN = free | sip
#    the book config/feeds.json        (optional; a book's own exception)
#    TRAPP2-CORE pipeline/feeds.json   (THE switch for every book - the intraday job copies pipeline/ over each book,
#                                       and the laptop runner does the same for TRAPP2-1)
#    DEFAULTS below                    (= the behaviour before z273, exactly)
#  A setting that doesn't parse, names no known provider or an unknown plan is ignored with one log line; the pass never
#  stops on it.
#
#  Every fetch records what served what in data/intraday/feeds.json (the intraday pass already commits data/intraday):
#    {"inputs": {"quotes": {"at", "order", "served": {"alpaca": n, "yahoo": m}, "wanted", "missing", "fellBack",
#                            "errors": {"alpaca": "…"}, "providers": {"alpaca": {"plan", "delayMin"}, "yahoo": {...}}}}}
#  so Data health and the Market Wrap can say which source priced the book, how delayed it is, and when the fallback
#  carried it (Alpaca down -> Yahoo for every US name).
# ============================================================
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

VERSION = "z273"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
CORE_FILE = HERE / "feeds.json"
BOOK_FILE = ROOT / "config" / "feeds.json"
RECORD = ROOT / "data" / "intraday" / "feeds.json"

KNOWN = ("alpaca", "yahoo")
PLANS = {
    # plan: what the Alpaca account serves (the free plan's 15-minute SIP rule plus a minute of margin)
    "free": {"sipDelayMin": 16, "latest": "iex"},
    "sip": {"sipDelayMin": 0, "latest": "sip"},
}
DEFAULTS = {
    "providers": {
        "alpaca": {"plan": "free"},
        "yahoo": {},
    },
    "inputs": {
        "quotes": {"order": ["alpaca", "yahoo"], "maxAgeMin": 20},
        "bars": {"order": ["alpaca", "yahoo"], "maxAgeMin": 20},
    },
}

_cache = {}
_notes = []


def _note(msg):
    if msg not in _notes:
        _notes.append(msg)
        print(f"feeds: {msg}", file=sys.stderr)


def _read(path):
    try:
        if path.is_file():
            doc = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(doc, dict):
                return doc
            _note(f"{path.name} is not an object - ignored")
    except (OSError, ValueError) as e:
        _note(f"{path} doesn't parse ({type(e).__name__}) - ignored")
    return {}


def _merge(base, over):
    out = json.loads(json.dumps(base))
    for k, v in (over or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _merge(out[k], v)
        else:
            out[k] = v
    return out


def _clean_order(order, where):
    if not isinstance(order, list):
        return None
    good = [str(x).strip().lower() for x in order if str(x).strip().lower() in KNOWN]
    bad = [str(x) for x in order if str(x).strip().lower() not in KNOWN]
    if bad:
        _note(f"{where}: unknown source(s) {', '.join(bad)} dropped")
    seen = []
    for g in good:
        if g not in seen:
            seen.append(g)
    return seen or None


def load(core_file=None, book_file=None, env=None):
    """The merged setting: DEFAULTS < CORE pipeline/feeds.json < the book's config/feeds.json < env."""
    env = os.environ if env is None else env
    key = (str(core_file or CORE_FILE), str(book_file or BOOK_FILE), env.get("FEEDS_QUOTES"), env.get("FEEDS_BARS"),
           env.get("ALPACA_PLAN"))
    if key in _cache:
        return _cache[key]
    cfg = json.loads(json.dumps(DEFAULTS))
    for src, path in (("TRAPP2-CORE feeds.json", Path(core_file or CORE_FILE)), ("config/feeds.json", Path(book_file or BOOK_FILE))):
        doc = _read(path)
        if not doc:
            continue
        for kind, spec in (doc.get("inputs") or {}).items():
            if kind in cfg["inputs"] and isinstance(spec, dict):
                o = _clean_order(spec.get("order"), f"{src} {kind}") if "order" in spec else None
                cfg["inputs"][kind] = _merge(cfg["inputs"][kind], {k: v for k, v in spec.items() if k != "order"})
                if o:
                    cfg["inputs"][kind]["order"] = o
        for name, spec in (doc.get("providers") or {}).items():
            if name in KNOWN and isinstance(spec, dict):
                cfg["providers"][name] = _merge(cfg["providers"][name], spec)
        cfg.setdefault("from", []).append(src)
    for kind in cfg["inputs"]:
        v = env.get(f"FEEDS_{kind.upper()}")
        if v:
            o = _clean_order(v.split(","), f"FEEDS_{kind.upper()}")
            if o:
                cfg["inputs"][kind]["order"] = o
                cfg.setdefault("from", []).append(f"FEEDS_{kind.upper()}")
    plan = (env.get("ALPACA_PLAN") or "").strip().lower()
    if plan:
        cfg["providers"]["alpaca"]["plan"] = plan
        cfg.setdefault("from", []).append("ALPACA_PLAN")
    if cfg["providers"]["alpaca"].get("plan") not in PLANS:
        _note(f"Alpaca plan '{cfg['providers']['alpaca'].get('plan')}' unknown - free")
        cfg["providers"]["alpaca"]["plan"] = "free"
    _cache[key] = cfg
    return cfg


def order(kind, cfg=None):
    cfg = cfg or load()
    return list((cfg["inputs"].get(kind) or DEFAULTS["inputs"].get(kind) or {"order": list(KNOWN)})["order"])


def alpaca(cfg=None):
    """{'plan', 'sipDelayMin', 'latest'} - the free plan unless the setting says otherwise."""
    cfg = cfg or load()
    p = dict(cfg["providers"].get("alpaca") or {})
    plan = p.get("plan") if p.get("plan") in PLANS else "free"
    out = dict(PLANS[plan], plan=plan)
    for k in ("sipDelayMin", "latest"):                 # an explicit value in the setting wins over the plan's
        if k in p:
            out[k] = p[k]
    try:
        out["sipDelayMin"] = max(0, int(out["sipDelayMin"]))
    except (TypeError, ValueError):
        out["sipDelayMin"] = PLANS[plan]["sipDelayMin"]
    if out["latest"] not in ("iex", "sip"):
        out["latest"] = PLANS[plan]["latest"]
    return out


def provider_note(name, cfg=None):
    """What a provider serves, for the record: alpaca -> {plan, sipDelayMin, latest}; others as the setting says."""
    cfg = cfg or load()
    if name == "alpaca":
        return alpaca(cfg)
    return {k: v for k, v in (cfg["providers"].get(name) or {}).items() if k not in ("what", "note")}


def serve(kind, symbols, fetchers, log=print, cfg=None):
    """Ask each source in the input's order for the symbols the earlier ones didn't return. fetchers: {name: fn(symbols)
    -> {symbol: data}}. A source that raises is logged and skipped - the next one gets its symbols. Returns
    (out, info) with info = {order, served, errors, wanted, missing}."""
    cfg = cfg or load()
    seq = [n for n in order(kind, cfg) if n in fetchers]
    out, served, errors = {}, {}, {}
    want = list(dict.fromkeys(symbols))
    for name in seq:
        rest = [s for s in want if s not in out]
        if not rest:
            break
        try:
            got = fetchers[name](rest) or {}
        except Exception as e:
            errors[name] = f"{type(e).__name__}: {str(e)[:160]}"
            log(f"  {name} unavailable ({errors[name]}) - the next source")
            continue
        n = 0
        for s, v in got.items():
            if s in rest and s not in out and v:
                out[s] = v
                n += 1
        served[name] = n
    info = {"order": seq, "served": served, "errors": errors, "wanted": len(want),
            "missing": sum(1 for s in want if s not in out)}
    return out, info


def record(kind, info, eligible=None, path=None, now=None, cfg=None):
    """Write the input's last fetch into data/intraday/feeds.json (other inputs' entries kept). eligible = how many of the
    wanted symbols the first source could have served (e.g. US stocks for Alpaca): when the first source served none of
    them but a later one did, fellBack = true. Never raises."""
    try:
        cfg = cfg or load()
        path = Path(path or RECORD)
        doc = _read(path) if path.is_file() else {}
        seq = info.get("order") or []
        first = seq[0] if seq else None
        fell = bool(first and (eligible or 0) > 0 and not info["served"].get(first)
                    and any(info["served"].get(n) for n in seq[1:]))
        ent = {"at": (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"), "order": seq,
               "served": info.get("served") or {}, "wanted": info.get("wanted"), "missing": info.get("missing"),
               "eligibleFirst": eligible, "fellBack": fell, "errors": info.get("errors") or {},
               "notes": info.get("notes") or {},
               "maxAgeMin": (cfg["inputs"].get(kind) or {}).get("maxAgeMin"),
               "providers": {n: provider_note(n, cfg) for n in seq}}
        inputs = doc.get("inputs") if isinstance(doc.get("inputs"), dict) else {}
        inputs[kind] = ent
        out = {"by": f"TRAPP2-CORE feeds.py {VERSION}", "from": cfg.get("from") or ["defaults"], "inputs": inputs}
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(out, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, path)
        return out
    except Exception as e:                                       # the record is a convenience - never the pass's end
        _note(f"record failed ({type(e).__name__}: {str(e)[:120]})")
        return None


def describe(kind, cfg=None):
    cfg = cfg or load()
    parts = []
    for n in order(kind, cfg):
        p = provider_note(n, cfg)
        if n == "alpaca":
            parts.append(f"alpaca ({p['plan']}: " + ("SIP real time" if p["sipDelayMin"] == 0 and p["latest"] == "sip" else
                                                       f"SIP to {p['sipDelayMin']} min ago + {p['latest'].upper()} since") + ")")
        else:
            parts.append(n)
    return f"{kind}: " + " -> ".join(parts)


if __name__ == "__main__":
    c = load()
    for k in c["inputs"]:
        print(describe(k, c))
    print("setting from:", ", ".join(c.get("from") or ["defaults"]))
