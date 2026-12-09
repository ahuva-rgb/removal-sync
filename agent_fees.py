"""Fee check: FBA fulfillment fees charged on a box bigger or heavier than ours.

Once a week it downloads Amazon's FBA Fee Preview report (the dimensions, weight, size tier and fulfillment fee
Amazon has for every FBA listing) and compares each listing with the team's own box measurements
(box_dimensions.csv: Yehuda's sheet, by brand and model). A listing is a candidate when Amazon's measurements put
it in a higher fee step than our box does. The fulfillment fee steps go up every 4 oz of shipping weight, where
shipping weight is the greater of the unit weight and length x width x height / 139.

PREVIEW ONLY. The list is saved in fee_check for review. No Asana task is created by this module.
"""
from __future__ import annotations

import csv
import json
import math
import os
import re
import threading
import traceback
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Header, HTTPException, Query

import ledger

router = APIRouter(prefix="/agents/fees", tags=["agent: fee check"])
REPORT = "GET_FBA_ESTIMATED_FBA_FEES_TXT_DATA"
EVERY_DAYS = int(os.environ.get("FEE_CHECK_EVERY_DAYS", "7"))
_run_lock = threading.Lock()


def ensure_tables(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS fee_check (
                fnsku text PRIMARY KEY, sku text, asin text, brand text, model text, listing_type text,
                amazon_longest numeric, amazon_median numeric, amazon_shortest numeric, amazon_weight_oz numeric,
                amazon_tier text, amazon_fee numeric, our_length numeric, our_width numeric, our_height numeric,
                our_weight_oz numeric, amazon_ship_oz numeric, our_ship_oz numeric, steps_over int,
                units_90d int, verdict text, note text, checked_at timestamptz DEFAULT now());
            CREATE TABLE IF NOT EXISTS fee_agent_runs (
                id bigserial PRIMARY KEY, started_at timestamptz DEFAULT now(), finished_at timestamptz,
                status text, summary text, error text);""")
        try:
            cur.execute("GRANT SELECT ON fee_check, fee_agent_runs TO ledger_reader")
        except Exception:
            pass


# -------------------------------------------------------------- reference ---
def load_reference(path: str | None = None) -> dict:
    """{MODEL: [row, ...]} from the team's box sheet. A row keeps the listing type and up to two boxes."""
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "box_dimensions.csv")
    out: dict = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            boxes = []
            for suf in ("", "2"):
                try:
                    b = tuple(float(r[k + suf]) for k in ("length", "width", "height")) + (float(r[f"weight{suf}_oz"]),)
                    boxes.append(b)
                except (ValueError, KeyError):
                    pass
            out.setdefault(r["model"].strip().upper(), []).append(
                {"brand": r["brand"], "type": r["listing_type"], "boxes": boxes, "notes": r.get("notes") or "",
                 "lenses": "lens" in (r.get("product_type") or "").lower()})
    return out


def ship_oz(length: float, width: float, height: float, weight_oz: float) -> float:
    """Shipping weight in ounces: the greater of unit weight and dimensional weight (cubic inches / 139 lb)."""
    return max(weight_oz, length * width * height / 139.0 * 16.0)


def step(oz: float) -> int:
    return int(math.ceil(oz / 4.0 - 1e-6))


def split_sku(sku: str) -> tuple[str, str]:
    """(rest of the SKU in upper case, listing type or '') ."""
    s = (sku or "").strip().upper()
    if s.startswith("*BUNDLE-"):
        return s[len("*BUNDLE-"):], "Bundle"
    if s.startswith("MAIN-"):
        return s[len("MAIN-"):], "Non-bundle"
    return s, ""


def match(sku: str, ref: dict) -> tuple[str | None, str, list]:
    """(model, listing type, reference rows) for this SKU. The longest model name the SKU starts with wins."""
    rest, kind = split_sku(sku)
    tries = [rest]
    if rest.startswith("SPL-"):
        core = rest[4:]
        tries = [core, re.sub(r"^A(?=[A-Z]{2}\d)", "", core)]
    best = None
    for cand in tries:
        head = cand.split("-")[0]
        for m in (head, re.sub(r"LS$", "", head)):
            if m in ref and (best is None or len(m) > len(best)):
                best = m
        for m in ref:                      # models that contain a dash or slash themselves
            if cand.startswith(m + "-") and (best is None or len(m) > len(best)):
                best = m
    if not best:
        return None, kind, []
    spl = rest.startswith("SPL-")           # replacement-lens rows are only for SPL SKUs, and the other way round
    pool = [r for r in ref[best] if r["lenses"] == spl]
    if not pool:
        return None, kind, []
    rows = [r for r in pool if not kind or r["type"] == kind]     # never compare with the other listing type's box
    return (best, kind, rows) if rows else (None, kind, [])


def _f(v):
    try:
        return float(str(v).replace(",", "").strip())
    except Exception:
        return None


def judge(row: dict, ref: dict) -> dict:
    """One Fee Preview line against our box."""
    sku = row.get("sku") or ""
    dims = [_f(row.get(k)) for k in ("longest-side", "median-side", "shortest-side")]
    wt = _f(row.get("item-package-weight"))
    if (row.get("unit-of-dimension") or "inches").lower().startswith("cent"):
        dims = [d / 2.54 if d is not None else None for d in dims]
    unit = (row.get("unit-of-weight") or "pounds").lower()
    wt_oz = None if wt is None else wt * (16.0 if unit.startswith("pound") or unit == "lb" else
                                          35.274 if unit.startswith("kilo") else 0.035274 if unit.startswith("gram") else 1.0)
    tier = row.get("product-size-tier") or ""
    out = {"fnsku": row.get("fnsku"), "sku": sku, "asin": row.get("asin"),
           "amazon_longest": dims[0], "amazon_median": dims[1], "amazon_shortest": dims[2], "amazon_weight_oz": wt_oz,
           "amazon_tier": tier, "amazon_fee": _f(row.get("expected-fulfillment-fee-per-unit")), "note": ""}
    model, kind, rows = match(sku, ref)
    out.update(model=model, listing_type=kind or (rows[0]["type"] if len({r["type"] for r in rows}) == 1 else ""),
               brand=rows[0]["brand"] if rows else row.get("brand"))
    up = sku.upper()
    if "-ROP" in up:
        return {**out, "verdict": "skipped", "note": "ROP SKU"}
    if None in dims or wt_oz is None:
        return {**out, "verdict": "no_amazon_measurement"}
    if not model:
        return {**out, "verdict": "no_reference", "note": "model not on the box sheet"}
    boxes = [b for r in rows for b in r["boxes"]]
    if not boxes:
        return {**out, "verdict": "no_reference", "note": "box not measured yet" + (
            f" ({rows[0]['notes']})" if rows and rows[0]["notes"] else "")}
    box = max(boxes, key=lambda b: ship_oz(*b))        # the biggest box we use for this model: never over-claim
    ours, theirs = ship_oz(*box), ship_oz(dims[0], dims[1], dims[2], wt_oz)
    over = step(theirs) - step(ours)
    out.update(our_length=box[0], our_width=box[1], our_height=box[2], our_weight_oz=box[3],
               our_ship_oz=round(ours, 2), amazon_ship_oz=round(theirs, 2), steps_over=over)
    if len(boxes) > 1:
        out["note"] = "two box sizes on the sheet; compared with the larger"
    big = any(w in tier.lower() for w in ("bulky", "oversize", "extra"))
    if big:
        return {**out, "verdict": "fee_too_high", "note": (out["note"] + " Amazon has it in an oversize tier").strip()}
    if over >= 1 and theirs - ours >= 1.0:
        return {**out, "verdict": "fee_too_high"}
    if over <= -1:
        return {**out, "verdict": "amazon_lower"}
    return {**out, "verdict": "ok"}


COLS = ["fnsku", "sku", "asin", "brand", "model", "listing_type", "amazon_longest", "amazon_median", "amazon_shortest",
        "amazon_weight_oz", "amazon_tier", "amazon_fee", "our_length", "our_width", "our_height", "our_weight_oz",
        "amazon_ship_oz", "our_ship_oz", "steps_over", "units_90d", "verdict", "note"]


def run(force: bool = False) -> dict:
    conn = ledger._db()
    ensure_tables(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT max(finished_at) FROM fee_agent_runs WHERE status='ok'")
        last = cur.fetchone()[0]
    if last and not force and datetime.now(timezone.utc) - last < timedelta(days=EVERY_DAYS - 1, hours=12):
        conn.close()
        return {"skipped": f"last run {last:%Y-%m-%d}; runs every {EVERY_DAYS} days"}
    with conn.cursor() as cur:
        cur.execute("UPDATE fee_agent_runs SET status='interrupted', finished_at=now() WHERE status='running'")
        cur.execute("INSERT INTO fee_agent_runs (status) VALUES ('running') RETURNING id")
        run_id = cur.fetchone()[0]
    summary: dict = {"preview_only": True}
    path = None
    try:
        ref = load_reference()
        summary["models_on_sheet"] = len(ref)
        summary["models_measured"] = sum(1 for rows in ref.values() if any(r["boxes"] for r in rows))
        today = datetime.now(timezone.utc).date()
        path = ledger._download_report(REPORT, today - timedelta(days=3), today)
        if not path:
            raise RuntimeError("Amazon returned no Fee Preview data")
        with conn.cursor() as cur:
            cur.execute("""SELECT fnsku, -sum(quantity) FROM ledger_detail
                           WHERE event_type = 'Shipments' AND event_date >= current_date - 90 GROUP BY fnsku""")
            sold = {f: int(q or 0) for f, q in cur.fetchall()}
        rows, header = [], None
        for r in ledger._iter_file_rows(path):
            header = header or sorted(r)
            if not r.get("fnsku"):
                continue
            j = judge(r, ref)
            j["units_90d"] = max(sold.get(j["fnsku"], 0), 0)
            rows.append(j)
        summary["report_columns"] = header
        sets = ", ".join(f"{c}=EXCLUDED.{c}" for c in COLS[1:])
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fee_check")
            for j in rows:
                cur.execute(f"""INSERT INTO fee_check ({', '.join(COLS)}) VALUES ({', '.join(['%s'] * len(COLS))})
                                ON CONFLICT (fnsku) DO UPDATE SET {sets}, checked_at=now()""", [j.get(c) for c in COLS])
        counts: dict = {}
        for j in rows:
            c = counts.setdefault(j["verdict"], {"listings": 0, "units_90d": 0})
            c["listings"] += 1
            c["units_90d"] += j["units_90d"]
        summary.update(listings=len(rows), verdicts=counts)
        with conn.cursor() as cur:
            cur.execute("UPDATE fee_agent_runs SET status='ok', finished_at=now(), summary=%s WHERE id=%s",
                        (json.dumps(summary, default=str), run_id))
        return {"run_id": run_id, **summary}
    except Exception as exc:
        with conn.cursor() as cur:
            cur.execute("UPDATE fee_agent_runs SET status='error', finished_at=now(), summary=%s, error=%s WHERE id=%s",
                        (json.dumps(summary, default=str), f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1000:]}",
                         run_id))
        raise
    finally:
        if path:
            try:
                os.remove(path)
            except OSError:
                pass
        conn.close()


def _background(force: bool):
    try:
        run(force)
    except Exception as exc:
        print(f"fee check failed: {exc}")
    finally:
        _run_lock.release()


@router.post("/run")
def trigger(force: bool = Query(False), x_sync_token: str = Header("")):
    if not ledger.LEDGER_SYNC_TOKEN or x_sync_token != ledger.LEDGER_SYNC_TOKEN:
        raise HTTPException(401, "bad or missing X-Sync-Token")
    if not _run_lock.acquire(blocking=False):
        return {"started": False, "reason": "the fee check is already running"}
    threading.Thread(target=_background, args=(force,), daemon=True).start()
    return {"started": True, "preview_only": True}
