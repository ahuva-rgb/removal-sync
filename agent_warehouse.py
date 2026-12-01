"""Agent 1: warehouse losses Amazon never paid.

Every day it reads the Inventory Ledger for units a fulfillment center lost or damaged that Amazon's own ledger
still shows as not reconciled (not found, not reimbursed), takes off units found or reimbursed afterwards, and
lists what is left. A unit becomes a task for Calvin from day WAIT_DAYS to day LAST_DAY after the loss; Amazon
accepts a fulfillment center operations claim for 60 days after the unit is reported lost or damaged.

Preview only until WAREHOUSE_AGENT_LIVE=1: the list is saved in warehouse_claims and no task is created.
"""
from __future__ import annotations

import json
import os
import threading
import time
import traceback
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import requests
from fastapi import APIRouter, Header, HTTPException

import ledger

router = APIRouter(prefix="/agents/warehouse", tags=["agent: warehouse losses"])
CLAIM_DAYS = 60                                              # Amazon's window for a fulfillment center claim
WAIT_DAYS = int(os.environ.get("WAREHOUSE_WAIT_DAYS", "10"))  # Amazon pays lost units itself within about a week
LAST_DAY = int(os.environ.get("WAREHOUSE_LAST_DAY", "55"))    # no new task with fewer than 5 days left
LOOKBACK_DAYS = 150
LOSS_CODES = ("M", "5", "E", "H", "K", "U", "6")             # lost / unrecoverable / damaged by Amazon
LOST_CODES = ("M", "5")
HALF_STATUSES = ("CUSTOMER_DAMAGED", "DEFECTIVE")
ALREADY_DAMAGED = ("WAREHOUSE_DAMAGED", "CARRIER_DAMAGED")   # Amazon reimburses these when the damage happens
PRIOR_DAYS = 150
SKIP = [s.strip().upper() for s in os.environ.get("WAREHOUSE_SKIP_SKU", "ROP").split(",") if s.strip()]
MAX_TASKS = int(os.environ.get("WAREHOUSE_MAX_TASKS", "25"))
BOARD = os.environ.get("WAREHOUSE_BOARD_GID", "1220620863326159")          # Reimbursements to File
ASSIGNEE = os.environ.get("WAREHOUSE_ASSIGNEE_GID", "1208840834774221")    # Calvin
ASANA_API = "https://app.asana.com/api/1.0"
TZ = ZoneInfo("America/New_York")
_run_lock = threading.Lock()


def live() -> bool:
    # Cassie, Dec 1: live. WAREHOUSE_AGENT_LIVE=0 puts it back to preview.
    return os.environ.get("WAREHOUSE_AGENT_LIVE", "1") == "1"


def ensure_tables(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS warehouse_claims (
                reference_id text PRIMARY KEY, event_date date, fnsku text, sku text, asin text, reason text,
                disposition text, fc text, units int, unpaid_units int, pct int, cost numeric, value numeric,
                deadline date, verdict text, note text, asana_task_gid text, task_created_at timestamptz,
                closed_at timestamptz, first_seen timestamptz DEFAULT now(), last_seen timestamptz DEFAULT now());
            CREATE TABLE IF NOT EXISTS warehouse_agent_runs (
                id bigserial PRIMARY KEY, started_at timestamptz DEFAULT now(), finished_at timestamptz,
                status text, summary text, error text);""")
        try:   # let the read-only connector see the list
            cur.execute("GRANT SELECT ON warehouse_claims, warehouse_agent_runs TO ledger_reader")
        except Exception:
            pass


# ------------------------------------------------------------------ logic ---
def allocate(losses: list[dict], offsets: list[dict]) -> list[dict]:
    """Pure. Take units Amazon found or reimbursed off the unreconciled losses of ONE FNSKU.

    losses:  [{'reference_id', 'event_date', 'units'}]   units still not reconciled in Amazon's ledger
    offsets: [{'date', 'units', 'kind'}]                 found (not matched to a loss) or reimbursed afterwards
    A reimbursement only covers a loss dated on or before it. Two kinds of offset cover a loss whatever the order:
    - 'any_time': a found unit Amazon has not matched to any loss (extra units of the same item at the warehouse);
    - 'only': an earlier reimbursement, for a unit written off from warehouse-damaged stock. Amazon pays for such a
      unit on the day it damages it; the later write-off line is the same unit leaving the building.
    The oldest loss is covered first. Returns the losses with 'unpaid_units' and 'covered_by'.
    """
    out = [dict(l, unpaid_units=int(l["units"]), covered_by=[]) for l in sorted(losses, key=lambda x: x["event_date"])]
    for off in sorted(offsets, key=lambda x: x["date"]):
        left = int(off["units"])
        for l in out:
            if left <= 0:
                break
            if off.get("only") and l.get("disposition") not in off["only"]:
                continue
            if l["unpaid_units"] > 0 and (off.get("any_time") or off.get("only") or l["event_date"] <= off["date"]):
                take = min(left, l["unpaid_units"])
                l["unpaid_units"] -= take
                left -= take
                l["covered_by"].append(f"{take} {off['kind']} {off['date']:%b %-d}")
    return out


def verdict_for(loss: dict, today: date) -> str:
    """Pure. What to do with one loss line today."""
    if any(p in (loss.get("sku") or "").upper() for p in SKIP):
        return "skipped_sku"
    if loss["unpaid_units"] <= 0:
        return "settled"
    age = (today - loss["event_date"]).days
    if age < WAIT_DAYS:
        return "too_new"
    if age > CLAIM_DAYS:
        return "missed"
    if age > LAST_DAY:
        return "too_late"
    if loss.get("cost") is None:
        return "no_cost_in_notion"
    return "claim"


def gather(conn, today: date) -> list[dict]:
    since = today - timedelta(days=LOOKBACK_DAYS)
    with conn.cursor() as cur:
        cur.execute("""SELECT reference_id, event_date, fnsku, max(msku), max(asin), max(reason), max(disposition),
                              max(fulfillment_center), -sum(quantity), sum(coalesce(unreconciled_quantity, 0))
                       FROM ledger_detail
                       WHERE event_type = 'Adjustments' AND reason = ANY(%s) AND quantity < 0 AND event_date >= %s
                         AND reference_id IS NOT NULL
                       GROUP BY reference_id, event_date, fnsku
                       HAVING sum(coalesce(unreconciled_quantity, 0)) > 0""", (list(LOSS_CODES), since))
        keys = ["reference_id", "event_date", "fnsku", "sku", "asin", "reason", "disposition", "fc", "lost", "units"]
        losses = [dict(zip(keys, r)) for r in cur.fetchall()]
        fnskus = sorted({l["fnsku"] for l in losses})
        offsets: dict = {}
        if fnskus:
            # units found again that Amazon has not matched to any loss
            cur.execute("""SELECT fnsku, event_date, sum(coalesce(unreconciled_quantity, 0)) FROM ledger_detail
                           WHERE event_type = 'Adjustments' AND reason = 'F' AND quantity > 0 AND fnsku = ANY(%s)
                             AND event_date >= %s GROUP BY 1, 2
                           HAVING sum(coalesce(unreconciled_quantity, 0)) > 0""", (fnskus, since))
            for f, d, n in cur.fetchall():
                offsets.setdefault(f, []).append({"date": d, "units": int(n), "kind": "found", "any_time": True})
            # warehouse reimbursements paid afterwards (cash or replacement units), net of reversals
            cur.execute("""SELECT r.fnsku, r.approval_date, sum(r.quantity_reimbursed_total)
                           FROM fba_reimbursements r
                           WHERE r.fnsku = ANY(%s) AND r.approval_date >= %s
                             AND r.reason IN ('Lost_Warehouse', 'Damaged_Warehouse', 'Lost_Inbound', 'Damaged_Inbound')
                             AND NOT EXISTS (SELECT 1 FROM fba_reimbursements x
                                             WHERE x.original_reimbursement_id = r.reimbursement_id
                                               AND x.reason = 'Reimbursement_Reversal')
                           GROUP BY 1, 2 HAVING sum(r.quantity_reimbursed_total) > 0""",
                        (fnskus, since - timedelta(days=PRIOR_DAYS)))
            first_loss = {}
            for l in losses:
                first_loss[l["fnsku"]] = min(first_loss.get(l["fnsku"], l["event_date"]), l["event_date"])
            for f, d, n in cur.fetchall():
                if d >= first_loss[f]:
                    offsets.setdefault(f, []).append({"date": d, "units": int(n), "kind": "reimbursed"})
                else:   # paid before the write-off: covers only units written off from damaged stock
                    offsets.setdefault(f, []).append({"date": d, "units": int(n), "kind": "reimbursed when damaged",
                                                      "only": ALREADY_DAMAGED})
        cur.execute("""SELECT DISTINCT ON (upper(sku)) upper(sku), cost FROM sku_costs
                       WHERE upper(sku) = ANY(%s) ORDER BY upper(sku), valid_from DESC NULLS LAST""",
                    ([(l["sku"] or "").upper() for l in losses],))
        costs = dict(cur.fetchall())
    out = []
    by_fnsku: dict = {}
    for l in losses:
        by_fnsku.setdefault(l["fnsku"], []).append(l)
    for fnsku, rows in by_fnsku.items():
        for l in allocate(rows, offsets.get(fnsku, [])):
            l["cost"] = costs.get((l["sku"] or "").upper())
            l["pct"] = 50 if l["disposition"] in HALF_STATUSES else 100
            l["deadline"] = l["event_date"] + timedelta(days=CLAIM_DAYS)
            l["value"] = (Decimal(l["cost"]) * l["pct"] / 100 * l["unpaid_units"]).quantize(Decimal("0.01")) \
                if l["cost"] is not None else None
            l["verdict"] = verdict_for(l, today)
            l["note"] = "; ".join(l["covered_by"]) or None
            out.append(l)
    return out


def _pretty(s: str) -> str:
    return (s or "").replace("_", " ").lower()


def task_fields(l: dict, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    what = "lost" if l["reason"] in LOST_CODES else "damaged"
    half = l["pct"] == 50
    due = min((now.astimezone(TZ) + timedelta(days=1)).date(), l["deadline"] - timedelta(days=3))
    wording = [
        f"{l['unpaid_units']} unit(s) of FNSKU {l['fnsku']} were {what} in your fulfillment center and have not been "
        "found or reimbursed.",
        f"SKU: {l['sku']} | FNSKU: {l['fnsku']} | ASIN: {l['asin']}",
        f"Inventory Ledger: Adjustments, reference ID {l['reference_id']}, {l['event_date']:%b %-d, %Y}, "
        f"fulfillment center {l['fc']}, disposition {_pretty(l['disposition'])}, reason code {l['reason']}.",
        "The Inventory Ledger shows no later found adjustment and no reimbursement for these units.",
        f"Please reimburse {l['unpaid_units']} unit(s)" + (" at 50% of our sourcing cost (unsellable unit)." if half
                                                           else " at our sourcing cost."),
    ]
    notes = [
        f"WAREHOUSE {what.upper()}, NEVER PAID",
        f"SKU: {l['sku']}   FNSKU: {l['fnsku']}   ASIN: {l['asin']}",
        f"Units to claim: {l['unpaid_units']}" + (f"  (of {l['lost']} on this ledger line)" if l["lost"] != l["unpaid_units"] else ""),
        f"When and where: {l['event_date']:%b %-d, %Y} at {l['fc']} ({_pretty(l['disposition'])})",
        f"Ledger reference ID: {l['reference_id']}",
        f"Expected: {l['pct']}% of sourcing cost ${Decimal(l['cost']):,.2f} = ${Decimal(l['value']):,.2f}",
        f"Amazon's deadline: {l['deadline']:%b %-d, %Y} (60 days after the unit was reported {what})", "",
        "STEPS",
        "1. Seller Central > Help > Get support > Fulfillment by Amazon > FBA inventory > "
        "Lost or damaged in the fulfillment center.",
        "2. Enter the FNSKU and the ledger reference ID above, and paste the wording below.",
        "3. Put the Amazon case number in the Case ID field on this task.", "",
        "CASE WORDING", *wording,
    ]
    return {"name": f"Warehouse {what} | {l['sku']} | {l['unpaid_units']} unit(s) | ${Decimal(l['value']):,.2f} | "
                    f"file by {l['deadline']:%b %-d}",
            "notes": "\n".join(notes), "due_on": str(due)}


def _asana(method: str, path: str, token: str, **kw):
    for attempt in range(5):
        r = requests.request(method, f"{ASANA_API}{path}", headers={"Authorization": f"Bearer {token}"}, timeout=60, **kw)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(float(r.headers.get("Retry-After", 3 + attempt * 3)))
            continue
        if not r.ok:
            raise RuntimeError(f"Asana {r.status_code}: {r.text[:300]}")
        return r.json()["data"]
    raise RuntimeError("Asana kept failing; stopped")


def _section(token: str) -> str | None:
    """The 'To file' section for warehouse lost/damaged on the Reimbursements to File board."""
    for s in _asana("GET", f"/projects/{BOARD}/sections", token):
        n = s["name"].lower()
        if "warehouse" in n and ("lost" in n or "damag" in n):
            return s["gid"]
    return None


def make_tasks(conn, token: str, rows: list[dict], apply: bool) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT reference_id FROM warehouse_claims WHERE asana_task_gid IS NOT NULL")
        tasked = {r[0] for r in cur.fetchall()}
    todo = sorted((l for l in rows if l["verdict"] == "claim" and l["reference_id"] not in tasked),
                  key=lambda l: l["deadline"])
    out = {"live": apply, "candidates": len(todo), "tasks_created": 0, "errors": [],
           "value": str(sum((l["value"] for l in todo), Decimal("0"))),
           "planned": [task_fields(l)["name"] for l in todo[:60]]}
    if not apply or not todo:
        return out
    section = _section(token)
    if not section:
        out["errors"].append("no warehouse lost/damaged section found on the Reimbursements to File board")
        return out
    for l in todo[:MAX_TASKS]:
        try:
            data = {**task_fields(l), "projects": [BOARD], "memberships": [{"project": BOARD, "section": section}]}
            if ASSIGNEE and ASSIGNEE.lower() != "none":
                data["assignee"] = ASSIGNEE
            gid = _asana("POST", "/tasks", token, json={"data": data})["gid"]
            with conn.cursor() as cur:
                cur.execute("UPDATE warehouse_claims SET asana_task_gid=%s, task_created_at=now() WHERE reference_id=%s",
                            (gid, l["reference_id"]))
            out["tasks_created"] += 1
        except Exception as exc:
            out["errors"].append(f"{l['reference_id']}: {type(exc).__name__}: {exc}"[:200])
            if len(out["errors"]) >= 3:
                break
    return out


def close_settled(conn, token: str, rows: list[dict], apply: bool) -> dict:
    """Amazon found or paid the unit after the task was made: say so on the task and complete it."""
    settled = {l["reference_id"]: l for l in rows if l["verdict"] == "settled"}
    with conn.cursor() as cur:
        cur.execute("""SELECT reference_id, asana_task_gid FROM warehouse_claims
                       WHERE asana_task_gid IS NOT NULL AND closed_at IS NULL""")
        open_tasks = cur.fetchall()
        cur.execute("""SELECT reference_id FROM ledger_detail WHERE event_type='Adjustments' AND quantity < 0
                       AND reference_id = ANY(%s) GROUP BY 1 HAVING sum(coalesce(unreconciled_quantity, 0)) = 0""",
                    ([r for r, _ in open_tasks],))
        reconciled = {r[0] for r in cur.fetchall()}
    out = {"closed": [], "errors": []}
    for ref, gid in open_tasks:
        if ref not in settled and ref not in reconciled:
            continue
        why = ("Closing this task: Amazon has now found or reimbursed these units"
               + (f" ({settled[ref]['note']})" if ref in settled and settled[ref].get("note") else "")
               + ". Nothing to file.")
        out["closed"].append(ref)
        if not apply:
            continue
        try:
            t = _asana("GET", f"/tasks/{gid}", token, params={"opt_fields": "completed"})
            if not t.get("completed"):
                _asana("POST", f"/tasks/{gid}/stories", token, json={"data": {"text": why}})
                _asana("PUT", f"/tasks/{gid}", token, json={"data": {"completed": True}})
            with conn.cursor() as cur:
                cur.execute("UPDATE warehouse_claims SET closed_at=now() WHERE reference_id=%s", (ref,))
        except Exception as exc:
            out["errors"].append(f"{ref}: {type(exc).__name__}: {exc}"[:200])
    return out


COLS = ["reference_id", "event_date", "fnsku", "sku", "asin", "reason", "disposition", "fc", "units", "unpaid_units",
        "pct", "cost", "value", "deadline", "verdict", "note"]


def run(today: date | None = None) -> dict:
    today = today or datetime.now(timezone.utc).date()
    conn = ledger._db()
    ensure_tables(conn)
    with conn.cursor() as cur:
        cur.execute("UPDATE warehouse_agent_runs SET status='interrupted', finished_at=now() WHERE status='running'")
        cur.execute("INSERT INTO warehouse_agent_runs (status) VALUES ('running') RETURNING id")
        run_id = cur.fetchone()[0]
    summary: dict = {"live": live(), "wait_days": WAIT_DAYS, "last_day": LAST_DAY}
    try:
        rows = gather(conn, today)
        sets = ", ".join(f"{c}=EXCLUDED.{c}" for c in COLS[1:])
        with conn.cursor() as cur:
            for l in rows:
                cur.execute(f"""INSERT INTO warehouse_claims ({', '.join(COLS)}) VALUES ({', '.join(['%s'] * len(COLS))})
                                ON CONFLICT (reference_id) DO UPDATE SET {sets}, last_seen=now()""",
                            [l.get(c) for c in COLS])
        counts: dict = {}
        for l in rows:
            v = counts.setdefault(l["verdict"], {"lines": 0, "units": 0, "value": Decimal("0")})
            v["lines"] += 1
            v["units"] += max(l["unpaid_units"], 0)
            v["value"] += l["value"] or Decimal("0")
        summary.update(loss_lines=len(rows), verdicts={k: {**v, "value": str(v["value"])} for k, v in counts.items()})
        token = os.environ.get("ASANA_TOKEN", "")
        if token:
            summary["tasks"] = make_tasks(conn, token, rows, apply=live())
            summary["closed"] = close_settled(conn, token, rows, apply=live())
        with conn.cursor() as cur:
            cur.execute("UPDATE warehouse_agent_runs SET status='ok', finished_at=now(), summary=%s WHERE id=%s",
                        (json.dumps(summary, default=str), run_id))
        return {"run_id": run_id, **summary}
    except Exception as exc:
        with conn.cursor() as cur:
            cur.execute("UPDATE warehouse_agent_runs SET status='error', finished_at=now(), summary=%s, error=%s WHERE id=%s",
                        (json.dumps(summary, default=str), f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1000:]}",
                         run_id))
        raise
    finally:
        conn.close()


def _background():
    try:
        run()
    except Exception as exc:
        print(f"warehouse agent failed: {exc}")
    finally:
        _run_lock.release()


@router.post("/run")
def trigger(x_sync_token: str = Header("")):
    if not ledger.LEDGER_SYNC_TOKEN or x_sync_token != ledger.LEDGER_SYNC_TOKEN:
        raise HTTPException(401, "bad or missing X-Sync-Token")
    if not _run_lock.acquire(blocking=False):
        return {"started": False, "reason": "the warehouse agent is already running"}
    threading.Thread(target=_background, daemon=True).start()
    return {"started": True}
