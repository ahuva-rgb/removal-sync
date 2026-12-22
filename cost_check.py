"""Weekly sourcing cost check (owner: Gitty).

Amazon pays a lost or damaged unit at the sourcing cost it has on file that day, and does not go back, so the
cost has to be right before the loss. Once a week:

  1. Monday: Gitty gets the task "Upload Amazon sourcing cost export" (case_monitor.ensure_export_task). She
     downloads the file from Manage Your Sourcing Cost, attaches it and completes the task.
  2. Next run: the agent compares Amazon's cost with the current Notion cost for every FNSKU that has units at
     FBA and creates the task "Submit sourcing cost file to Amazon" for Gitty with the upload file attached
     (the same export with "Seller New Cost" filled in where Notion is higher).
  3. Every FNSKU with units at FBA and no cost in Notion becomes a subtask of the ORIGINAL export task, assigned
     to Christian: add the cost in Notion, complete the subtask.
     A subtask that is still open from an earlier week is kept, not made again.
  4. When all of those subtasks are complete the agent reads Notion again and attaches a second file, with only
     the costs that were missing, to the "Submit" task. The first upload does not wait for it.
  5. Gitty uploads the file to Amazon, then pastes Amazon's two lists (Documentation required, Denied) as
     comments on the "Submit" task.
  6. Each listed FNSKU that still matters becomes one task for Azel in "Updated sourcing cost: invoice needed"
     or "Updated sourcing cost: denied". agent_payment.attach_cost_task_invoices then attaches the invoice.

The agent runs once a day, so each hand-over is picked up on the next morning's run.

Environment
  COST_CHECK_START              first export-task date this flow handles (default 2026-12-08)
  COST_CHECK_OWNER_GID          Gitty
  COST_CHECK_MISSING_COST_GID   Christian
"""
import csv
import io
import os
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import requests

import case_monitor as cm

START = os.environ.get("COST_CHECK_START", "2026-12-08")
OWNER = os.environ.get("COST_CHECK_OWNER_GID", "1154119528189964")            # Gitty Polter
MISSING_OWNER = os.environ.get("COST_CHECK_MISSING_COST_GID", "1208287443780880")   # Christian
SEC_INVOICE = "Updated sourcing cost: invoice needed"
SEC_DENIED = "Updated sourcing cost: denied"
TOL = Decimal("0.02")
MAX_SUBTASKS = 150


def ensure_tables(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS cost_check_weeks (
            export_task_gid text PRIMARY KEY, attachment_gid text, state text NOT NULL, file_task_gid text,
            items int, missing int, files_made int NOT NULL DEFAULT 0,
            created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now());
        CREATE TABLE IF NOT EXISTS cost_check_missing (
            subtask_gid text PRIMARY KEY, export_task_gid text NOT NULL, sku text, fnsku text, units int,
            resolved_at timestamptz, cost_found boolean);
        CREATE TABLE IF NOT EXISTS cost_check_comments (story_gid text PRIMARY KEY, seen_at timestamptz DEFAULT now());
        CREATE TABLE IF NOT EXISTS cost_check_list_rows (
            fnsku text NOT NULL, status text NOT NULL, export_task_gid text NOT NULL, task_gid text, note text,
            created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (fnsku, status, export_task_gid));
    """)
    try:
        cur.execute("GRANT SELECT ON cost_check_weeks, cost_check_missing, cost_check_list_rows TO ledger_reader")
    except Exception:
        pass


# ------------------------------------------------------------------ data ---
def skip_sku(sku: str) -> bool:
    """ROP SKUs are ignored and SPL lens bundles are held."""
    s = (sku or "").upper()
    return "-ROP" in s or "BUNDLE-SPL-" in s or s.startswith("AMAZON.FOUND")


def inventory(conn) -> dict:
    """{fnsku: (msku, units)} for everything with units in a warehouse at the latest month-end balance."""
    with conn.cursor() as cur:
        cur.execute("""SELECT fnsku, max(msku), sum(ending_warehouse_balance) FROM ledger_summary
                       WHERE period_month = (SELECT max(period_month) FROM ledger_summary) AND fnsku IS NOT NULL
                       GROUP BY fnsku HAVING sum(ending_warehouse_balance) > 0""")
        return {f: (m or "", int(u)) for f, m, u in cur.fetchall()}


def notion_costs(conn) -> tuple[dict, dict]:
    """Current Notion cost, by FNSKU and by SKU (upper case)."""
    by_fnsku, by_sku = {}, {}
    with conn.cursor() as cur:
        cur.execute("""SELECT DISTINCT ON (upper(sku)) upper(sku), fnsku, cost FROM sku_costs
                       WHERE cost IS NOT NULL AND cost > 0 ORDER BY upper(sku), valid_from DESC NULLS LAST""")
        for sku, fnsku, cost in cur.fetchall():
            by_sku[sku] = Decimal(cost)
            if fnsku:
                by_fnsku[fnsku.strip()] = Decimal(cost)
    return by_fnsku, by_sku


def _dec(v):
    try:
        return Decimal(str(v).replace("$", "").replace(",", "").strip())
    except Exception:
        return None


def build_file(raw: bytes, inv: dict, by_fnsku: dict, by_sku: dict, only: set | None = None) -> dict:
    """Fill "Seller New Cost" in Amazon's own export. Returns the new file plus what went in and what is missing.
    only: fill just these FNSKUs (used for the follow-up file, so costs already sent are not sent twice)."""
    is_xlsx = raw[:2] == b"PK"
    if is_xlsx:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(raw))
        ws = wb.worksheets[0]
        rows = [[c.value for c in r] for r in ws.iter_rows()]
    else:
        rows = [list(r) for r in csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace")))]
    header = [str(h or "").strip().lower() for h in rows[0]]

    def col(name):
        return header.index(name) if name in header else None
    c_f, c_est, c_app, c_new = col("fnsku"), col("amazon estimated cost"), col("latest approved cost"), col("seller new cost")
    if c_f is None:
        raise ValueError("no Fnsku column in the export")
    if c_new is None:
        c_new = len(header)
        rows[0].append("Seller New Cost")
        if is_xlsx:
            ws.cell(row=1, column=c_new + 1, value="Seller New Cost")
    items, missing, odd, seen = [], [], [], set()
    for i, r in enumerate(rows[1:], start=2):
        fnsku = str(r[c_f] or "").strip() if c_f < len(r) else ""
        if not fnsku or fnsku not in inv:
            continue
        seen.add(fnsku)
        sku, units = inv[fnsku]
        if skip_sku(sku) or (only is not None and fnsku not in only):
            continue
        cost = by_fnsku.get(fnsku) or by_sku.get(sku.upper())
        if cost is None:
            missing.append({"fnsku": fnsku, "sku": sku, "units": units})
            continue
        amz = (_dec(r[c_app]) if c_app is not None and c_app < len(r) else None) \
            or (_dec(r[c_est]) if c_est is not None and c_est < len(r) else None) or Decimal("0")
        if cost <= amz + TOL:
            continue
        if amz > 0 and cost > amz * 3 and cost > 500:      # almost certainly a typing mistake in Notion
            odd.append({"fnsku": fnsku, "sku": sku, "units": units, "cost": cost, "amazon": amz})
            continue
        items.append({"fnsku": fnsku, "sku": sku, "units": units, "cost": cost, "amazon": amz})
        if is_xlsx:
            ws.cell(row=i, column=c_new + 1, value=float(cost))
        else:
            while len(r) <= c_new:
                r.append("")
            r[c_new] = f"{cost:.2f}"
    not_in_file = []
    for fnsku, (sku, units) in inv.items():
        if fnsku in seen or skip_sku(sku) or (only is not None and fnsku not in only):
            continue
        cost = by_fnsku.get(fnsku) or by_sku.get(sku.upper())
        if cost is None:
            missing.append({"fnsku": fnsku, "sku": sku, "units": units})
        else:
            not_in_file.append({"fnsku": fnsku, "sku": sku, "units": units, "cost": cost})
    if is_xlsx:
        buf = io.BytesIO()
        wb.save(buf)
        data = buf.getvalue()
    else:
        buf = io.StringIO()
        csv.writer(buf).writerows(rows)
        data = buf.getvalue().encode("utf-8")
    missing.sort(key=lambda m: -m["units"])
    return {"data": data, "ext": "xlsx" if is_xlsx else "csv", "items": items, "missing": missing,
            "odd": odd, "not_in_file": not_in_file}


_REASON = re.compile(r"(Submitted value[^.\n]*\.?|Number of attempts exceeded\.?|Proof of value document type[^.\n]*\.?)")


def parse_lists(text: str) -> list[dict]:
    """Rows of Amazon's "Manage Your Sourcing Cost" page as pasted text: SKU / ASIN / FNSKU / ... / status."""
    out = []
    for blk in re.split(r"(?=(?<![A-Za-z])SKU:\s)", text or ""):
        m = re.match(r"SKU:\s*(.+?)\s*ASIN:\s*(\S+)\s*FNSKU:\s*(\S+)", blk, re.S)
        if not m:
            continue
        rest = blk[m.end():]
        if "Documentation required" in rest:
            status = "invoice"
        elif re.search(r"\bDenied\b", rest):
            status = "denied"
        else:
            continue
        r = _REASON.search(rest)
        out.append({"sku": " ".join(m.group(1).split()), "asin": m.group(2), "fnsku": m.group(3), "status": status,
                    "reason": (r.group(1).strip().rstrip(".") if r else "")})
    return out


# ----------------------------------------------------------------- asana ---
def _a(method, path, token, **kw):
    return cm._asana(method, path, token, **kw)["data"]


def _section(token: str, name: str) -> str:
    for s in _a("GET", f"/projects/{cm.PROJECT}/sections", token):
        if s["name"].strip().lower() == name.lower():
            return s["gid"]
    return _a("POST", f"/projects/{cm.PROJECT}/sections", token, json={"data": {"name": name}})["gid"]


def _money(v) -> str:
    return f"${Decimal(v):,.2f}"


def _today():
    return datetime.now(timezone.utc).astimezone(cm.TZ).date()


def _summary_lines(b: dict) -> str:
    lines = [f"{len(b['items'])} cost(s) filled in, covering {sum(i['units'] for i in b['items'])} unit(s) at FBA."]
    if b["not_in_file"]:
        lines.append(f"\n{len(b['not_in_file'])} item(s) have stock and a Notion cost but are not in Amazon's file. "
                     "Enter these by hand on the page:")
        lines += [f"  {x['sku']} | {x['fnsku']} | {_money(x['cost'])}" for x in b["not_in_file"][:40]]
    if b["odd"]:
        lines.append("\nLeft out because the Notion cost looks wrong (more than 3 times Amazon's cost). Check Notion:")
        lines += [f"  {x['sku']} | Notion {_money(x['cost'])} | Amazon {_money(x['amazon'])}" for x in b["odd"][:40]]
    return "\n".join(lines)


def _attach(token, task_gid, name, data):
    mime = "text/csv" if name.endswith(".csv") else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    cm._asana("POST", "/attachments", token, data={"parent": task_gid}, files={"file": (name, data, mime)})


def _start_week(conn, token, secs, task, att, inv, by_fnsku, by_sku) -> dict:
    still_open = _open_missing(conn, token)     # first, so an Asana error here leaves no half-made week
    a = _a("GET", f"/attachments/{att}", token, params={"opt_fields": "download_url,name"})
    b = build_file(requests.get(a["download_url"], timeout=120).content, inv, by_fnsku, by_sku)
    today = _today()
    has_missing = bool(b["missing"])
    notes = ("The agent filled in \"Seller New Cost\" in Amazon's own export wherever our Notion cost is higher than "
             "the cost Amazon has. " + _summary_lines(b) + "\n\n"
             + (f"Do NOT wait for these: {len(b['missing'])} item(s) with stock have no cost in Notion. They are subtasks "
                "on the export task, assigned to Christian. When they are all complete the agent attaches a second "
                "file here with only those costs. Upload that one too.\n\n" if has_missing else "")
             + "1. Seller Central > Manage Your Sourcing Cost > Bulk upload. Upload the attached file.\n"
             "2. When Amazon has processed it, filter the page by \"Documentation required\". Select all the rows on "
             "the page, copy, and paste them as a comment on this task.\n"
             "3. Do the same for \"Denied\", as a second comment.\n"
             "4. Mark this task complete.\n\n"
             "The next morning the agent turns those two lists into tasks for Azel with the invoice attached.")
    ft = _a("POST", "/tasks", token, json={"data": {
        "name": f"Submit sourcing cost file to Amazon ({today:%a %b %-d})", "projects": [cm.PROJECT],
        "memberships": [{"project": cm.PROJECT, "section": secs["export"]}],
        "assignee": (task.get("assignee") or {}).get("gid") or OWNER,      # whoever did the export gets the next step
        "due_on": str(today), "notes": notes}})["gid"]
    _attach(token, ft, f"Amazon-sourcing-cost-upload-{today}.{b['ext']}", b["data"])
    made = carried = 0
    for m in b["missing"][:MAX_SUBTASKS]:
        if m["fnsku"] in still_open:         # Christian already has a task for this item: keep it, make no second one
            with conn.cursor() as cur:
                cur.execute("UPDATE cost_check_missing SET export_task_gid=%s, units=%s WHERE subtask_gid=%s",
                            (task["gid"], m["units"], still_open[m["fnsku"]]))
            carried += 1
            continue
        st = _a("POST", f"/tasks/{task['gid']}/subtasks", token, json={"data": {
            "name": f"Missing cost | {m['sku']} | {m['fnsku']} | {m['units']} unit(s) at FBA",
            "assignee": MISSING_OWNER, "due_on": str(today + timedelta(days=1)),
            "notes": "This item has units at Amazon and no cost in Notion, so Amazon would pay its own low estimate "
                     "if one is lost.\n\n1. Add the cost in Notion (the COGS entry linked to this SKU's UPC; make "
                     "sure the SKU is linked to its UPC).\n2. Mark this subtask complete.\n\nThe agent reads Notion "
                     "the next morning and adds the cost to the file for Amazon."}})["gid"]
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO cost_check_missing (subtask_gid, export_task_gid, sku, fnsku, units)
                           VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (st, task["gid"], m["sku"], m["fnsku"], m["units"]))
        made += 1
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO cost_check_weeks (export_task_gid, attachment_gid, state, file_task_gid, items, missing,
                                                     files_made) VALUES (%s,%s,%s,%s,%s,%s,1)""",
                    (task["gid"], att, "waiting_costs" if made or carried else "file_ready", ft, len(b["items"]),
                     made + carried))
    return {"export_task": task["gid"], "file_task": ft, "items": len(b["items"]), "missing_subtasks": made,
            "missing_carried_over": carried}


def _open_missing(conn, token) -> dict:
    """{fnsku: subtask} for the missing-cost subtasks of earlier weeks that are still open in Asana."""
    with conn.cursor() as cur:
        cur.execute("SELECT fnsku, subtask_gid FROM cost_check_missing WHERE resolved_at IS NULL")
        rows = cur.fetchall()
    out = {}
    for fnsku, gid in rows:
        try:
            if not _a("GET", f"/tasks/{gid}", token, params={"opt_fields": "completed"}).get("completed"):
                out[fnsku] = gid
        except RuntimeError as exc:
            if not str(exc).startswith("Asana 404"):     # 404 = the subtask was deleted
                raise                        # a passing Asana error must not turn into a second set of tasks
    return out


def _check_missing(conn, token, week, inv, by_fnsku, by_sku) -> dict | None:
    export_gid, att, ft = week
    with conn.cursor() as cur:
        cur.execute("SELECT subtask_gid, sku, fnsku FROM cost_check_missing WHERE export_task_gid=%s AND resolved_at IS NULL",
                    (export_gid,))
        open_rows = cur.fetchall()
    still = 0
    for gid, sku, fnsku in open_rows:
        try:
            done = _a("GET", f"/tasks/{gid}", token, params={"opt_fields": "completed"}).get("completed")
        except Exception:
            done = True                      # subtask deleted: do not wait for it
        if not done:
            still += 1
            continue
        found = (by_fnsku.get(fnsku) or by_sku.get((sku or "").upper())) is not None
        if not found:
            try:
                _a("POST", f"/tasks/{gid}/stories", token, json={"data": {"text":
                   "This was marked complete but the agent still finds no cost for this SKU in Notion (check that the "
                   "SKU is linked to its UPC and the UPC has a COGS entry). It is left out of this week's file."}})
            except Exception:
                pass
        with conn.cursor() as cur:
            cur.execute("UPDATE cost_check_missing SET resolved_at=now(), cost_found=%s WHERE subtask_gid=%s", (found, gid))
    if still:
        return None
    with conn.cursor() as cur:
        cur.execute("SELECT fnsku FROM cost_check_missing WHERE export_task_gid=%s AND cost_found", (export_gid,))
        found_now = {r[0] for r in cur.fetchall()}
    a = _a("GET", f"/attachments/{att}", token, params={"opt_fields": "download_url"})
    b = build_file(requests.get(a["download_url"], timeout=120).content, inv, by_fnsku, by_sku, only=found_now)
    today = _today()
    if b["items"] or b["not_in_file"]:
        if b["items"]:
            _attach(token, ft, f"Amazon-sourcing-cost-upload-{today}-SECOND-FILE.{b['ext']}", b["data"])
        _a("POST", f"/tasks/{ft}/stories", token, json={"data": {"text":
           ("Second file attached. It has only the costs that were missing before, so upload it as well as the first "
            "one. " if b["items"] else "The missing costs are now in Notion. ")
           + _summary_lines(b)}})
        # the task may already be complete after the first upload: open it again so the second file is seen
        _a("PUT", f"/tasks/{ft}", token, json={"data": {"completed": False, "due_on": str(today)}})
    with conn.cursor() as cur:
        cur.execute("""UPDATE cost_check_weeks SET state='file_ready', items=coalesce(items, 0) + %s, files_made=files_made+1, updated_at=now()
                       WHERE export_task_gid=%s""", (len(b["items"]), export_gid))
    return {"export_task": export_gid, "updated_file_items": len(b["items"])}


def _read_lists(conn, token, week, inv, by_fnsku, by_sku, am) -> dict | None:
    export_gid, _, ft = week
    stories = cm._asana_all(f"/tasks/{ft}/stories", token, {"opt_fields": "resource_subtype,text,created_by.gid"})
    with conn.cursor() as cur:
        cur.execute("SELECT story_gid FROM cost_check_comments")
        seen = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT to_regclass('cost_update_tasks') IS NOT NULL")
        if cur.fetchone()[0]:
            cur.execute("SELECT reimbursement_id FROM cost_update_tasks WHERE created_at > now() - interval '30 days'")
            tasked = {r[0] for r in cur.fetchall()}
        else:
            tasked = set()
    out = {"invoice": 0, "denied": 0, "skipped": 0}
    touched = False
    sec = {}
    for s in stories:
        if s.get("resource_subtype") != "comment_added" or s["gid"] in seen:
            continue
        rows = parse_lists(s.get("text") or "")
        with conn.cursor() as cur:
            cur.execute("INSERT INTO cost_check_comments (story_gid) VALUES (%s) ON CONFLICT DO NOTHING", (s["gid"],))
        if not rows:
            continue
        touched = True
        for r in rows:
            sku, units = inv.get(r["fnsku"], (r["sku"], 0))
            sku = sku or r["sku"]
            cost = by_fnsku.get(r["fnsku"]) or by_sku.get(sku.upper())
            amz = am.get(r["fnsku"]) or Decimal("0")
            why = ("no units at FBA" if not units else "ROP or SPL" if skip_sku(sku) else
                   "no cost in Notion" if cost is None else "Amazon already has our cost" if cost <= amz + TOL else
                   "already has a task" if r["fnsku"] in tasked else None)
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM cost_check_list_rows WHERE fnsku=%s AND status=%s AND export_task_gid=%s",
                            (r["fnsku"], r["status"], export_gid))
                if cur.fetchone():
                    continue
            gid = None
            if why:
                out["skipped"] += 1
            else:
                name = SEC_INVOICE if r["status"] == "invoice" else SEC_DENIED
                if name not in sec:
                    sec[name] = _section(token, name)
                head = f"ASIN {r['asin']}. Amazon's cost now: {_money(amz) if amz else 'none'}. {units} unit(s) at FBA."
                if r["status"] == "invoice":
                    title = f"Upload invoice | {sku} | {r['fnsku']} | our cost {_money(cost)}"
                    notes = (head + "\n1. Manage Your Sourcing Cost: find this FNSKU and upload the highlighted invoice "
                             "attached here.\n2. Move this task to 'Submitted: check in 2 days'.\n3. Check it went "
                             "through: approved = complete the task; denied = move to 'Updated sourcing cost: denied'.")
                else:
                    title = f"Open case: cost denied | {sku} | {r['fnsku']} | our cost {_money(cost)}"
                    notes = (head + f" Amazon's reason: {r['reason'] or 'not given'}.\n1. Open a case asking Amazon to "
                             "approve our cost for this FNSKU. Attach the highlighted invoice from this task and quote "
                             "the reason above.\n2. Put the case number in Case ID#.\n3. Move this task to 'Submitted: "
                             "check in 2 days'.\n4. Check it went through: approved = complete the task; declined = "
                             "open an SAS case with the same invoice.")
                data = {"name": title, "projects": [cm.PROJECT], "due_on": str(_today()), "notes": notes,
                        "memberships": [{"project": cm.PROJECT, "section": sec[name]}]}
                if cm.ASSIGNEE and cm.ASSIGNEE.lower() != "none":
                    data["assignee"] = cm.ASSIGNEE
                gid = _a("POST", "/tasks", token, json={"data": data})["gid"]
                tasked.add(r["fnsku"])
                out[r["status"]] += 1
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO cost_check_list_rows (fnsku, status, export_task_gid, task_gid, note)
                               VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                            (r["fnsku"], r["status"], export_gid, gid, why))
    if not touched:
        return None
    _a("POST", f"/tasks/{ft}/stories", token, json={"data": {"text":
       f"Lists read. Created {out['invoice']} invoice-needed task(s) and {out['denied']} denied task(s) for Azel. "
       f"Left out {out['skipped']} (no units at FBA, Amazon already has our cost, ROP or SPL, no cost in Notion, or "
       "it already has a task)."}})
    with conn.cursor() as cur:
        cur.execute("UPDATE cost_check_weeks SET state='lists_read', updated_at=now() WHERE export_task_gid=%s", (export_gid,))
    return {"export_task": export_gid, **out}


def process(conn, token: str) -> dict:
    """One pass over the weekly flow. Safe to run every day."""
    with conn.cursor() as cur:
        ensure_tables(cur)
    secs = cm.sections(token, create=False)
    if not secs.get("export"):
        return {"export_section": "missing"}
    inv = inventory(conn)
    by_fnsku, by_sku = notion_costs(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT fnsku, coalesce(approved, estimated) FROM amazon_sourcing_costs")
        am = {f: Decimal(v) for f, v in cur.fetchall() if v is not None}
        cur.execute("SELECT export_task_gid FROM cost_check_weeks")
        known = {r[0] for r in cur.fetchall()}
    out = {"started": [], "updated": [], "lists": [], "errors": []}
    # 1. a completed export task with a readable file that has not been handled yet
    for t in cm._asana_all(f"/sections/{secs['export']}/tasks", token, {"opt_fields": "name,completed,created_at,assignee.gid"}):
        if t["gid"] in known or not t.get("completed") or t.get("created_at", "")[:10] < START \
                or "upload amazon sourcing cost export" not in t["name"].lower():   # may be renamed "URGENT - ..."
            continue
        with conn.cursor() as cur:
            cur.execute("""SELECT attachment_gid FROM amazon_cost_files WHERE task_gid=%s AND rows > 0
                           ORDER BY loaded_at DESC LIMIT 1""", (t["gid"],))
            row = cur.fetchone()
        if not row:
            continue
        try:
            out["started"].append(_start_week(conn, token, secs, t, row[0], inv, by_fnsku, by_sku))
        except Exception as exc:
            out["errors"].append(f"start {t['gid']}: {type(exc).__name__}: {exc}"[:300])
    # 2 and 3. weeks in progress
    with conn.cursor() as cur:
        cur.execute("""SELECT export_task_gid, attachment_gid, file_task_gid, state FROM cost_check_weeks
                       WHERE created_at > now() - interval '28 days' ORDER BY created_at DESC""")
        weeks = cur.fetchall()
    for n, (export_gid, att, ft, state) in enumerate(weeks):
        try:
            if state == "waiting_costs" and n > 0:         # a newer export replaced this one: no more files on it
                with conn.cursor() as cur:
                    cur.execute("UPDATE cost_check_missing SET resolved_at=now() WHERE export_task_gid=%s AND resolved_at IS NULL",
                                (export_gid,))
                    cur.execute("UPDATE cost_check_weeks SET state='replaced', updated_at=now() WHERE export_task_gid=%s",
                                (export_gid,))
            elif state == "waiting_costs":
                r = _check_missing(conn, token, (export_gid, att, ft), inv, by_fnsku, by_sku)
                if r:
                    out["updated"].append(r)
            r = _read_lists(conn, token, (export_gid, att, ft), inv, by_fnsku, by_sku, am)
            if r:
                out["lists"].append(r)
        except Exception as exc:
            out["errors"].append(f"week {export_gid}: {type(exc).__name__}: {exc}"[:300])
    return out
