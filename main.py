"""
Removal Sync - Amazon SP-API -> Notion (dedupe mode)
Pulls GET_FBA_FULFILLMENT_REMOVAL_SHIPMENT_DETAIL_DATA and inserts one Notion
row per shipment line. Rows already in Notion (matched on
"order-id | sku | tracking-number") are skipped, never re-uploaded.

Env vars:
  LWA_CLIENT_ID, LWA_CLIENT_SECRET, SPAPI_REFRESH_TOKEN
  NOTION_TOKEN
  NOTION_DATABASE_ID    (or blank + NOTION_PARENT_PAGE_ID to auto-create)
Optional: MARKETPLACE_ID (default US), SPAPI_ENDPOINT
"""

import csv
import gzip
import io
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse

app = FastAPI(title="Removal Sync")


@app.exception_handler(Exception)
async def unhandled(request, exc):
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=500,
                        content={"detail": f"{type(exc).__name__}: {exc} (v3)"})

LWA_CLIENT_ID = os.environ.get("LWA_CLIENT_ID", "")
LWA_CLIENT_SECRET = os.environ.get("LWA_CLIENT_SECRET", "")
SPAPI_REFRESH_TOKEN = os.environ.get("SPAPI_REFRESH_TOKEN", "")
NOTION_TOKEN = os.environ.get("NOTION_TOKEN", "")
NOTION_DATABASE_ID = os.environ.get("NOTION_DATABASE_ID", "")
NOTION_PARENT_PAGE_ID = os.environ.get("NOTION_PARENT_PAGE_ID", "")
MARKETPLACE_ID = os.environ.get("MARKETPLACE_ID", "ATVPDKIKX0DER")
SPAPI_ENDPOINT = os.environ.get("SPAPI_ENDPOINT", "https://sellingpartnerapi-na.amazon.com")

SHIPMENT_REPORT = "GET_FBA_FULFILLMENT_REMOVAL_SHIPMENT_DETAIL_DATA"
NOTION_VERSION = "2022-06-28"
NOTION_API = "https://api.notion.com/v1"


# ---------------------------------------------------------------- SP-API ----

def lwa_token() -> str:
    r = requests.post(
        "https://api.amazon.com/auth/o2/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": SPAPI_REFRESH_TOKEN,
            "client_id": LWA_CLIENT_ID,
            "client_secret": LWA_CLIENT_SECRET,
        },
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def request_report(token: str, start_iso: str, end_iso: str) -> str:
    r = requests.post(
        f"{SPAPI_ENDPOINT}/reports/2021-06-30/reports",
        headers={"x-amz-access-token": token, "Content-Type": "application/json"},
        json={
            "reportType": SHIPMENT_REPORT,
            "marketplaceIds": [MARKETPLACE_ID],
            "dataStartTime": start_iso,
            "dataEndTime": end_iso,
        },
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["reportId"]


def poll_report(token: str, report_id: str, timeout_s: int = 600) -> str | None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        r = requests.get(
            f"{SPAPI_ENDPOINT}/reports/2021-06-30/reports/{report_id}",
            headers={"x-amz-access-token": token},
            timeout=30,
        )
        r.raise_for_status()
        body = r.json()
        status = body.get("processingStatus")
        if status == "DONE":
            return body["reportDocumentId"]
        if status == "CANCELLED":
            return None  # no data in range
        if status == "FATAL":
            detail = f"Report {report_id} FATAL"
            doc_id = body.get("reportDocumentId")
            if doc_id:
                try:  # Amazon attaches an error document explaining the failure
                    detail += " — Amazon says: " + download_report(token, doc_id)[:500]
                except Exception as e:
                    detail += f" — error doc fetch failed: {e}"
            else:
                detail += " — no error document provided (v2)"
            raise HTTPException(502, detail)
        time.sleep(15)
    raise HTTPException(504, f"Timed out waiting for report {report_id}")


def download_report(token: str, document_id: str) -> str:
    r = requests.get(
        f"{SPAPI_ENDPOINT}/reports/2021-06-30/documents/{document_id}",
        headers={"x-amz-access-token": token},
        timeout=30,
    )
    r.raise_for_status()
    doc = r.json()
    raw = requests.get(doc["url"], timeout=120).content
    if doc.get("compressionAlgorithm") == "GZIP":
        raw = gzip.decompress(raw)
    return raw.decode("utf-8", errors="replace")


def parse_tsv(text: str) -> list[dict]:
    if not text.strip():
        return []
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    return [{(k or "").strip().lower(): (v or "").strip() for k, v in row.items()} for row in reader]


# ---------------------------------------------------------------- Notion ----

def notion_headers() -> dict:
    return {
        "Authorization": f"Bearer {NOTION_TOKEN}",
        "Notion-Version": NOTION_VERSION,
        "Content-Type": "application/json",
    }


DB_SCHEMA = {
    "Key": {"title": {}},
    "Request Date": {"date": {}},
    "Order ID": {"rich_text": {}},
    "Shipment Date": {"date": {}},
    "SKU": {"rich_text": {}},
    "FNSKU": {"rich_text": {}},
    "Disposition": {"select": {}},
    "Shipped Qty": {"number": {}},
    "Carrier": {"rich_text": {}},
    "Tracking Number": {"rich_text": {}},
    "Removal Order Type": {"select": {}},
    "Order Source": {"rich_text": {}},
    "Shipment ID": {"rich_text": {}},
}


def ensure_database() -> str:
    global NOTION_DATABASE_ID
    if NOTION_DATABASE_ID:
        return NOTION_DATABASE_ID
    if not NOTION_PARENT_PAGE_ID:
        raise HTTPException(500, "Set NOTION_DATABASE_ID or NOTION_PARENT_PAGE_ID")
    r = requests.post(
        f"{NOTION_API}/databases",
        headers=notion_headers(),
        json={
            "parent": {"type": "page_id", "page_id": NOTION_PARENT_PAGE_ID},
            "title": [{"type": "text", "text": {"content": "FBA Removal Shipments"}}],
            "properties": DB_SCHEMA,
        },
        timeout=30,
    )
    r.raise_for_status()
    NOTION_DATABASE_ID = r.json()["id"]
    return NOTION_DATABASE_ID


def existing_rows(db_id: str) -> dict[str, tuple[str, float | None]]:
    """Fetch every Key already in the database -> (page_id, shipped_qty)."""
    rows: dict[str, tuple[str, float | None]] = {}
    cursor = None
    while True:
        payload = {"page_size": 100}
        if cursor:
            payload["start_cursor"] = cursor
        r = requests.post(f"{NOTION_API}/databases/{db_id}/query",
                          headers=notion_headers(), json=payload, timeout=60)
        r.raise_for_status()
        body = r.json()
        for page in body.get("results", []):
            props = page.get("properties", {})
            title = props.get("Key", {}).get("title", [])
            if title:
                key = "".join(t.get("plain_text", "") for t in title)
                qty = props.get("Shipped Qty", {}).get("number")
                rows[key] = (page["id"], qty)
        if not body.get("has_more"):
            return rows
        cursor = body.get("next_cursor")
        time.sleep(0.34)


def aggregate_rows(rows: list[dict]) -> list[dict]:
    """Collapse report lines sharing the same key; sum shipped-quantity."""
    agg: dict[str, dict] = {}
    for row in rows:
        key = row_key(row)
        if key not in agg:
            agg[key] = dict(row)
        else:
            q1 = _num(agg[key].get("shipped-quantity", "")) or 0
            q2 = _num(row.get("shipped-quantity", "")) or 0
            agg[key]["shipped-quantity"] = str(int(q1 + q2) if (q1 + q2).is_integer() else q1 + q2)
            # keep earliest shipment date on the row
            d1, d2 = agg[key].get("shipment-date", ""), row.get("shipment-date", "")
            if d2 and (not d1 or d2 < d1):
                agg[key]["shipment-date"] = d2
    return list(agg.values())


def row_key(row: dict) -> str:
    return " | ".join([row.get("order-id", ""), row.get("sku", ""),
                       row.get("tracking-number", "")])


def _rt(v: str):
    return {"rich_text": [{"text": {"content": v[:2000]}}] if v else []}


def _sel(v: str):
    return {"select": {"name": v[:100]}} if v else {"select": None}


def _num(v: str):
    try:
        return float(v) if v not in ("", None) else None
    except ValueError:
        return None


def _date(v: str):
    if not v:
        return None
    return {"date": {"start": v.strip().replace(" ", "T", 1)}}


def build_properties(row: dict) -> dict:
    props = {
        "Key": {"title": [{"text": {"content": row_key(row)[:2000]}}]},
        "Order ID": _rt(row.get("order-id", "")),
        "SKU": _rt(row.get("sku", "")),
        "FNSKU": _rt(row.get("fnsku", "")),
        "Disposition": _sel(row.get("disposition", "")),
        "Shipped Qty": {"number": _num(row.get("shipped-quantity", ""))},
        "Carrier": _rt(row.get("carrier", "")),
        "Tracking Number": _rt(row.get("tracking-number", "")),  # text: no truncation / sci notation
        "Removal Order Type": _sel(row.get("removal-order-type", "")),
        "Order Source": _rt(row.get("order-source", "")),
        "Shipment ID": _rt(row.get("shipment-id", "")),
    }
    rd = _date(row.get("request-date", ""))
    if rd:
        props["Request Date"] = rd
    sd = _date(row.get("shipment-date", ""))
    if sd:
        props["Shipment Date"] = sd
    return props


def create_page(db_id: str, row: dict):
    r = requests.post(f"{NOTION_API}/pages", headers=notion_headers(),
                      json={"parent": {"database_id": db_id},
                            "properties": build_properties(row)}, timeout=30)
    r.raise_for_status()


# ------------------------------------------------------------------ routes --

# Box de-duplication lives in its own module. Mounting it is wrapped so that a
# problem there can never stop the removal sync itself from starting.
try:
    from dedupe import router as dedupe_router
    app.include_router(dedupe_router)
except Exception as _dedupe_exc:  # pragma: no cover
    print(f"dedupe router not mounted: {type(_dedupe_exc).__name__}: {_dedupe_exc}")

# Inventory Ledger -> Postgres sync (see ledger.py). Same isolation as dedupe.
try:
    from ledger import router as ledger_router
    app.include_router(ledger_router)
except Exception as _ledger_exc:  # pragma: no cover
    print(f"ledger router not mounted: {type(_ledger_exc).__name__}: {_ledger_exc}")

# Reimbursements + customer returns -> Postgres (see claims_data.py). Same isolation.
try:
    from claims_data import router as claims_data_router
    app.include_router(claims_data_router)
except Exception as _claims_exc:  # pragma: no cover
    print(f"claims data router not mounted: {type(_claims_exc).__name__}: {_claims_exc}")

try:
    from google_mail import router as google_mail_router
    app.include_router(google_mail_router)
except Exception as _google_mail_exc:  # pragma: no cover
    print(f"google mail not mounted: {type(_google_mail_exc).__name__}: {_google_mail_exc}")

try:
    from agent_payment import router as agent_payment_router
    app.include_router(agent_payment_router)
except Exception as _agent_payment_exc:  # pragma: no cover
    print(f"payment accuracy agent not mounted: {type(_agent_payment_exc).__name__}: {_agent_payment_exc}")

try:
    from weekly_report import router as weekly_report_router
    app.include_router(weekly_report_router)
except Exception as _weekly_report_exc:  # pragma: no cover
    print(f"weekly report not mounted: {type(_weekly_report_exc).__name__}: {_weekly_report_exc}")

try:
    from agent_fees import router as agent_fees_router
    app.include_router(agent_fees_router)
except Exception as _agent_fees_exc:  # pragma: no cover
    print(f"fee check not mounted: {type(_agent_fees_exc).__name__}: {_agent_fees_exc}")

try:
    from agent_warehouse import router as agent_warehouse_router
    app.include_router(agent_warehouse_router)
except Exception as _agent_warehouse_exc:  # pragma: no cover
    print(f"warehouse agent not mounted: {type(_agent_warehouse_exc).__name__}: {_agent_warehouse_exc}")

try:
    from agent_refunds import router as agent_refunds_router
    app.include_router(agent_refunds_router)
except Exception as _agent_refunds_exc:  # pragma: no cover
    print(f"refunds agent not mounted: {type(_agent_refunds_exc).__name__}: {_agent_refunds_exc}")

try:
    from agent_shipments import router as agent_shipments_router
    app.include_router(agent_shipments_router)
except Exception as _agent_shipments_exc:  # pragma: no cover
    print(f"shipments agent not mounted: {type(_agent_shipments_exc).__name__}: {_agent_shipments_exc}")

# Read-only "Ledger" connector for Claude (see mcp_ledger.py).
try:
    from mcp_ledger import router as mcp_ledger_router
    app.include_router(mcp_ledger_router)
except Exception as _mcp_exc:  # pragma: no cover
    print(f"ledger connector not mounted: {type(_mcp_exc).__name__}: {_mcp_exc}")

# Manual upload of Seller Central ledger exports (see ledger_import.py).
try:
    from ledger_import import router as ledger_import_router
    app.include_router(ledger_import_router)
except Exception as _imp_exc:  # pragma: no cover
    print(f"ledger import not mounted: {type(_imp_exc).__name__}: {_imp_exc}")


@app.head("/")
@app.get("/", response_class=HTMLResponse)
def home():
    return """<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
    <body style="font-family:sans-serif;max-width:480px;margin:40px auto;padding:0 16px">
    <h2>FBA Removal Shipments &rarr; Notion</h2>
    <p style="color:#666">Already-uploaded tracking rows are skipped automatically.</p>
    <label>Days back: <input id=d type=number value=30 style="width:70px"></label>
    <button onclick="run()" style="margin-left:12px;padding:8px 20px">Run Sync</button>
    <button onclick="location.href='/preview?days='+d.value" style="margin-left:8px;padding:8px 20px">Preview CSV (no Notion)</button>
    <pre id=out style="background:#f4f4f4;padding:12px;white-space:pre-wrap"></pre>
    <script>
    async function run(){
      out.textContent='Running... (Amazon report generation can take a few minutes)';
      try{
        const r=await fetch('/sync?days='+d.value,{method:'POST'});
        out.textContent=JSON.stringify(await r.json(),null,2);
      }catch(e){out.textContent='Error: '+e}
    }
    </script>"""


CSV_COLUMNS = ["request-date", "order-id", "shipment-date", "sku", "fnsku",
               "disposition", "shipped-quantity", "carrier", "tracking-number",
               "removal-order-type", "order-source", "shipment-id"]


def list_recent_reports(token: str, hours_back: int = 48) -> list[dict]:
    since = (datetime.now(timezone.utc) - timedelta(hours=hours_back)).strftime("%Y-%m-%dT%H:%M:%SZ")
    r = requests.get(
        f"{SPAPI_ENDPOINT}/reports/2021-06-30/reports",
        headers={"x-amz-access-token": token},
        params={"reportTypes": SHIPMENT_REPORT, "createdSince": since, "pageSize": 100},
        timeout=30,
    )
    r.raise_for_status()
    return r.json().get("reports", [])


def _parse_dt(v: str):
    try:
        return datetime.fromisoformat(v.strip().replace(" ", "T", 1))
    except Exception:
        return None


def filter_rows_to_window(rows: list[dict], start: datetime, end: datetime) -> list[dict]:
    """Keep rows whose shipment-date (or request-date if blank) falls in window."""
    kept = []
    for row in rows:
        dt = _parse_dt(row.get("shipment-date", "")) or _parse_dt(row.get("request-date", ""))
        if dt is None or (start <= dt <= end):
            kept.append(row)
    return kept


def pull_report_rows(days: int, force_new: bool = False) -> tuple[list[dict], str]:
    for name, val in [("LWA_CLIENT_ID", LWA_CLIENT_ID), ("LWA_CLIENT_SECRET", LWA_CLIENT_SECRET),
                      ("SPAPI_REFRESH_TOKEN", SPAPI_REFRESH_TOKEN)]:
        if not val:
            raise HTTPException(500, f"Missing env var: {name}")
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=days)
    start_iso = start.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = end.strftime("%Y-%m-%dT%H:%M:%SZ")
    token = lwa_token()

    # Always request the exact window first.
    try:
        report_id = request_report(token, start_iso, end_iso)
        doc_id = poll_report(token, report_id)
        rows = parse_tsv(download_report(token, doc_id)) if doc_id else []
        return rows, f"{start_iso} -> {end_iso}"
    except HTTPException as e:
        if e.status_code != 502:
            raise
        fatal_error = e

    # Fresh request FATALed (usually the ~2h frequency throttle).
    # Fall back to the most recent completed report and trim to the window.
    for rep in list_recent_reports(token, hours_back=6):
        if rep.get("processingStatus") == "DONE" and rep.get("reportDocumentId"):
            rows = parse_tsv(download_report(token, rep["reportDocumentId"]))
            rows = filter_rows_to_window(rows, start, end)
            window = (f"{start_iso} -> {end_iso} "
                      f"(fresh request throttled; rows trimmed from reused report "
                      f"{rep['reportId']} created {rep.get('createdTime','?')})")
            return rows, window

    raise fatal_error


@app.get("/reports")
def recent_reports(hours: int = Query(48, ge=1, le=720)):
    """Debug: show recent report requests for this type and their statuses."""
    token = lwa_token()
    reps = list_recent_reports(token, hours_back=hours)
    return [{"reportId": r.get("reportId"),
             "status": r.get("processingStatus"),
             "created": r.get("createdTime"),
             "dataWindow": f"{r.get('dataStartTime','?')} -> {r.get('dataEndTime','?')}",
             "hasDocument": bool(r.get("reportDocumentId"))} for r in reps]


@app.post("/preview")
@app.get("/preview")
def preview(days: int = Query(30, ge=1, le=540), force_new: bool = Query(False)):
    """Pull from Amazon and return the CSV. NO Notion writes."""
    rows, window = pull_report_rows(days, force_new)
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=CSV_COLUMNS, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        writer.writerow({c: row.get(c, "") for c in CSV_COLUMNS})
    return PlainTextResponse(
        out.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition":
                 f'attachment; filename="removal_shipments_preview_{days}d.csv"',
                 "X-Window": window, "X-Rows": str(len(rows))},
    )


@app.post("/sync")
def sync(days: int = Query(30, ge=1, le=540)):
    if not NOTION_TOKEN:
        raise HTTPException(500, "Missing env var: NOTION_TOKEN")
    days = max(days, 30)   # Amazon adds boxes to the report late: a shorter window skips them for good
    rows, window = pull_report_rows(days)  # reuses recent DONE report when available

    db_id = ensure_database()
    existing = existing_rows(db_id)
    rows = aggregate_rows(rows)  # same key within one report -> one row, qty summed

    created = skipped = qty_updated = errors = 0
    error_samples = []
    for row in rows:
        key = row_key(row)
        new_qty = _num(row.get("shipped-quantity", ""))
        if key in existing:
            page_id, old_qty = existing[key]
            if new_qty is not None and old_qty is not None and new_qty > old_qty:
                try:  # late-arriving line under same tracking: bump the qty
                    r = requests.patch(f"{NOTION_API}/pages/{page_id}",
                                       headers=notion_headers(),
                                       json={"properties": {"Shipped Qty": {"number": new_qty}}},
                                       timeout=30)
                    r.raise_for_status()
                    qty_updated += 1
                except Exception as e:
                    errors += 1
                    if len(error_samples) < 10:
                        error_samples.append(f"{key}: {e}")
                time.sleep(0.34)
            else:
                skipped += 1
            continue
        try:
            create_page(db_id, row)
            existing[key] = ("", new_qty)
            created += 1
        except Exception as e:
            errors += 1
            if len(error_samples) < 10:
                error_samples.append(f"{key}: {e}")
        time.sleep(0.34)  # Notion ~3 req/s

    return {
        "window": window,
        "report_rows": len(rows),
        "already_in_notion_skipped": skipped,
        "created": created,
        "qty_updated": qty_updated,
        "errors": errors,
        "error_samples": error_samples,
        "notion_database_id": db_id,
    }
