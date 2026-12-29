"""Pokemon card app — USD price table from pokemon.gold.card_prices.

The app runs on its own service principal (OAuth is injected by Databricks
Apps) and queries the gold table through the Databricks SDK statement
execution API on the workspace SQL warehouse.
"""
import inspect
import json
import os
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition
from flask import Flask, jsonify, request

app = Flask(__name__)

TABLE = "pokemon.gold.card_prices"
WAREHOUSE_ID = "0617fb9f1ed139be"  # Serverless Starter Warehouse
CACHE_TTL_SECONDS = 300

QUERY = f"""
SELECT card_id, card_name, rarity, variant, type, condition_or_grade,
       company, is_signed, low, high, market, front_image_url
FROM {TABLE}
WHERE abs(hash(card_id)) % 85 = 0
ORDER BY card_name, card_id, variant
"""

# Full-table results exceed the INLINE 26 MB statement limit, so the app
# serves a deterministic per-card sample (every row of ~1 in 85 cards) and
# reports the true total alongside it.
TOTAL_QUERY = "SELECT COUNT(*) AS total FROM " + TABLE

# Paginated browse over the FULL table (card library): stable ordering +
# LIMIT/OFFSET keeps every page far below the INLINE 26 MB limit. page and
# per_page are cast to int before formatting, so no injection risk.
PAGE_SIZE_DEFAULT = 200
PAGE_SIZE_MAX = 500


def paged_query(per_page, offset):
    return (
        "SELECT card_id, card_name, rarity, variant, type, condition_or_grade,\n"
        "       company, is_signed, low, high, market, front_image_url\n"
        "FROM " + TABLE +
        " ORDER BY card_name, card_id, variant"
        " LIMIT " + str(int(per_page)) + " OFFSET " + str(int(offset))
    )


_total_cache = {"value": None, "fetched_at": 0.0}


def _run_rows(sql):
    """Run one statement and return (rows-as-dicts, error)."""
    try:
        w = WorkspaceClient()
        execute = w.statement_execution.execute_statement
        sql_kwarg = "sql" if "sql" in inspect.signature(execute).parameters else "statement"
        return _run_statement(execute, sql_kwarg, sql), None
    except Exception as exc:
        return None, str(exc)


def _fetch_total():
    now = time.time()
    if _total_cache["value"] is not None and now - _total_cache["fetched_at"] < CACHE_TTL_SECONDS:
        return _total_cache["value"]
    rows, error = _run_rows(TOTAL_QUERY)
    if rows is not None:
        _total_cache.update(value=int(rows[0]["total"]), fetched_at=now)
        return _total_cache["value"]
    return None

# One row per card over the FULL table (aggregated in SQL, so the result
# stays far below the INLINE byte limit): average market price plus the
# card's distinct conditions/grades, companies, and variants as arrays.
ANALYTICS_QUERY = (
    "SELECT card_id, MAX(card_name) AS card_name, MAX(rarity) AS rarity, "
    "ROUND(AVG(market), 2) AS avg_market, COUNT(*) AS entries, "
    "COLLECT_SET(condition_or_grade) AS condition_or_grade, "
    "COLLECT_SET(company) AS company, "
    "COLLECT_SET(variant) AS variant "
    "FROM " + TABLE + " GROUP BY card_id"
)

_NUMERIC_TYPES = {"DOUBLE", "FLOAT", "INT", "LONG", "DECIMAL"}
_cache = {"fetched_at": 0.0, "rows": None, "total": None, "error": None}


def _enum_str(v):
    """SDK versions return enums or plain strings; normalize to the name."""
    return v.value if hasattr(v, "value") else str(v)


def fetch_card_prices(force: bool = False):
    """Return (rows, error); serves cached rows for CACHE_TTL_SECONDS."""
    now = time.time()
    if (
        not force
        and _cache["rows"] is not None
        and now - _cache["fetched_at"] < CACHE_TTL_SECONDS
    ):
        return _cache["rows"], _cache["error"]

    rows, error, total = None, None, None
    try:
        w = WorkspaceClient()
        # SDK versions differ: newer use sql=, older use statement=.
        execute = w.statement_execution.execute_statement
        sql_kwarg = "sql" if "sql" in inspect.signature(execute).parameters else "statement"
        stmt = execute(
            **{sql_kwarg: QUERY},
            warehouse_id=WAREHOUSE_ID,
            disposition=Disposition.INLINE,
            wait_timeout="50s",
        )
        if _enum_str(stmt.status.state) != "SUCCEEDED":
            message = (
                stmt.status.error.message
                if stmt.status.error
                else _enum_str(stmt.status.state)
            )
            raise RuntimeError(f"Statement did not succeed: {message}")
        names = [column.name for column in stmt.manifest.schema.columns]
        types = [_enum_str(column.type_name) for column in stmt.manifest.schema.columns]
        rows = []
        for values in stmt.result.data_array or []:
            row = {}
            for name, type_name, value in zip(names, types, values):
                if value is None:
                    row[name] = None
                elif type_name == "BOOLEAN":
                    row[name] = str(value).lower() == "true"
                elif type_name in _NUMERIC_TYPES:
                    row[name] = float(value)
                else:
                    row[name] = value
            rows.append(row)
        total_stmt = execute(
            **{sql_kwarg: TOTAL_QUERY},
            warehouse_id=WAREHOUSE_ID,
            disposition=Disposition.INLINE,
            wait_timeout="50s",
        )
        if _enum_str(total_stmt.status.state) == "SUCCEEDED":
            total = int(float(total_stmt.result.data_array[0][0]))
    except Exception as exc:  # surface any error to the UI instead of crashing
        error = str(exc)

    if rows is not None:
        _cache.update(fetched_at=now, rows=rows, total=total, error=error)
        return rows, error
    # Failed refresh: fall back to stale rows if we have them.
    return _cache["rows"], error or "Failed to load card prices"


@app.get("/api/prices")
def api_prices():
    # Paged browse mode: ?page=N&per_page=M walks the FULL table (library).
    page_param = request.args.get("page")
    if page_param:
        try:
            page = max(1, int(page_param))
            per_page = min(PAGE_SIZE_MAX,
                           max(1, int(request.args.get("per_page") or PAGE_SIZE_DEFAULT)))
        except ValueError:
            return jsonify({"error": "page and per_page must be integers"}), 400
        rows, error = _run_rows(paged_query(per_page, (page - 1) * per_page))
        if rows is None:
            return jsonify({"error": error}), 502
        total = _fetch_total()
        pages = max(1, -(-total // per_page)) if total else 1
        return jsonify({"rows": rows, "page": page, "per_page": per_page,
                         "total": total, "pages": pages, "warning": error})
    # Sample mode (carousel + default): deterministic 1-in-85 card sample.
    rows, error = fetch_card_prices()
    if rows is None:
        return jsonify({"error": error}), 502
    return jsonify({"rows": rows, "count": len(rows),
                     "total": _cache.get("total"), "warning": error})


_analytics_cache = {"fetched_at": 0.0, "cards": None, "error": None}


def fetch_analytics(force: bool = False):
    """Return (cards, error); one aggregated row per card, cached 5 min."""
    now = time.time()
    if (
        not force
        and _analytics_cache["cards"] is not None
        and now - _analytics_cache["fetched_at"] < CACHE_TTL_SECONDS
    ):
        return _analytics_cache["cards"], _analytics_cache["error"]

    cards, error = None, None
    try:
        w = WorkspaceClient()
        execute = w.statement_execution.execute_statement
        sql_kwarg = "sql" if "sql" in inspect.signature(execute).parameters else "statement"
        stmt = execute(
            **{sql_kwarg: ANALYTICS_QUERY},
            warehouse_id=WAREHOUSE_ID,
            disposition=Disposition.INLINE,
            wait_timeout="50s",
        )
        if _enum_str(stmt.status.state) != "SUCCEEDED":
            message = (
                stmt.status.error.message
                if stmt.status.error
                else _enum_str(stmt.status.state)
            )
            raise RuntimeError(f"Statement did not succeed: {message}")
        names = [column.name for column in stmt.manifest.schema.columns]
        types = [_enum_str(column.type_name) for column in stmt.manifest.schema.columns]
        cards = []
        for values in stmt.result.data_array or []:
            row = {}
            for name, type_name, value in zip(names, types, values):
                if value is None:
                    row[name] = None
                elif type_name == "BOOLEAN":
                    row[name] = str(value).lower() == "true"
                elif type_name in _NUMERIC_TYPES:
                    row[name] = float(value)
                elif type_name == "ARRAY":
                    try:
                        row[name] = json.loads(value)
                    except (ValueError, TypeError):
                        row[name] = []
                else:
                    row[name] = value
            cards.append(row)
    except Exception as exc:
        error = str(exc)

    if cards is not None:
        _analytics_cache.update(fetched_at=now, cards=cards, error=error)
        return cards, error
    return _analytics_cache["cards"], error or "Failed to load card analytics"


@app.get("/api/analytics")
def api_analytics():
    cards, error = fetch_analytics()
    if cards is None:
        return jsonify({"error": error}), 502
    total_entries = sum(int(c.get("entries") or 0) for c in cards)
    return jsonify({"cards": cards, "count": len(cards),
                     "total_entries": total_entries, "warning": error})


# Graded-card analytics dataset: graded rows with numeric grades only.
# Silver/gold still keep non-numeric labels (auth, Authentic, AUTHENTIC,
# altered) for completeness, but this dataset excludes them — only grades
# like '8', '9.5', '10' are counted. (g8-style codes were normalized to
# numbers when the silver layer was built.)
GRADED_WHERE = (" FROM " + TABLE + " WHERE type = 'graded' AND "
                "condition_or_grade RLIKE '^[0-9]+(\\.[0-9]+)?$'")

# Scatter: one bubble per (company, grade, log-spaced price bucket). Buckets are
# 1/6 of a natural-log unit wide (~18% price steps), which keeps ~246k
# graded rows down to ~1k points; COUNT(*) is the bubble weight.
GRADED_SCATTER_QUERY = (
    "SELECT company, CAST(condition_or_grade AS DOUBLE) AS grade, "
    "ROUND(EXP((FLOOR(LN(GREATEST(market, 0.01)) * 6) + 0.5) / 6), 4) AS price, "
    "COUNT(*) AS n" + GRADED_WHERE +
    " GROUP BY company, CAST(condition_or_grade AS DOUBLE), "
    "FLOOR(LN(GREATEST(market, 0.01)) * 6) ORDER BY 1, 2, 3"
)

# Bar chart: how many graded cards received each numeric grade.
GRADED_COUNT_QUERY = (
    "SELECT CAST(condition_or_grade AS DOUBLE) AS grade, COUNT(*) AS n"
    + GRADED_WHERE + " GROUP BY 1 ORDER BY 1"
)

# Heatmap: cards per (grading company, numeric grade).
GRADED_HEAT_QUERY = (
    "SELECT company, CAST(condition_or_grade AS DOUBLE) AS grade, COUNT(*) AS n"
    + GRADED_WHERE + " GROUP BY 1, 2 ORDER BY 1, 2"
)

# Distinct values over the FULL table so the estimator dropdowns still
# offer raw conditions (Near Mint, ...) alongside numeric grades.
RARITY_LIST_QUERY = ("SELECT DISTINCT rarity FROM " + TABLE +
                     " WHERE rarity IS NOT NULL ORDER BY 1")
COND_LIST_QUERY = ("SELECT DISTINCT condition_or_grade FROM " + TABLE +
                   " WHERE condition_or_grade IS NOT NULL ORDER BY 1")

_graded_cache = {"fetched_at": 0.0, "payload": None, "error": None}


def _run_statement(execute, sql_kwarg, sql):
    """Run one SQL statement and return its rows as a list of dicts."""
    stmt = execute(
        **{sql_kwarg: sql},
        warehouse_id=WAREHOUSE_ID,
        disposition=Disposition.INLINE,
        wait_timeout="50s",
    )
    if _enum_str(stmt.status.state) != "SUCCEEDED":
        message = (
            stmt.status.error.message
            if stmt.status.error
            else _enum_str(stmt.status.state)
        )
        raise RuntimeError(f"Statement did not succeed: {message}")
    names = [column.name for column in stmt.manifest.schema.columns]
    types = [_enum_str(column.type_name) for column in stmt.manifest.schema.columns]
    rows = []
    for values in stmt.result.data_array or []:
        row = {}
        for name, type_name, value in zip(names, types, values):
            if value is None:
                row[name] = None
            elif type_name == "BOOLEAN":
                row[name] = str(value).lower() == "true"
            elif type_name in _NUMERIC_TYPES:
                row[name] = float(value)
            else:
                row[name] = value
        rows.append(row)
    return rows


def fetch_graded(force: bool = False):
    """Return (payload, error); graded-card analytics, cached 5 min."""
    now = time.time()
    if (
        not force
        and _graded_cache["payload"] is not None
        and now - _graded_cache["fetched_at"] < CACHE_TTL_SECONDS
    ):
        return _graded_cache["payload"], _graded_cache["error"]

    payload, error = None, None
    try:
        w = WorkspaceClient()
        execute = w.statement_execution.execute_statement
        sql_kwarg = "sql" if "sql" in inspect.signature(execute).parameters else "statement"
        payload = {
            "scatter": _run_statement(execute, sql_kwarg, GRADED_SCATTER_QUERY),
            "grades": _run_statement(execute, sql_kwarg, GRADED_COUNT_QUERY),
            "heat": _run_statement(execute, sql_kwarg, GRADED_HEAT_QUERY),
            "rarities": [r["rarity"] for r in
                         _run_statement(execute, sql_kwarg, RARITY_LIST_QUERY)],
            "conds": [r["condition_or_grade"] for r in
                      _run_statement(execute, sql_kwarg, COND_LIST_QUERY)],
        }
        payload["total"] = sum(int(g["n"]) for g in payload["grades"])
    except Exception as exc:  # surface any error to the UI instead of crashing
        error = str(exc)

    if payload is not None:
        _graded_cache.update(fetched_at=now, payload=payload, error=error)
        return payload, error
    # Failed refresh: fall back to the stale payload if we have one.
    return _graded_cache["payload"], error or "Failed to load graded analytics"


@app.get("/api/graded")
def api_graded():
    payload, error = fetch_graded()
    if payload is None:
        return jsonify({"error": error}), 502
    return jsonify({**payload, "warning": error})


def _sql_string(value):
    """Render a user-supplied value as a safe SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def _sql_equals(column, value):
    """Equality predicate; the UI label 'N/A' means SQL NULL in the data."""
    if value == "N/A":
        return column + " IS NULL"
    return column + " = " + _sql_string(value)


FORECAST_BASE = (
    "SELECT COUNT(*) AS n, COUNT(DISTINCT card_id) AS cards, "
    "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY market) AS low, "
    "PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY market) AS market, "
    "PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY market) AS high "
    "FROM " + TABLE + " WHERE "
)


@app.get("/api/forecast")
def api_forecast():
    """Estimate market/low/high price percentiles for a card + attributes."""
    card = (request.args.get("card") or "").strip()
    rarity = (request.args.get("rarity") or "").strip()
    ctype = (request.args.get("type") or "").strip()
    cond = (request.args.get("condition_or_grade") or "").strip()
    if not card:
        return jsonify({"error": "Enter a card name to estimate"}), 400

    like = _sql_string("%" + card + "%")
    name_pred = "(card_name ILIKE " + like + " OR card_id ILIKE " + like + ")"

    tier1 = [name_pred]
    tier2 = [name_pred]
    if rarity:
        tier1.append(_sql_equals("rarity", rarity))
    if ctype:
        tier1.append(_sql_equals("type", ctype))
    if cond:
        tier1.append(_sql_equals("condition_or_grade", cond))
        tier2.append(_sql_equals("condition_or_grade", cond))

    tiers = [("card + filters", tier1)]
    if cond:
        tiers.append(("card + condition", tier2))
    tiers.append(("card only", [name_pred]))

    try:
        w = WorkspaceClient()
        execute = w.statement_execution.execute_statement
        sql_kwarg = "sql" if "sql" in inspect.signature(execute).parameters else "statement"
        for label, preds in tiers:
            stmt = execute(
                **{sql_kwarg: FORECAST_BASE + " AND ".join(preds)},
                warehouse_id=WAREHOUSE_ID,
                disposition=Disposition.INLINE,
                wait_timeout="50s",
            )
            if _enum_str(stmt.status.state) != "SUCCEEDED":
                message = (
                    stmt.status.error.message
                    if stmt.status.error
                    else _enum_str(stmt.status.state)
                )
                raise RuntimeError("Statement did not succeed: " + message)
            vals = stmt.result.data_array or []
            if not vals:
                continue
            n, cards, low, market, high = vals[0]
            if not n or int(n) == 0:
                continue
            return jsonify({
                "tier": label,
                "matched": int(n),
                "cards": int(cards),
                "market": float(market) if market is not None else None,
                "low": float(low) if low is not None else None,
                "high": float(high) if high is not None else None,
            })
        return jsonify({"error": "No prices found for a card matching '" + card + "'"}), 404
    except Exception as exc:
        return jsonify({"error": str(exc)}), 502


PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Card Library &mdash; Pokemon Card App</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2064%2064'%3E%3Ccircle%20cx='32'%20cy='32'%20r='28'%20fill='%23fff'%20stroke='%2323252b'%20stroke-width='5'/%3E%3Cpath%20d='M4%2032a28%2028%200%200%201%2056%200z'%20fill='%23e3350d'/%3E%3Cpath%20d='M4%2032h56'%20stroke='%2323252b'%20stroke-width='6'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='11'%20fill='%2323252b'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='6'%20fill='%23fff'/%3E%3C/svg%3E">
<style>
  :root { color-scheme: light; --bg:#f5f6fa; --panel:rgba(255,255,255,0.94);
          --border:#d9dbe4; --text:#23263a; --muted:#6e7491; --accent:#f7c948; }
  * { box-sizing: border-box; }
  body { margin:0;
         background:url('https://platform.theverge.com/wp-content/uploads/sites/2/chorus/uploads/chorus_asset/file/6839749/pokemon.0.png?quality=90&strip=all&crop=6.1364643331856%2C0%2C87.727071333629%2C100&w=2400') center center / cover no-repeat fixed;
         color:var(--text);
         font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
  .overlay { position:fixed; inset:0; background:rgba(255,255,255,0.94); z-index:0; pointer-events:none; }
  header { position:relative; z-index:1; padding: 1rem 1.5rem; border-bottom: 1px solid var(--border); }
  header .back { position:absolute; right:1.5rem; top:1.2rem; color:var(--muted);
                 text-decoration:none; font-size:.85rem; border:1px solid var(--border);
                 padding:.35rem .7rem; border-radius:8px; background:#ffffffcc; }
  header .back:hover { color:var(--text); border-color:var(--accent); }
  @font-face { font-family:"Pokemon Solid"; src:url("/static/fonts/PokemonSolid.ttf") format("truetype"); }
  header h1 { margin:0; font-size:1.4rem; font-family:"Pokemon Solid", system-ui, sans-serif;
              color:#2c358d; text-shadow:0 1px 0 #fff, 0 2px 8px rgba(47,59,119,.07); }
  header p { margin:.25rem 0 0; color:var(--muted); font-size:.85rem; }
  .banner { display:none; position:relative; z-index:1; margin: 1rem 1.5rem 0; padding:.6rem .9rem; border-radius:8px; }
  .banner.error { display:block; background:#fdecee; border:1px solid #e05c6e; color:#8a2233; }
  .banner.warning { display:block; background:#fdf4d8; border:1px solid #d9b53f; color:#6f5410; }
  .layout { display:grid; grid-template-columns: 280px 1fr; gap:1.5rem; padding:1.5rem;
            align-items:start; position:relative; z-index:1; }
  @media (max-width: 900px) { .layout { grid-template-columns: 1fr; } }
  .card-panel { position: sticky; top:1.5rem; background:var(--panel);
                border:1px solid var(--border); border-radius:16px; padding:1.25rem;
                text-align:center; box-shadow:0 6px 24px rgba(180,192,252,0.09); }
  .card-panel img { display:none; width:100%; max-width:230px; border-radius:10px;
                    margin:0 auto; }
  .card-panel img.visible { display:block; }
  .card-panel .placeholder { color:var(--muted); font-size:.85rem; padding:2.5rem 0; }
  .card-panel .caption { display:none; margin-top:.75rem; }
  .card-panel .caption .name { font-weight:600; font-size:1.05rem; }
  .card-panel .caption .meta { color:var(--muted); font-size:.8rem; margin-top:.25rem; }
  .table-wrap { background:var(--panel); border:1px solid var(--border); border-radius:16px;
                overflow:auto; max-height: calc(100vh - 6rem); box-shadow:0 6px 24px rgba(180,192,252,0.09); }
  table { border-collapse:collapse; width:100%; font-size:.85rem; }
  thead th { position:sticky; top:0; background:#eef0f6; text-align:left; padding:.6rem .7rem;
             font-size:.72rem; text-transform:uppercase; letter-spacing:.04em;
             color:var(--muted); border-bottom:1px solid var(--border); white-space:nowrap; }
  tbody td { padding:.55rem .7rem; border-bottom:1px solid #e8eaf2; white-space:nowrap; }
  tbody tr { cursor:pointer; }
  tbody tr:hover { background:#f2f4fa; }
  tbody tr.selected { background:#fdf6dd; outline:1px solid var(--accent); }
  td.num { text-align:right; font-variant-numeric: tabular-nums; }
.pokeball { width:1em; height:1em; vertical-align:-0.1em; margin-right:.3rem; }
  thead th.sortable { cursor:pointer; user-select:none; }
  thead th.sortable:hover { color:var(--text); }
  .sort-ind { font-size:.65rem; margin-left:.2rem; }
  .filter-row th { background:#f7f8fc; padding:.3rem .35rem; border-bottom:1px solid var(--border); }
  .filter-row input, .filter-row select { width:100%; min-width:60px; max-width:110px;
    font-size:.68rem; padding:.22rem .3rem; border:1px solid #d5dae6; border-radius:6px;
    background:#fff; color:var(--text); }
  .filter-row input.num-min, .filter-row input.num-max { width:52px; }
  .view-count { color:var(--muted); font-size:.75rem; padding:.4rem .7rem; display:block; }
  .pager { display:flex; align-items:center; gap:.75rem; padding:.55rem .7rem;
           border-bottom:1px solid var(--border); font-size:.8rem; color:var(--muted); }
  .pager button { background:#fff; border:1px solid var(--border); border-radius:8px;
           padding:.3rem .8rem; font-size:.78rem; cursor:pointer; color:var(--text); }
  .pager button:hover:not(:disabled) { border-color:var(--accent); }
  .pager button:disabled { opacity:.45; cursor:default; }
  .pager #pg-label { font-variant-numeric: tabular-nums; }
  .yes { color:#1e7d3c; }
</style>
</head>
<body>
<div class="overlay"></div>
<header>
  <h1><svg class="pokeball" viewBox="0 0 64 64" aria-hidden="true"><circle cx="32" cy="32" r="28" fill="#fff" stroke="#23252b" stroke-width="5"/><path d="M4 32a28 28 0 0 1 56 0z" fill="#e3350d"/><path d="M4 32h56" stroke="#23252b" stroke-width="6"/><circle cx="32" cy="32" r="11" fill="#23252b"/><circle cx="32" cy="32" r="6" fill="#fff"/></svg> Card Library</h1>
  <p>USD market prices from pokemon.gold.card_prices &mdash; browse the full table page by page; click a row to preview the card</p>
  <a class="back" href="/">&#8592; Menu</a>
</header>
<div id="status" class="banner"></div>
<div class="layout">
  <aside class="card-panel">
    <img id="card-img" alt="Card image">
    <div id="placeholder" class="placeholder">Select a card row<br>to preview its image</div>
    <div id="caption" class="caption">
      <div class="name" id="c-name"></div>
      <div class="meta" id="c-meta"></div>
    </div>
  </aside>
  <main class="table-wrap">
    <div class="pager" id="pager">
      <button id="pg-prev" type="button">← Prev</button>
      <span id="pg-label">Loading…</span>
      <button id="pg-next" type="button">Next →</button>
    </div>
    <span class="view-count" id="view-count"></span>
    <table>
      <thead><tr id="head-row"></tr><tr class="filter-row" id="filter-row"></tr></thead>
      <tbody id="tbody"><tr><td colspan="11">Loading card prices&hellip;</td></tr></tbody>
    </table>
  </main>
</div>
<script>
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g,
  (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const DASH = "\u2014";
const money = (v) => (v == null ? DASH : "$" + Number(v).toFixed(2));
const yn = (v) => (v == null ? DASH : v ? '<span class="yes">Yes</span>' : "No");

const COLS = [
  { key: "card_id", label: "Card ID", type: "text" },
  { key: "card_name", label: "Card", type: "text" },
  { key: "rarity", label: "Rarity", type: "select" },
  { key: "variant", label: "Variant", type: "select" },
  { key: "type", label: "Type", type: "select" },
  { key: "condition_or_grade", label: "Cond / Grade", type: "select" },
  { key: "company", label: "Company", type: "select" },
  { key: "is_signed", label: "Signed", type: "signed" },
  { key: "low", label: "Low", type: "number" },
  { key: "high", label: "High", type: "number" },
  { key: "market", label: "Market", type: "number" },
];
let ALLROWS = [];
let SORT = { key: null, dir: 1 };

function selectRow(tr, r) {
  document.querySelectorAll("tbody tr.selected").forEach((row) => row.classList.remove("selected"));
  tr.classList.add("selected");
  const img = $("card-img"), ph = $("placeholder"), cap = $("caption");
  if (r.front_image_url) {
    ph.style.display = "none";
    img.classList.add("visible");
    img.onerror = () => {
      img.classList.remove("visible");
      ph.textContent = "Image unavailable";
      ph.style.display = "block";
    };
    img.src = r.front_image_url;
  } else {
    img.classList.remove("visible");
    ph.textContent = "No image available";
    ph.style.display = "block";
  }
  cap.style.display = "block";
  $("c-name").textContent = r.card_name ?? r.card_id ?? "";
  $("c-meta").textContent = [r.card_id, r.variant, r.condition_or_grade, r.company]
    .filter(Boolean).join(" \u00b7 ");
}

function cellHTML(r, c) {
  if (c.type === "number") return '<td class="num">' + money(r[c.key]) + "</td>";
  if (c.type === "signed") return "<td>" + yn(r[c.key]) + "</td>";
  return "<td>" + esc(r[c.key] ?? DASH) + "</td>";
}

function filteredRows() {
  let rows = ALLROWS.slice();
  for (const c of COLS) {
    if (c.type === "text") {
      const q = ($("f-" + c.key).value || "").trim().toLowerCase();
      if (q) rows = rows.filter((r) => String(r[c.key] ?? "").toLowerCase().includes(q));
    } else if (c.type === "select") {
      const v = $("f-" + c.key).value;
      if (v !== "") rows = rows.filter((r) => String(r[c.key] ?? "") === v);
    } else if (c.type === "signed") {
      const v = $("f-" + c.key).value;
      if (v === "yes") rows = rows.filter((r) => r.is_signed === true);
      else if (v === "no") rows = rows.filter((r) => r.is_signed === false);
      else if (v === "na") rows = rows.filter((r) => r.is_signed == null);
    } else if (c.type === "number") {
      const min = parseFloat($("f-" + c.key + "-min").value);
      const max = parseFloat($("f-" + c.key + "-max").value);
      if (!isNaN(min)) rows = rows.filter((r) => r[c.key] != null && r[c.key] >= min);
      if (!isNaN(max)) rows = rows.filter((r) => r[c.key] != null && r[c.key] <= max);
    }
  }
  if (SORT.key) {
    const numeric = COLS.find((x) => x.key === SORT.key).type === "number";
    rows.sort((a, b) => {
      const va = a[SORT.key], vb = b[SORT.key];
      if (va == null && vb == null) return 0;
      if (va == null) return 1;
      if (vb == null) return -1;
      const cmp = numeric ? va - vb
        : String(va).localeCompare(String(vb), undefined, { numeric: true });
      return cmp * SORT.dir;
    });
  }
  return rows;
}

function buildHead() {
  $("head-row").innerHTML = COLS.map((c) =>
    '<th class="sortable" data-key="' + c.key + '">' + c.label +
    '<span class="sort-ind"></span></th>').join("");
  $("filter-row").innerHTML = COLS.map((c) => {
    if (c.type === "text")
      return '<th><input id="f-' + c.key + '" type="text" placeholder="contains\u2026"></th>';
    if (c.type === "select") {
      const vals = [...new Set(ALLROWS.map((r) => String(r[c.key] ?? "")))].sort(
        (a, b) => a.localeCompare(b, undefined, { numeric: true }));
      return '<th><select id="f-' + c.key + '"><option value="">All</option>' +
        vals.map((v) => "<option>" + esc(v) + "</option>").join("") + "</select></th>";
    }
    if (c.type === "signed")
      return '<th><select id="f-' + c.key + '"><option value="">All</option>' +
        '<option value="yes">Yes</option><option value="no">No</option>' +
        '<option value="na">\u2014</option></select></th>';
    return '<th><input class="num-min" id="f-' + c.key + '-min" type="number" placeholder="min">' +
      '<input class="num-max" id="f-' + c.key + '-max" type="number" placeholder="max"></th>';
  }).join("");
  for (const c of COLS) {
    const ids = c.type === "number"
      ? ["f-" + c.key + "-min", "f-" + c.key + "-max"] : ["f-" + c.key];
    for (const id of ids) $(id).addEventListener("input", applyView);
  }
  document.querySelectorAll("th.sortable").forEach((th) =>
    th.addEventListener("click", () => {
      const k = th.dataset.key;
      if (SORT.key === k) SORT.dir = -SORT.dir; else SORT = { key: k, dir: 1 };
      updateSortInd();
      applyView();
    }));
}

function updateSortInd() {
  document.querySelectorAll("th.sortable").forEach((th) => {
    th.querySelector(".sort-ind").textContent =
      SORT.key === th.dataset.key ? (SORT.dir === 1 ? "\u25b2" : "\u25bc") : "";
  });
}

function render(rows) {
  const tbody = $("tbody");
  tbody.innerHTML = "";
  for (const r of rows) {
    const tr = document.createElement("tr");
    tr.innerHTML = COLS.map((c) => cellHTML(r, c)).join("");
    tr.addEventListener("click", () => selectRow(tr, r));
    tbody.appendChild(tr);
  }
}

function applyView() {
  const rows = filteredRows();
  render(rows);
  let label = rows.length + " entries on this page";
  if (SORT.key) {
    const c = COLS.find((x) => x.key === SORT.key);
    label += " \u00b7 sorted by " + c.label + " " + (SORT.dir === 1 ? "\u2191" : "\u2193");
  }
  label += " \u00b7 filters and sort apply to the current page";
  $("view-count").textContent = label;
}

let PAGE_NUM = 1;
let PAGES = 1;
let HEAD_BUILT = false;

function updatePager(data) {
  PAGE_NUM = data.page;
  PAGES = data.pages || 1;
  const tot = data.total != null ? Number(data.total).toLocaleString() + " price entries total \u00b7 " : "";
  $("pg-label").textContent = "Page " + PAGE_NUM + " of " + PAGES + " \u00b7 " + tot +
    "use Prev / Next to browse all cards";
  $("pg-prev").disabled = PAGE_NUM <= 1;
  $("pg-next").disabled = PAGE_NUM >= PAGES;
}

async function load(page) {
  try {
    const resp = await fetch("/api/prices?page=" + page + "&per_page=200");
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || "Request failed (" + resp.status + ")");
    ALLROWS = data.rows;
    if (!HEAD_BUILT) { buildHead(); HEAD_BUILT = true; }
    applyView();
    updatePager(data);
    if (data.warning) {
      const b = $("status");
      b.className = "banner warning";
      b.textContent = "Loaded cached prices, but a refresh failed: " + data.warning;
    }
  } catch (err) {
    const b = $("status");
    b.className = "banner error";
    b.textContent = err.message;
    $("pg-label").textContent = err.message;
  }
}

$("pg-prev").addEventListener("click", () => { if (PAGE_NUM > 1) load(PAGE_NUM - 1); });
$("pg-next").addEventListener("click", () => { if (PAGE_NUM < PAGES) load(PAGE_NUM + 1); });

load(1);
</script>
</body>
</html>"""


MENU = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Pokemon Card App</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2064%2064'%3E%3Ccircle%20cx='32'%20cy='32'%20r='28'%20fill='%23fff'%20stroke='%2323252b'%20stroke-width='5'/%3E%3Cpath%20d='M4%2032a28%2028%200%200%201%2056%200z'%20fill='%23e3350d'/%3E%3Cpath%20d='M4%2032h56'%20stroke='%2323252b'%20stroke-width='6'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='11'%20fill='%2323252b'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='6'%20fill='%23fff'/%3E%3C/svg%3E">
<style>
  :root {
    color-scheme: light;
    --bg:#f5f6fa;
    --overlay: rgba(255,255,255,0.94);
    --panel:rgba(255,255,255,0.78);
    --border:#d9dbe4;
    --text:#23263a;
    --muted:#6e7491;
    --accent:#f7c948;
  }
  body {
    min-height:100vh;
    margin:0;
    padding:0;
    background: url('https://platform.theverge.com/wp-content/uploads/sites/2/chorus/uploads/chorus_asset/file/6839749/pokemon.0.png?quality=90&strip=all&crop=6.1364643331856%2C0%2C87.727071333629%2C100&w=2400') center center / cover no-repeat fixed;
    color:var(--text);
    font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
    display: flex;
    flex-direction: column;
  }
  main {
    flex: 1;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 2vw 0 4vw 0;
  }
  .overlay {
    width: 100vw;
    min-height: 100vh;
    position: fixed;
    inset: 0;
    background: var(--overlay);
    z-index: 0;
    pointer-events: none;
  }
  @font-face {
    font-family:"Pokemon Solid";
    src:url("/static/fonts/PokemonSolid.ttf") format("truetype");
  }
  header {
    z-index:1;
    position:relative;
    text-align:center;
    padding:2.2rem 2vw 1.2rem 2vw;
    background: transparent;
  }
  header h1 {
    margin:0;
    font-size:2.3rem;
    font-family:"Pokemon Solid", system-ui, sans-serif;
    color:#2c358d;
    text-shadow:0 1px 0 #fff, 0 2px 8px rgba(60,120,255,0.1);
  }
  header p {
    margin:.5rem 0 0;
    color:var(--muted);
    font-size:.98rem;
    font-weight: 500;
    letter-spacing: .01em;
  }
  .menu {
    width: 100%;
    display: flex;
    flex-direction: row;
    gap:2.3rem;
    justify-content: center;
    align-items: stretch;
    flex-wrap: wrap;
    z-index:1;
  }
  .tile {
    display: flex;
    flex-direction: column;
    align-items: center;
    width:288px;
    min-height: 250px;
    margin: 1.5rem 0;
    padding: 2.1rem 1.5rem 1.5rem 1.5rem;
    background: var(--panel);
    border:1.5px solid var(--border);
    border-radius:20px;
    box-shadow:0 6px 24px rgba(180,192,252,0.09);
    color:var(--text);
    text-decoration:none;
    transition: transform .12s cubic-bezier(.2,1,.3,1),box-shadow .15s;
    position:relative;
  }
  a.tile:focus,
  a.tile:hover {
    transform:translateY(-6px) scale(1.026);
    border-color:var(--accent);
    box-shadow:0 9px 32px 0 rgba(247,201,72,0.13);
    outline: none;
  }
  .tile .icon {
    font-size:2.5rem;
    margin-bottom:.7rem;
    line-height:0;
  }
  .pokeball { vertical-align:-0.1em; margin-right:.3rem; }
  .tile .icon .pokeball { width:2.5rem; height:2.5rem; margin:0; }
  .tile h2 {
    margin:.7rem 0 .45rem;
    font-size:1.2rem;
    font-family:"Pokemon Solid", system-ui, sans-serif;
    color:#2c358d;
    letter-spacing:.03em;
    text-shadow:0 1px 0 #fff, 0 2px 8px rgba(47,59,119,.07);
  }
  .tile p {
    margin:0;
    color:var(--muted);
    font-size:.95rem;
    line-height:1.6;
    font-weight: 500;
  }
  .tile.disabled {
    opacity:.58;
    cursor:default;
    box-shadow:none;
  }
  .badge {
    display:inline-block;
    margin-top:1.2rem;
    padding:.32rem 1rem;
    border-radius:999px;
    font-size:.78rem;
    text-transform:uppercase;
    letter-spacing:.07em;
    background:#f7c94822;
    color:#b18603;
    font-weight:600;
    border: 1px solid #ffe8a0;
    box-shadow:0 0.5px 3px rgba(247,201,72,0.2);
  }
  .tile.disabled .badge {
    background:#e2e6f2;
    color:var(--muted);
    border-color: #e8e9ef;
  }
  @media (max-width:900px) {
    .menu {
      flex-direction: column;
      gap:2rem;
      align-items: center;
    }
    .tile {
      width:94vw;
      margin-left:2vw;
      margin-right:2vw;
    }
  }
</style>
</head>
<body>
<div class="overlay"></div>
<header>
  <h1>Pokemon Card App</h1>
  <p>Browse and analyze Pokémon card market prices</p>
</header>
<main>
<div class="menu">
  <a class="tile" href="/library">
    <div class="icon"><svg class="pokeball" viewBox="0 0 64 64" aria-hidden="true"><circle cx="32" cy="32" r="28" fill="#fff" stroke="#23252b" stroke-width="5"/><path d="M4 32a28 28 0 0 1 56 0z" fill="#e3350d"/><path d="M4 32h56" stroke="#23252b" stroke-width="6"/><circle cx="32" cy="32" r="11" fill="#23252b"/><circle cx="32" cy="32" r="6" fill="#fff"/></svg></div>
    <h2>Card Library</h2>
    <p>USD price table for every card &mdash; select a row to preview its image.</p>
    <span class="badge">Live</span>
  </a>
  <a class="tile" href="/analytics">
    <div class="icon"><svg class="pokeball" viewBox="0 0 64 64" aria-hidden="true"><circle cx="32" cy="32" r="28" fill="#fff" stroke="#23252b" stroke-width="5"/><path d="M4 32a28 28 0 0 1 56 0z" fill="#e3350d"/><path d="M4 32h56" stroke="#23252b" stroke-width="6"/><circle cx="32" cy="32" r="11" fill="#23252b"/><circle cx="32" cy="32" r="6" fill="#fff"/></svg></div>
    <h2>Card Analytics</h2>
    <p>Graded-card analytics: prices by grade, estimator, grade counts, company heat map.</p>
    <span class="badge">Live</span>
  </a>
</div>
</main>
</body>
</html>"""
CAROUSEL = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Card Carousel &mdash; Pokemon Card App</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2064%2064'%3E%3Ccircle%20cx='32'%20cy='32'%20r='28'%20fill='%23fff'%20stroke='%2323252b'%20stroke-width='5'/%3E%3Cpath%20d='M4%2032a28%2028%200%200%201%2056%200z'%20fill='%23e3350d'/%3E%3Cpath%20d='M4%2032h56'%20stroke='%2323252b'%20stroke-width='6'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='11'%20fill='%2323252b'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='6'%20fill='%23fff'/%3E%3C/svg%3E">
<style>
  @font-face { font-family:"Pokemon Solid"; src:url("/static/fonts/PokemonSolid.ttf") format("truetype"); }
  :root { color-scheme: dark; --bg:#16181d; --panel:#1f2229; --border:#2e323c;
          --text:#f5f6f8; --muted:#a8b0bd; --accent:#f7c948; }
  * { box-sizing: border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
         font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
  header { position:relative; padding: 1rem 1.5rem; border-bottom: 1px solid var(--border); }
  header h1 { margin:0; font-size:1.4rem; font-family:"Pokemon Solid", system-ui, sans-serif; }
  header p { margin:.25rem 0 0; color:var(--muted); font-size:.85rem; }
  header .back { position:absolute; right:1.5rem; top:1.2rem; color:var(--muted);
                 text-decoration:none; font-size:.85rem; border:1px solid var(--border);
                 padding:.35rem .7rem; border-radius:8px; }
  header .back:hover { color:var(--text); border-color:var(--accent); }
  .banner { display:none; margin: 1rem 1.5rem 0; padding:.6rem .9rem; border-radius:8px; }
  .banner.error { display:block; background:#3a1e24; border:1px solid #7a3038; color:#ffb3ba; }
  .hint { color:var(--muted); font-size:.8rem; padding:0 1.5rem; margin:.75rem 0 0; }
  .strip { display:flex; gap:1rem; overflow-x:auto; padding:1.5rem 1.5rem 2rem;
           scroll-snap-type:x proximity; }
  .slide { flex:0 0 auto; width:190px; scroll-snap-align:center; text-align:center;
           background:var(--panel); border:1px solid var(--border); border-radius:12px;
           padding:.6rem; }
  .slide.active { border-color:var(--accent); outline:1px solid var(--accent); }
  .slide img { width:100%; border-radius:8px; display:block; }
  .slide .noimg { height:180px; display:flex; align-items:center; justify-content:center;
                  background:#262a33; border-radius:8px; color:var(--muted); font-size:.75rem; }
  .slide .label { margin-top:.5rem; font-size:.78rem; color:var(--muted); overflow:hidden;
                  text-overflow:ellipsis; white-space:nowrap; }
  .modal { position:fixed; display:none; z-index:10; width:280px;
           background:#262a33; border:1px solid var(--accent); border-radius:12px;
           padding:.9rem; box-shadow:0 10px 30px rgba(0,0,0,.5); }
  .modal.visible { display:block; }
  .modal h3 { margin:0 0 .15rem; font-size:.95rem; }
  .modal .meta { color:var(--muted); font-size:.72rem; margin-bottom:.5rem; }
  .modal table { width:100%; border-collapse:collapse; font-size:.75rem; }
  .modal th { color:var(--muted); text-transform:uppercase; font-size:.6rem; letter-spacing:.04em;
              text-align:left; padding:.2rem .3rem; border-bottom:1px solid var(--border); }
  .modal td { padding:.3rem .3rem; border-bottom:1px solid #32374a; white-space:nowrap; }
  .modal td.num { text-align:right; font-variant-numeric:tabular-nums; }
  .modal .yes { color:#7ddc92; }
.pokeball { width:1em; height:1em; vertical-align:-0.1em; margin-right:.3rem; }

</style>
</head>
<body>
<header>
  <h1><svg class="pokeball" viewBox="0 0 64 64" aria-hidden="true"><circle cx="32" cy="32" r="28" fill="#fff" stroke="#23252b" stroke-width="5"/><path d="M4 32a28 28 0 0 1 56 0z" fill="#e3350d"/><path d="M4 32h56" stroke="#23252b" stroke-width="6"/><circle cx="32" cy="32" r="11" fill="#23252b"/><circle cx="32" cy="32" r="6" fill="#fff"/></svg> Card Carousel</h1>
  <p>Scroll through the collection &mdash; hover a card to preview its prices</p>
  <a class="back" href="/">&#8592; Menu</a>
</header>
<div id="status" class="banner"></div>
<p class="hint" id="hint">Loading card images&hellip;</p>
<div class="strip" id="strip"></div>
<div class="modal" id="modal"></div>
<script>
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g,
  (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const money = (v) => (v == null ? "\\u2014" : "$" + Number(v).toFixed(2));
const yn = (v) => (v == null ? "\\u2014" : v ? '<span class="yes">Yes</span>' : "No");
const dash = "\\u2014";
let TOTAL = 0;

function build(rows) {
  const groups = new Map();
  for (const r of rows) {
    let g = groups.get(r.card_id);
    if (!g) {
      g = { card_id: r.card_id, card_name: r.card_name, img: r.front_image_url, rows: [] };
      groups.set(r.card_id, g);
    }
    g.rows.push(r);
  }
  const strip = $("strip");
  strip.innerHTML = "";
  for (const g of groups.values()) {
    const slide = document.createElement("div");
    slide.className = "slide";
    slide.innerHTML =
      (g.img ? `<img src="${esc(g.img)}" alt="${esc(g.card_name ?? "")}">`
             : `<div class="noimg">No image</div>`) +
      `<div class="label" title="${esc(g.card_name ?? g.card_id)}">${esc(g.card_name ?? g.card_id)}</div>`;
    slide.addEventListener("mouseenter", () => showModal(slide, g));
    slide.addEventListener("mouseleave", hideModal);
    strip.appendChild(slide);
  }
  $("hint").textContent = groups.size + " cards (sample of " + TOTAL +
    " price entries) \u2014 scroll sideways, hover a card for its price details";
}

function showModal(slide, g) {
  document.querySelectorAll(".slide.active").forEach((s) => s.classList.remove("active"));
  slide.classList.add("active");
  const m = $("modal");
  const trs = g.rows.map((r) =>
    `<tr><td>${esc(r.variant ?? dash)}</td><td>${esc(r.condition_or_grade ?? dash)}</td>` +
    `<td>${yn(r.is_signed)}</td>` +
    `<td class="num">${money(r.low)}</td><td class="num">${money(r.high)}</td>` +
    `<td class="num">${money(r.market)}</td></tr>`).join("");
  const meta = [g.card_id, g.rows[0].rarity].filter(Boolean).map(esc).join(" \u00b7 ");
  m.innerHTML =
    `<h3>${esc(g.card_name ?? g.card_id)}</h3>` +
    `<div class="meta">${esc(meta)}</div>` +
    `<table><thead><tr><th>Variant</th><th>Cond/Grade</th><th>Signed</th>` +
    `<th>Low</th><th>High</th><th>Market</th></tr></thead>` +
    `<tbody>${trs}</tbody></table>`;
  m.classList.add("visible");
  const rect = slide.getBoundingClientRect();
  m.style.left = Math.max(8, Math.min(window.innerWidth - m.offsetWidth - 8,
                     rect.left + rect.width / 2 - m.offsetWidth / 2)) + "px";
  m.style.top = Math.max(8, rect.top - m.offsetHeight - 12) + "px";
}

function hideModal() {
  $("modal").classList.remove("visible");
  document.querySelectorAll(".slide.active").forEach((s) => s.classList.remove("active"));
}

async function load() {
  try {
    const resp = await fetch("/api/prices");
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || `Request failed (${resp.status})`);
    TOTAL = data.total ?? data.rows.length;
    build(data.rows);
    if (data.warning) {
      const b = $("status");
      b.className = "banner warning";
      b.textContent = `Loaded cached prices, but a refresh failed: ${data.warning}`;
    }
  } catch (err) {
    const b = $("status");
    b.className = "banner error";
    b.textContent = err.message;
    $("hint").textContent = err.message;
  }
}
load();
</script>
</body>
</html>"""


ANALYTICS = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Card Analytics &mdash; Pokemon Card App</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2064%2064'%3E%3Ccircle%20cx='32'%20cy='32'%20r='28'%20fill='%23fff'%20stroke='%2323252b'%20stroke-width='5'/%3E%3Cpath%20d='M4%2032a28%2028%200%200%201%2056%200z'%20fill='%23e3350d'/%3E%3Cpath%20d='M4%2032h56'%20stroke='%2323252b'%20stroke-width='6'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='11'%20fill='%2323252b'/%3E%3Ccircle%20cx='32'%20cy='32'%20r='6'%20fill='%23fff'/%3E%3C/svg%3E">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  @font-face { font-family:"Pokemon Solid"; src:url("/static/fonts/PokemonSolid.ttf") format("truetype"); }
  :root { color-scheme: light; --bg:#f5f6fa; --panel:rgba(255,255,255,0.94);
          --border:#d9dbe4; --text:#23263a; --muted:#6e7491; --accent:#f7c948; }
  * { box-sizing: border-box; }
  body { margin:0;
         background:url('https://platform.theverge.com/wp-content/uploads/sites/2/chorus/uploads/chorus_asset/file/6839749/pokemon.0.png?quality=90&strip=all&crop=6.1364643331856%2C0%2C87.727071333629%2C100&w=2400') center center / cover no-repeat fixed;
         color:var(--text);
         font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
  .overlay { position:fixed; inset:0; background:rgba(255,255,255,0.94); z-index:0; pointer-events:none; }
  header { position:relative; z-index:1; padding: 1rem 1.5rem; border-bottom: 1px solid var(--border); }
  header h1 { margin:0; font-size:1.4rem; font-family:"Pokemon Solid", system-ui, sans-serif;
              color:#2c358d; text-shadow:0 1px 0 #fff, 0 2px 8px rgba(47,59,119,.07); }
  header p { margin:.25rem 0 0; color:var(--muted); font-size:.85rem; }
  header .back { position:absolute; right:1.5rem; top:1.2rem; color:var(--muted);
                 text-decoration:none; font-size:.85rem; border:1px solid var(--border);
                 padding:.35rem .7rem; border-radius:8px; background:#ffffffcc; }
  header .back:hover { color:var(--text); border-color:var(--accent); }
  .banner { display:none; position:relative; z-index:1; margin: 1rem 1.5rem 0; padding:.6rem .9rem; border-radius:8px; }
  .banner.error { display:block; background:#fdecee; border:1px solid #e05c6e; color:#8a2233; }
  .banner.warning { display:block; background:#fdf4d8; border:1px solid #d9b53f; color:#6f5410; }
  .grid { display:grid; grid-template-columns:1fr 1fr; gap:1.5rem; padding:1.5rem;
          position:relative; z-index:1; }
  @media (max-width: 1100px) { .grid { grid-template-columns:1fr; } }
  .panel { background:var(--panel); border:1px solid var(--border); border-radius:16px;
           padding:1.25rem; min-width:0; box-shadow:0 6px 24px rgba(180,192,252,0.09); }
  .panel h2 { margin:0 0 1rem; font-size:.75rem; text-transform:uppercase;
              letter-spacing:.05em; color:var(--muted); }
  .summary { color:var(--muted); font-size:.8rem; margin:0 0 .75rem; }
  .canvas-wrap { position:relative; height:430px; }
  .estimator .row { display:flex; flex-wrap:wrap; gap:1rem; align-items:flex-end; }
  .estimator label { display:flex; flex-direction:column; gap:.3rem; font-size:.7rem;
                     text-transform:uppercase; letter-spacing:.04em; color:var(--muted); }
  .estimator input[type=text], .estimator select {
              background:#fff; color:var(--text); border:1px solid #d5dae6;
              border-radius:8px; padding:.4rem .6rem; font-size:.85rem; min-width:130px; }
  .estimator input[type=text] { min-width:220px; }
  .estimator input:focus, .estimator select:focus { outline:1px solid var(--accent); }
  .estimator button { background:#fff; color:#8a6d03; border:1px solid var(--accent);
              border-radius:8px; padding:.45rem 1rem; font-size:.85rem; cursor:pointer; }
  .estimator button:hover { background:var(--accent); color:#23263a; }
  .estimator .result { margin:1rem 0 0; font-size:.9rem; }
  .estimator .result .nums { font-weight:600; }
  .heat-grid { display:grid; gap:3px; }
  .heat-co { font-size:.68rem; color:var(--muted); text-align:center; white-space:nowrap;
             overflow:hidden; text-overflow:ellipsis; padding:.15rem .1rem; }
  .heat-gr { font-size:.72rem; color:var(--muted); display:flex; align-items:center;
             justify-content:flex-end; padding-right:.45rem; font-variant-numeric:tabular-nums; }
  .heat-cell { height:24px; border-radius:4px; border:1px solid rgba(255,255,255,.85); cursor:pointer; }
.pokeball { width:1em; height:1em; vertical-align:-0.1em; margin-right:.3rem; }
  .filter-bar { position:relative; z-index:1; margin:1rem 1.5rem 0; padding:.6rem .9rem;
    border:1px solid var(--border); border-radius:10px; background:var(--panel);
    font-size:.8rem; color:var(--muted); display:none; align-items:center; gap:.6rem; }
  .filter-bar.visible { display:flex; }
  .filter-bar .chip { background:#fdf6dd; border:1px solid var(--accent); color:#8a6d03;
    border-radius:999px; padding:.15rem .7rem; font-weight:600; }
  .filter-bar button { margin-left:auto; background:#fff; border:1px solid var(--border);
    border-radius:8px; padding:.25rem .7rem; font-size:.75rem; cursor:pointer; color:var(--text); }
  .filter-bar button:hover { border-color:var(--accent); }
  .heat-co.clickable, .heat-gr.clickable { cursor:pointer; }
  .heat-co.clickable:hover, .heat-gr.clickable:hover { color:var(--text) !important; }
  .heat-co.active, .heat-gr.active { text-decoration:underline; }
</style>
</head>
<body>
<div class="overlay"></div>
<header>
  <h1><svg class="pokeball" viewBox="0 0 64 64" aria-hidden="true"><circle cx="32" cy="32" r="28" fill="#fff" stroke="#23252b" stroke-width="5"/><path d="M4 32a28 28 0 0 1 56 0z" fill="#e3350d"/><path d="M4 32h56" stroke="#23252b" stroke-width="6"/><circle cx="32" cy="32" r="11" fill="#23252b"/><circle cx="32" cy="32" r="6" fill="#fff"/></svg> Card Analytics</h1>
  <p>Graded cards &mdash; numeric grades only (auth / Authentic / altered excluded)</p>
  <a class="back" href="/">&#8592; Menu</a>
</header>
<div id="status" class="banner"></div>
<div class="filter-bar" id="filter-bar"><span id="filter-label"></span><button id="filter-clear">Clear filters</button></div>
<main class="grid">
  <section class="panel">
    <h2>Grades vs. Market Prices</h2>
    <p class="summary" id="s-scatter">Loading&hellip;</p>
    <div class="canvas-wrap"><canvas id="scatter"></canvas></div>
  </section>
  <section class="panel estimator">
    <h2>Price Estimator</h2>
    <div class="row">
      <label>Card name<input type="text" id="e-card" placeholder="e.g. Charizard"></label>
      <label>Type<select id="e-type"><option value="">Any</option><option>raw</option><option>graded</option></select></label>
      <label>Rarity<select id="e-rarity"><option value="">Any</option></select></label>
      <label>Cond / Grade<select id="e-cond"><option value="">Any</option></select></label>
      <button id="e-go">Estimate</button>
    </div>
    <p class="result" id="e-result">Enter a card name and any options, then press Estimate.</p>
  </section>
  <section class="panel">
    <h2>Cards per Grade</h2>
    <p class="summary" id="s-bar">Loading&hellip;</p>
    <div class="canvas-wrap"><canvas id="bar"></canvas></div>
  </section>
  <section class="panel">
    <h2>Grading Company &times; Grade</h2>
    <p class="summary" id="s-heat">Loading&hellip;</p>
    <div id="heat"></div>
  </section>
</main>
<script>
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g,
  (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const money = (v) => (v == null ? "\u2014" : "$" + Number(v).toFixed(2));

const PALETTE = ["#e3350d", "#2a63d4", "#f7a325", "#1e9e6a", "#8a4fd1",
                 "#d94fa0", "#0fb3c4", "#b18603"];
const OTHER_COLOR = "#8a919e";
let DATA = null;
let scatterChart = null;
let barChart = null;
let FILTER = { grade: null, company: null };

function hexA(hex, a) {
  const n = parseInt(hex.slice(1), 16);
  return "rgba(" + ((n >> 16) & 255) + "," + ((n >> 8) & 255) + "," + (n & 255) + "," + a + ")";
}
function companyList() {
  const totals = new Map();
  for (const r of DATA.heat) {
    const co = r.company ?? "N/A";
    totals.set(co, (totals.get(co) || 0) + r.n);
  }
  const top = [...totals.entries()].sort((a, b) => b[1] - a[1])
    .slice(0, 8).map((e) => e[0]);
  return top.concat(["Other"]);
}
function colorOf(co) {
  if (co === "Other") return OTHER_COLOR;
  const i = companyList().indexOf(co);
  return i >= 0 ? PALETTE[i % PALETTE.length] : OTHER_COLOR;
}
function toggleGrade(g) {
  FILTER.grade = (FILTER.grade === g) ? null : g;
  renderAll();
}
function toggleCompany(c) {
  FILTER.company = (FILTER.company === c) ? null : c;
  renderAll();
}
function toggleCell(c, g) {
  if (FILTER.company === c && FILTER.grade === g) FILTER = { grade: null, company: null };
  else FILTER = { company: c, grade: g };
  renderAll();
}
function renderFilterBar() {
  const bar = $("filter-bar");
  const parts = [];
  if (FILTER.grade != null) parts.push("Grade = " + FILTER.grade);
  if (FILTER.company != null) parts.push("Company = " + FILTER.company);
  if (!parts.length) { bar.classList.remove("visible"); return; }
  $("filter-label").innerHTML = "Filters: " +
    parts.map((p) => '<span class="chip">' + esc(p) + "</span>").join(" ") +
    " \u2014 click charts to change";
  bar.classList.add("visible");
}

function renderScatter() {
  const rows = DATA.scatter.filter((r) =>
    (FILTER.grade == null || Number(r.grade) === FILTER.grade) &&
    (FILTER.company == null || (r.company ?? "N/A") === FILTER.company));
  const maxN = Math.max(1, ...DATA.scatter.map((p) => p.n));
  const fmt = (v) => v >= 1000
    ? "$" + (Math.round(v / 100) / 10) + "k" : "$" + Number(v).toFixed(2);
  if (scatterChart) scatterChart.destroy();
  const comps = companyList();
  const datasets = comps.map((co) => {
    const pts = rows
      .filter((r) => co === "Other"
        ? !comps.slice(0, -1).includes(r.company ?? "N/A")
        : (r.company ?? "N/A") === co)
      .map((p) => ({ x: p.grade, y: p.price, r: 2 + 8 * Math.sqrt(p.n / maxN), raw: p }));
    return { label: co, data: pts,
             backgroundColor: hexA(colorOf(co), 0.5),
             borderColor: colorOf(co), borderWidth: 1 };
  }).filter((d) => d.data.length);
  scatterChart = new Chart($("scatter"), {
    type: "bubble",
    data: { datasets: datasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      onClick: (evt, els) => {
        if (els.length) toggleGrade(Number(els[0].raw.raw.grade));
      },
      scales: {
        x: { min: 0.5, max: 10.5,
             title: { display: true, text: "Grade", color: "#6e7491" },
             ticks: { color: "#6e7491", stepSize: 1 },
             grid: { color: "#e5e8f0" } },
        y: { type: "logarithmic",
             title: { display: true, text: "Market price (USD, log scale)", color: "#6e7491" },
             ticks: { color: "#6e7491", callback: (v) => fmt(v) },
             grid: { color: "#e5e8f0" } }
      },
      plugins: {
        legend: { display: true, position: "top",
                  labels: { boxWidth: 12, font: { size: 10 }, color: "#6e7491" } },
        tooltip: {
          callbacks: {
            title: (items) => items[0].dataset.label + " \u00b7 grade " + items[0].raw.raw.grade,
            label: (item) => [
              "Price bucket around " + money(item.raw.raw.price),
              item.raw.raw.n + " card" + (item.raw.raw.n === 1 ? "" : "s") + " at this grade"
            ]
          }
        }
      }
    }
  });
  const sum = rows.reduce((s, r) => s + r.n, 0);
  $("s-scatter").textContent =
    sum + " graded price entries in view \u00b7 " + rows.length +
    " company/grade/price buckets \u00b7 bubble size = cards \u00b7 click a bubble to filter by grade";
}

function renderBar() {
  let grades;
  if (FILTER.company == null) {
    grades = DATA.grades.slice();
  } else {
    const top = companyList().slice(0, -1);
    const m = new Map();
    for (const r of DATA.heat) {
      if (FILTER.grade != null && Number(r.grade) !== FILTER.grade) continue;
      const co = r.company ?? "N/A";
      const key = top.includes(co) ? co : "Other";
      if (key !== FILTER.company) continue;
      const g = Number(r.grade);
      m.set(g, (m.get(g) || 0) + r.n);
    }
    grades = [...m.entries()].map(([g, n]) => ({ grade: g, n }));
  }
  grades.sort((a, b) => a.grade - b.grade);
  if (barChart) barChart.destroy();
  barChart = new Chart($("bar"), {
    type: "bar",
    data: {
      labels: grades.map((g) => String(g.grade)),
      datasets: [{
        label: "Graded cards",
        data: grades.map((g) => g.n),
        backgroundColor: grades.map((g) =>
          FILTER.grade != null && Number(g.grade) === FILTER.grade
            ? "rgba(247,201,72,.9)" : "rgba(190,194,203,.85)"),
        borderColor: "#9aa0ac",
        borderWidth: 1
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      onClick: (evt, els) => {
        if (els.length) toggleGrade(Number(grades[els[0].index].grade));
      },
      scales: {
        x: { title: { display: true, text: "Grade", color: "#6e7491" },
             ticks: { color: "#6e7491", autoSkip: false, maxRotation: 0, minRotation: 0 },
             grid: { color: "#e5e8f0" } },
        y: { beginAtZero: true,
             title: { display: true, text: "Graded cards", color: "#6e7491" },
             ticks: { color: "#6e7491", callback: (v) => Number(v).toLocaleString() },
             grid: { color: "#e5e8f0" } }
      },
      plugins: {
        legend: { display: false },
        tooltip: { callbacks: { label: (item) =>
          Number(item.raw).toLocaleString() + " cards graded " + item.label } }
      }
    }
  });
  const total = grades.reduce((s, g) => s + g.n, 0);
  $("s-bar").textContent =
    grades.length + " numeric grades in view \u00b7 " + total +
    " graded price entries \u00b7 click a bar to filter by grade";
}

function renderHeat() {
  const grades = [...new Set(DATA.grades.map((g) => Number(g.grade)))].sort((a, b) => b - a);
  const companies = companyList();
  const top = companies.slice(0, -1);
  const byCompany = new Map();
  for (const c of DATA.heat) {
    const co = c.company ?? "N/A";
    if (!byCompany.has(co)) byCompany.set(co, new Map());
    const m = byCompany.get(co);
    m.set(Number(c.grade), (m.get(Number(c.grade)) || 0) + c.n);
  }
  const get = (co, gr) => co === "Other"
    ? [...byCompany.entries()].reduce(
        (s, [c, m]) => s + (top.includes(c) ? 0 : (m.get(gr) || 0)), 0)
    : ((byCompany.get(co) || new Map()).get(gr) || 0);
  const colMax = new Map(companies.map(
    (co) => [co, Math.max(1, ...grades.map((gr) => get(co, gr)))]));
  let html = '<div class="heat-grid" style="grid-template-columns:2.8em repeat(' +
    companies.length + ', 1fr)">';
  html += "<div></div>";
  html += companies.map((co) =>
    '<div class="heat-co clickable' + (FILTER.company === co ? " active" : "") +
    '" data-co="' + esc(co) + '" title="Filter by ' + esc(co) +
    '" style="color:' + colorOf(co) + ';font-weight:700">' + esc(co) + "</div>").join("");
  for (const gr of grades) {
    html += '<div class="heat-gr clickable' + (FILTER.grade === gr ? " active" : "") +
      '" data-gr="' + gr + '">' + gr + "</div>";
    for (const co of companies) {
      const n = get(co, gr);
      const frac = Math.log(1 + n) / Math.log(1 + colMax.get(co));
      const alpha = n ? (0.08 + 0.92 * frac).toFixed(2) : "0";
      html += '<div class="heat-cell" data-co="' + esc(co) + '" data-gr="' + gr +
        '" title="' + esc(co) + " \u00b7 grade " + gr + " \u00b7 " + n +
        " card" + (n === 1 ? "" : "s") + '"' +
        ' style="background:' + hexA(colorOf(co), Number(alpha)) + '"></div>';
    }
  }
  html += "</div>";
  $("heat").innerHTML = html;
  document.querySelectorAll(".heat-co").forEach((el) =>
    el.addEventListener("click", () => toggleCompany(el.dataset.co)));
  document.querySelectorAll(".heat-gr").forEach((el) =>
    el.addEventListener("click", () => toggleGrade(Number(el.dataset.gr))));
  document.querySelectorAll(".heat-cell").forEach((el) =>
    el.addEventListener("click", () => toggleCell(el.dataset.co, Number(el.dataset.gr))));
  $("s-heat").textContent =
    "Cards per grading company and grade \u2014 column colour = company, darkness = more cards (log scale per company) \u00b7 click a column, row or cell to filter";
}

function populateEstimator() {
  const fill = (id, values) => {
    const sel = $(id);
    sel.innerHTML = '<option value="">Any</option>' +
      values.map((v) => "<option>" + esc(v) + "</option>").join("");
  };
  fill("e-rarity", [...DATA.rarities, "N/A"]);
  fill("e-cond", DATA.conds.slice().sort((a, b) =>
    String(a).localeCompare(String(b), undefined, { numeric: true })));
}

async function estimate() {
  const out = $("e-result");
  const card = $("e-card").value.trim();
  if (!card) { out.textContent = "Enter a card name first."; return; }
  const params = new URLSearchParams({
    card: card,
    type: $("e-type").value,
    rarity: $("e-rarity").value,
    condition_or_grade: $("e-cond").value,
  });
  out.textContent = "Estimating\u2026";
  try {
    const resp = await fetch("/api/forecast?" + params.toString());
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || "Request failed (" + resp.status + ")");
    const fm = (v) => v == null ? "\u2014" : "$" + Number(v).toFixed(2);
    out.innerHTML =
      'Estimated market: <span class="nums">' + fm(data.market) + "</span> \u00b7 " +
      'Low: <span class="nums">' + fm(data.low) + "</span> \u00b7 " +
      'High: <span class="nums">' + fm(data.high) + "</span> \u00b7 " +
      "based on " + data.matched + " price entries across " + data.cards + " card(s)" +
      (data.tier && data.tier !== "card + filters"
        ? " (relaxed match: " + esc(data.tier) + ")" : "");
  } catch (err) {
    out.textContent = err.message;
  }
}
$("e-go").addEventListener("click", estimate);
$("filter-clear").addEventListener("click", () => {
  FILTER = { grade: null, company: null };
  renderAll();
});

function renderAll() {
  renderFilterBar();
  renderScatter();
  renderBar();
  renderHeat();
}

async function load() {
  try {
    const resp = await fetch("/api/graded");
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || "Request failed (" + resp.status + ")");
    DATA = data;
    renderAll();
    populateEstimator();
    if (data.warning) {
      const b = $("status");
      b.className = "banner warning";
      b.textContent = "Loaded cached data, but a refresh failed: " + data.warning;
    }
  } catch (err) {
    const b = $("status");
    b.className = "banner error";
    b.textContent = err.message;
    for (const id of ["s-scatter", "s-bar", "s-heat"]) $(id).textContent = err.message;
  }
}
load();
</script>
</body>
</html>"""


@app.get("/")
def index():
    return MENU


@app.get("/library")
def library():
    return PAGE


@app.get("/carousel")
def carousel():
    return CAROUSEL


@app.get("/analytics")
def analytics():
    return ANALYTICS


if __name__ == "__main__":
    port = int(os.environ.get("DATABRICKS_APP_PORT", "8000"))
    app.run(host="0.0.0.0", port=port)
