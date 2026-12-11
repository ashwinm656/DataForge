"""Executive PDF report: overview KPIs, digital-twin state and pipeline quality.

Everything is read from persisted platform data (Gold marts, twin ticks/events,
pipeline runs, quarantine). The executive summary is LLM-written when the
LLM is configured (LLM_API_KEY), otherwise a deterministic summary of the same facts.
"""

from __future__ import annotations

import asyncio
import io
import logging
from datetime import datetime, timedelta, timezone

from reportlab.graphics.charts.barcharts import VerticalBarChart
from reportlab.graphics.shapes import Drawing, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import (KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle)

from lib.db import db
from engine import narrate, twin

logger = logging.getLogger(__name__)

INDIGO = colors.HexColor("#4F46E5")
INDIGO_DARK = colors.HexColor("#312E81")
SKY = colors.HexColor("#0EA5E9")
INK = colors.HexColor("#0F172A")
MUTED = colors.HexColor("#64748B")
LINE = colors.HexColor("#E2E8F0")
SOFT = colors.HexColor("#F8FAFC")
GREEN = colors.HexColor("#15803D")
RED = colors.HexColor("#B91C1C")
AMBER = colors.HexColor("#B45309")

PAGE_W, PAGE_H = A4
MARGIN = 16 * mm
CONTENT_W = PAGE_W - 2 * MARGIN

ST = {
    "h2": ParagraphStyle("h2", fontName="Helvetica-Bold", fontSize=13, leading=16, textColor=INK, spaceBefore=10, spaceAfter=6),
    "body": ParagraphStyle("body", fontName="Helvetica", fontSize=9.5, leading=14, textColor=INK, alignment=TA_LEFT),
    "muted": ParagraphStyle("muted", fontName="Helvetica", fontSize=8, leading=11, textColor=MUTED),
    "cell": ParagraphStyle("cell", fontName="Helvetica", fontSize=8.2, leading=10.5, textColor=INK),
    "kpi_label": ParagraphStyle("kl", fontName="Helvetica-Bold", fontSize=7, leading=9, textColor=MUTED),
    "kpi_value": ParagraphStyle("kv", fontName="Helvetica-Bold", fontSize=15, leading=18, textColor=INK),
    "kpi_hint": ParagraphStyle("kh", fontName="Helvetica", fontSize=7.5, leading=10, textColor=MUTED),
}


# ---------------------------------------------------------------- formatting
def _money(v: float | None) -> str:
    if v is None:
        return "—"
    a = abs(v)
    if a >= 1e6:
        return f"${v / 1e6:,.2f}M"
    if a >= 1e3:
        return f"${v / 1e3:,.1f}K"
    return f"${v:,.0f}"


def _pct(v: float | None, digits: int = 1) -> str:
    return "—" if v is None else f"{v * 100:.{digits}f}%"


def _delta(v: float | None) -> str:
    return "—" if v is None else f"{'+' if v > 0 else ''}{v:.1f}%"


def _when(v) -> str:
    if not v:
        return "—"
    if isinstance(v, str):
        try:
            v = datetime.fromisoformat(v)
        except ValueError:
            return v
    return v.astimezone(timezone.utc).strftime("%b %d, %H:%M UTC")


def _esc(s: str) -> str:
    return (s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------------------------------------------------------------- data
async def collect() -> dict:
    """Gather every figure the report prints (all from persisted platform data)."""
    snap = await twin._kpi_snapshot()  # noqa: SLF001 — same KPI definition the Overview shows
    latest_tick = await db.twin_ticks.find_one(sort=[("tick", -1)], projection={"_id": 0, "tick": 1, "at": 1})
    events = await db.twin_events.find({}, {"_id": 0, "title": 1, "severity": 1, "at": 1, "kind": 1}) \
        .sort("at", -1).limit(8).to_list(8)
    low_stock = await db.silver_products.find({"low_stock": True}, {"_id": 0, "name": 1, "stock_level": 1, "reorder_point": 1}) \
        .sort("stock_level", 1).limit(5).to_list(5)
    low_stock_total = await db.silver_products.count_documents({"low_stock": True})
    risky = await db.gold_supplier_scorecard.find({"on_time_rate": {"$lt": 0.8}}, {"_id": 0, "name": 1, "on_time_rate": 1, "avg_transit_days": 1}) \
        .sort("on_time_rate", 1).limit(5).to_list(5)
    risky_total = await db.gold_supplier_scorecard.count_documents({"on_time_rate": {"$lt": 0.8}})
    open_incidents = await db.incidents.count_documents({"status": {"$in": ["open", "investigating"]}})

    today = snap.get("today_date")
    daily = await db.gold_daily_metrics.find({"date": {"$lt": today}} if today else {}, {"_id": 0, "date": 1, "revenue": 1, "orders_total": 1}) \
        .sort("date", -1).limit(30).to_list(30)
    daily = list(reversed(daily))

    layer_rows = {
        "Bronze · raw events": await db.bronze_events.estimated_document_count(),
        "Silver · orders": await db.silver_orders.estimated_document_count(),
        "Gold · daily marts": await db.gold_daily_metrics.estimated_document_count(),
    }
    quarantined_total = await db.quarantine.count_documents({})
    since = datetime.now(timezone.utc) - timedelta(hours=24)
    runs_24h = await db.pipeline_runs.find({"started_at": {"$gte": since}},
                                           {"_id": 0, "status": 1, "quality": 1, "duration_ms": 1}).to_list(5000)
    done = [r for r in runs_24h if r.get("status") == "completed"]
    failed = sum(1 for r in runs_24h if r.get("status") == "failed")
    qs = [float((r.get("quality") or {}).get("overall_score")) for r in done
          if (r.get("quality") or {}).get("overall_score") is not None]
    quarantined_24h = await db.quarantine.count_documents({"at": {"$gte": since}})
    latest_run = await db.pipeline_runs.find_one({"status": "completed"}, sort=[("started_at", -1)],
                                                 projection={"_id": 0})
    recent_runs = await db.pipeline_runs.find({"status": {"$ne": "noop"}},
                                              {"_id": 0, "id": 1, "trigger": 1, "mode": 1, "status": 1, "started_at": 1,
                                               "duration_ms": 1, "quality": 1, "layers": 1}) \
        .sort("started_at", -1).limit(6).to_list(6)

    return {
        "snap": snap, "latest_tick": latest_tick, "events": events,
        "low_stock": low_stock, "low_stock_total": low_stock_total,
        "risky": risky, "risky_total": risky_total, "open_incidents": open_incidents,
        "daily": daily, "layer_rows": layer_rows, "quarantined_total": quarantined_total,
        "pipeline_24h": {
            "runs": len(done) + failed, "completed": len(done), "failed": failed,
            "noop_checks": sum(1 for r in runs_24h if r.get("status") == "noop"),
            "success_rate": (len(done) / (len(done) + failed)) if (done or failed) else None,
            "avg_quality": (sum(qs) / len(qs)) if qs else None,
            "min_quality": min(qs) if qs else None,
            "quarantined": quarantined_24h,
        },
        "latest_run": latest_run, "recent_runs": recent_runs,
    }


def _fallback_summary(d: dict) -> str:
    s = d["snap"]
    l7, p7 = s.get("last7") or {}, s.get("prior7") or {}
    p = d["pipeline_24h"]
    parts = [
        f"Over the last 7 completed days (to {s.get('latest_date', '—')}) the enterprise booked {_money(l7.get('revenue'))} "
        f"in revenue across {l7.get('orders', 0):,} orders"
        + (f", {_delta(s.get('delta_revenue_vs_prior7_pct'))} versus the prior week" if p7 else "") + ".",
        f"Average order value was {_money(l7.get('aov'))}, on-time delivery {_pct(l7.get('on_time_rate'))} "
        f"and the cancellation rate {_pct(l7.get('cancellation_rate'))}.",
        f"{d['low_stock_total']} SKUs are below their reorder point and {d['risky_total']} suppliers are delivering on time "
        f"less than 80% of the time.",
        f"In the last 24 hours the medallion pipeline completed {p['completed']} runs"
        + (f" with {p['failed']} failures" if p["failed"] else " with no failures")
        + (f" and an average data-quality score of {p['avg_quality']:.3f}" if p["avg_quality"] is not None else "")
        + f"; {p['quarantined']:,} records were quarantined for review.",
    ]
    return " ".join(parts)


async def summary(d: dict) -> tuple[str, bool]:
    """Returns (text, ai_written)."""
    fallback = _fallback_summary(d)
    s = d["snap"]
    facts = {
        "last7": {k: v for k, v in (s.get("last7") or {}).items() if k != "active_customers"},
        "prior7": {k: v for k, v in (s.get("prior7") or {}).items() if k != "active_customers"} or None,
        "latest_date": s.get("latest_date"),
        "delta_revenue_pct": s.get("delta_revenue_vs_prior7_pct"), "delta_orders_pct": s.get("delta_orders_vs_prior7_pct"),
        "delta_aov_pct": s.get("delta_aov_vs_prior7_pct"),
        "low_stock_skus": d["low_stock_total"], "suppliers_below_80pct_on_time": d["risky_total"],
        "recent_twin_events": [f"{e.get('title')} ({e.get('severity')})" for e in d["events"][:6]],
        "pipeline_last_24h": d["pipeline_24h"], "quarantined_total": d["quarantined_total"],
    }
    system = ("You are the chief data officer's analyst. Write a crisp executive summary for leadership: "
              "4-5 sentences and at most 110 words, plain prose, no markdown, no bullet points, no headings. "
              "Use ONLY the numbers provided and round them for readability (e.g. $384.7K, 6.0%); "
              "never invent figures. Pipeline 'runs' exclude no-op watermark checks. Lead with business performance, then operational risks, then data-platform health, "
              "and end with one recommended focus for the coming week.")
    try:
        text = await asyncio.wait_for(narrate.narrative(system, f"Facts (JSON): {facts}", fallback, max_tokens=4000), timeout=60)
    except Exception:  # timeout or provider error → deterministic summary
        logger.warning("executive summary narrative failed; using deterministic fallback", exc_info=True)
        return fallback, False
    text = (text or "").strip()
    if not text or text == fallback:
        return fallback, False
    return text.replace("**", "").replace("#", ""), True


# ---------------------------------------------------------------- pdf parts
def _table(rows: list[list], widths: list[float], align_right_from: int = 1, zebra: bool = True) -> Table:
    t = Table(rows, colWidths=widths, repeatRows=1)
    style = [
        ("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 7.5),
        ("TEXTCOLOR", (0, 0), (-1, 0), MUTED),
        ("BACKGROUND", (0, 0), (-1, 0), SOFT),
        ("FONT", (0, 1), (-1, -1), "Helvetica", 8.2),
        ("TEXTCOLOR", (0, 1), (-1, -1), INK),
        ("LINEBELOW", (0, 0), (-1, 0), 0.8, LINE),
        ("LINEBELOW", (0, 1), (-1, -1), 0.4, LINE),
        ("ALIGN", (align_right_from, 0), (-1, -1), "RIGHT"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 4.5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
        ("LEFTPADDING", (0, 0), (-1, -1), 6),
        ("RIGHTPADDING", (0, 0), (-1, -1), 6),
    ]
    if zebra:
        for i in range(2, len(rows), 2):
            style.append(("BACKGROUND", (0, i), (-1, i), colors.HexColor("#FBFCFE")))
    t.setStyle(TableStyle(style))
    return t


def _kpi_cards(d: dict) -> Table:
    s = d["snap"]
    l7, p7 = s.get("last7") or {}, s.get("prior7") or {}

    def card(label: str, value: str, delta: float | None, hint: str, good_up: bool = True) -> list:
        col = MUTED if delta is None else (GREEN if (delta >= 0) == good_up else RED)
        dl = f'<font color="{col.hexval().replace("0x", "#")}"><b>{_delta(delta)}</b></font> vs prior 7d' if delta is not None else hint
        return [Paragraph(label.upper(), ST["kpi_label"]), Paragraph(value, ST["kpi_value"]), Paragraph(dl, ST["kpi_hint"])]

    cards = [
        card("Revenue · 7d", _money(l7.get("revenue")), s.get("delta_revenue_vs_prior7_pct"), ""),
        card("Orders · 7d", f"{l7.get('orders', 0):,}", s.get("delta_orders_vs_prior7_pct"), ""),
        card("Avg order value", _money(l7.get("aov")), s.get("delta_aov_vs_prior7_pct"), ""),
        card("On-time delivery", _pct(l7.get("on_time_rate")), None,
             f"prior 7d {_pct(p7.get('on_time_rate'))}" if p7 else "7-day average"),
        card("Cancellation rate", _pct(l7.get("cancellation_rate")), s.get("delta_cancellation_rate_vs_prior7_pct"), "", good_up=False),
    ]
    w = CONTENT_W / 5
    t = Table([[c for c in cards]], colWidths=[w] * 5)
    t.setStyle(TableStyle([
        ("BOX", (0, 0), (-1, -1), 0.6, LINE),
        ("INNERGRID", (0, 0), (-1, -1), 0.6, LINE),
        ("BACKGROUND", (0, 0), (-1, -1), colors.white),
        ("LINEABOVE", (0, 0), (0, 0), 2.2, INDIGO),
        ("LINEABOVE", (1, 0), (1, 0), 2.2, SKY),
        ("LINEABOVE", (2, 0), (2, 0), 2.2, colors.HexColor("#10B981")),
        ("LINEABOVE", (3, 0), (3, 0), 2.2, colors.HexColor("#F59E0B")),
        ("LINEABOVE", (4, 0), (4, 0), 2.2, colors.HexColor("#EC4899")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
        ("LEFTPADDING", (0, 0), (-1, -1), 8),
    ]))
    return t


def _revenue_chart(daily: list[dict]) -> Drawing:
    h = 150
    dr = Drawing(CONTENT_W, h)
    if not daily:
        dr.add(String(CONTENT_W / 2, h / 2, "No completed days yet", textAnchor="middle", fontSize=9, fillColor=MUTED))
        return dr
    vals = [float(r.get("revenue", 0)) for r in daily]
    bc = VerticalBarChart()
    bc.x, bc.y, bc.width, bc.height = 42, 24, CONTENT_W - 52, h - 36
    bc.data = [vals]
    bc.strokeColor = None
    bc.bars[0].fillColor = INDIGO
    bc.bars[0].strokeColor = None
    bc.barSpacing = 1.2
    bc.valueAxis.valueMin = 0
    bc.valueAxis.valueMax = max(vals) * 1.15 if max(vals) > 0 else 1
    bc.valueAxis.labels.fontSize = 6.5
    bc.valueAxis.labels.fillColor = MUTED
    bc.valueAxis.labelTextFormat = lambda v: _money(v)
    bc.valueAxis.strokeColor = LINE
    bc.valueAxis.gridStrokeColor = LINE
    bc.valueAxis.visibleGrid = True
    bc.categoryAxis.categoryNames = [r["date"][5:] if i % 5 == 0 or i == len(daily) - 1 else "" for i, r in enumerate(daily)]
    bc.categoryAxis.labels.fontSize = 6.5
    bc.categoryAxis.labels.fillColor = MUTED
    bc.categoryAxis.strokeColor = LINE
    dr.add(bc)
    return dr


def _header_footer(meta: dict):
    def draw(canvas, doc):
        canvas.saveState()
        band_h = 30 * mm if doc.page == 1 else 11 * mm
        # gradient-like band: indigo → sky in thin vertical slices
        steps = 60
        for i in range(steps):
            t = i / (steps - 1)
            c = colors.Color(
                INDIGO_DARK.red + (SKY.red - INDIGO_DARK.red) * t,
                INDIGO_DARK.green + (SKY.green - INDIGO_DARK.green) * t,
                INDIGO_DARK.blue + (SKY.blue - INDIGO_DARK.blue) * t)
            canvas.setFillColor(c)
            canvas.rect(PAGE_W * i / steps, PAGE_H - band_h, PAGE_W / steps + 1, band_h, stroke=0, fill=1)
        canvas.setFillColor(colors.white)
        if doc.page == 1:
            canvas.setFont("Helvetica-Bold", 8)
            canvas.drawString(MARGIN, PAGE_H - 10 * mm, "DATAFORGE · ENTERPRISE DATA SIMULATION & INTELLIGENCE")
            canvas.setFont("Helvetica-Bold", 20)
            canvas.drawString(MARGIN, PAGE_H - 19 * mm, "Executive Report")
            canvas.setFont("Helvetica", 8.5)
            canvas.drawString(MARGIN, PAGE_H - 25 * mm,
                              f"Generated {meta['generated']} · data through {meta['as_of']} · prepared for {meta['by']}")
        else:
            canvas.setFont("Helvetica-Bold", 8.5)
            canvas.drawString(MARGIN, PAGE_H - 7 * mm, "DATAFORGE Executive Report")
            canvas.setFont("Helvetica", 8)
            canvas.drawRightString(PAGE_W - MARGIN, PAGE_H - 7 * mm, meta["generated"])
        canvas.setFillColor(MUTED)
        canvas.setFont("Helvetica", 7)
        canvas.drawString(MARGIN, 9 * mm, "Figures are computed from the platform's synthetic enterprise data (Gold marts, digital twin, pipeline runs).")
        canvas.drawRightString(PAGE_W - MARGIN, 9 * mm, f"Page {doc.page}")
        canvas.restoreState()
    return draw


def _sev(sev: str | None) -> str:
    c = {"critical": RED, "high": RED, "medium": AMBER}.get((sev or "").lower(), MUTED)
    return f'<font color="{c.hexval().replace("0x", "#")}"><b>{_esc((sev or "—").upper())}</b></font>'


def _status_color(status: str) -> str:
    return {"completed": "#15803D", "failed": "#B91C1C", "running": "#4338CA"}.get(status, "#64748B")


def _sev_status(status: str) -> str:
    return f'<font color="{_status_color(status)}"><b>{_esc(status.upper())}</b></font>'


def build_pdf(d: dict, summary_text: str, ai_written: bool, prepared_by: str) -> bytes:
    buf = io.BytesIO()
    meta = {
        "generated": datetime.now(timezone.utc).strftime("%b %d, %Y %H:%M UTC"),
        "as_of": d["snap"].get("latest_date") or "—",
        "by": prepared_by,
    }
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN,
                            topMargin=18 * mm, bottomMargin=16 * mm,
                            title="DATAFORGE Executive Report", author="DATAFORGE")
    story: list = [Spacer(1, 16 * mm)]  # clears the taller first-page header band
    P = lambda t, s="cell": Paragraph(t, ST[s])  # noqa: E731

    # 1 · Executive summary
    story.append(Paragraph("Executive summary", ST["h2"]))
    story.append(Paragraph(_esc(summary_text), ST["body"]))
    story.append(Paragraph("AI-written from the figures in this report." if ai_written
                           else "Automated summary generated from the figures in this report.", ST["muted"]))
    story.append(Spacer(1, 8))

    # 2 · Overview KPIs
    story.append(Paragraph("Business overview · last 7 completed days", ST["h2"]))
    story.append(_kpi_cards(d))
    story.append(Spacer(1, 10))
    story.append(KeepTogether([Paragraph("Daily revenue · last 30 completed days", ST["h2"]), _revenue_chart(d["daily"])]))

    # 3 · Digital twin
    lt = d["latest_tick"] or {}
    twin_block: list = [Paragraph("Digital twin", ST["h2"]),
                        Paragraph(f"Latest twin tick <b>#{lt.get('tick', '—')}</b> at {_when(lt.get('at'))}. "
                                  f"{d['low_stock_total']} SKUs below reorder point · {d['risky_total']} suppliers under 80% on-time"
                                  + (f" · {d['open_incidents']} open incidents" if d["open_incidents"] is not None else "") + ".",
                                  ST["body"]), Spacer(1, 6)]
    ev_rows = [["RECENT BUSINESS EVENT", "SEVERITY", "WHEN"]] + [
        [P(_esc(e.get("title", ""))), P(_sev(e.get("severity"))), P(_when(e.get("at")))] for e in d["events"]]
    if len(ev_rows) == 1:
        ev_rows.append([P("No twin events recorded yet."), "", ""])
    twin_block.append(_table(ev_rows, [CONTENT_W * 0.62, CONTENT_W * 0.14, CONTENT_W * 0.24], align_right_from=2))
    story.append(KeepTogether(twin_block))
    story.append(Spacer(1, 8))

    half = (CONTENT_W - 8) / 2
    ls_rows = [["INVENTORY AT RISK", "STOCK / REORDER"]] + [
        [P(_esc(p.get("name", ""))), f"{p.get('stock_level', 0)} / {p.get('reorder_point', 0)}"] for p in d["low_stock"]] \
        or [["INVENTORY AT RISK", ""]]
    rs_rows = [["SUPPLIER RISK", "ON-TIME · TRANSIT"]] + [
        [P(_esc(s.get("name", ""))), f"{_pct(s.get('on_time_rate'))} · {float(s.get('avg_transit_days') or 0):.1f}d"] for s in d["risky"]]
    if len(ls_rows) == 1:
        ls_rows.append([P("No SKUs below reorder point."), ""])
    if len(rs_rows) == 1:
        rs_rows.append([P("All suppliers at or above 80% on-time."), ""])
    pair = Table([[_table(ls_rows, [half * 0.66, half * 0.34]), _table(rs_rows, [half * 0.6, half * 0.4])]],
                 colWidths=[half + 4, half + 4])
    pair.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"), ("LEFTPADDING", (0, 0), (-1, -1), 0),
                              ("RIGHTPADDING", (0, 0), (0, 0), 8), ("RIGHTPADDING", (1, 0), (1, 0), 0)]))
    story.append(pair)

    # 4 · Pipeline quality
    p = d["pipeline_24h"]
    story.append(Paragraph("Data pipeline quality", ST["h2"]))
    hdr = ParagraphStyle("sh", parent=ST["kpi_label"], alignment=1, fontSize=6.5, leading=8)
    stats = [[Paragraph(h, hdr) for h in ("BRONZE<br/>RAW EVENTS", "SILVER<br/>ORDERS", "GOLD<br/>DAILY MARTS", "PIPELINE RUNS<br/>LAST 24H*",
                                            "SUCCESS RATE<br/>LAST 24H", "AVG QUALITY<br/>LAST 24H", "QUARANTINED<br/>LAST 24H")],
             [f"{v:,}" for v in d["layer_rows"].values()] + [
                 f"{p['runs']:,}", _pct(p["success_rate"]), f"{p['avg_quality']:.3f}" if p["avg_quality"] is not None else "—",
                 f"{p['quarantined']:,}"]]
    st = _table(stats, [CONTENT_W / 7] * 7, align_right_from=0, zebra=False)
    st.setStyle(TableStyle([("FONT", (0, 1), (-1, 1), "Helvetica-Bold", 10.5),
                            ("ALIGN", (0, 0), (-1, -1), "CENTER"), ("BOX", (0, 0), (-1, -1), 0.6, LINE)]))
    story.append(st)
    story.append(Paragraph(f"*Excludes {p['noop_checks']:,} no-op checks (nothing new to process). {d['quarantined_total']:,} records quarantined in total. "
                           f"Quality score = mean of completeness, uniqueness, validity and referential integrity per dataset.",
                           ST["muted"]))
    story.append(Spacer(1, 8))

    lr = d["latest_run"] or {}
    checks = (lr.get("quality") or {}).get("checks") or []
    q_rows = [["DATASET", "ROWS", "COMPLETE", "UNIQUE", "VALID", "REF. INTEGRITY", "SCORE"]]
    for c in checks:
        if not c.get("rows"):
            q_rows.append([c["dataset"], "0", "—", "—", "—", "—", P('<font color="#64748B">no new rows</font>')])
            continue
        sc = float(c.get("overall_score", 0))
        col = "#15803D" if sc >= 0.98 else "#B45309" if sc >= 0.9 else "#B91C1C"
        q_rows.append([c["dataset"], f"{c['rows']:,}", _pct(c.get("completeness")), _pct(c.get("uniqueness")),
                       _pct(c.get("validity")), _pct(c.get("referential_integrity")),
                       P(f'<para alignment="right"><font color="{col}"><b>{sc:.3f}</b></font></para>')])
    if len(q_rows) == 1:
        q_rows.append(["No completed pipeline run yet.", "", "", "", "", "", ""])
    story.append(KeepTogether([
        Paragraph(f"Quality gates · latest completed run {str(lr.get('id', '—'))[:8]} ({_when(lr.get('started_at'))})", ST["h2"]),
        _table(q_rows, [CONTENT_W * 0.25] + [CONTENT_W * 0.125] * 6)]))
    story.append(Spacer(1, 8))

    rr = [["RUN", "TRIGGER · MODE", "STATUS", "STARTED", "DURATION", "ROWS LANDED", "QUALITY"]]
    for r in d["recent_runs"]:
        q = (r.get("quality") or {}).get("overall_score")
        rr.append([str(r.get("id", ""))[:8], P(f"{_esc(str(r.get('trigger', '')).replace('_', ' '))} · {r.get('mode', '')}"),
                   P(_sev_status(str(r.get("status", "")))),
                   _when(r.get("started_at")), f"{(r.get('duration_ms') or 0) / 1000:.1f}s",
                   f"{((r.get('layers') or {}).get('bronze') or {}).get('rows_landed', 0):,}",
                   f"{q:.3f}" if q is not None else "—"])
    if len(rr) == 1:
        rr.append(["No pipeline runs yet.", "", "", "", "", "", ""])
    story.append(KeepTogether([Paragraph("Recent pipeline runs", ST["h2"]),
                               _table(rr, [CONTENT_W * w for w in (0.1, 0.23, 0.15, 0.19, 0.1, 0.12, 0.11)], align_right_from=4)]))

    hf = _header_footer(meta)
    doc.build(story, onFirstPage=hf, onLaterPages=hf)
    return buf.getvalue()


async def executive_report(prepared_by: str) -> bytes:
    d = await collect()
    text, ai = await summary(d)
    return await asyncio.to_thread(build_pdf, d, text, ai, prepared_by)
