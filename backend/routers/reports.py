"""Leadership reporting: one-click executive PDF."""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Response

from clerk_auth import require_user
from engine import report

router = APIRouter(prefix="/reports", tags=["reports"])


@router.get("/executive.pdf")
async def executive_pdf(user: dict = Depends(require_user)):
    claims = user.get("claims") or {}
    prepared_by = claims.get("email") or claims.get("name") or "DATAFORGE leadership"
    pdf = await report.executive_report(prepared_by)
    fname = f"dataforge-executive-report-{datetime.now(timezone.utc):%Y-%m-%d}.pdf"
    return Response(content=pdf, media_type="application/pdf",
                    headers={"Content-Disposition": f'attachment; filename="{fname}"', "Cache-Control": "no-store"})
