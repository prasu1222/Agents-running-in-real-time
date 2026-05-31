"""Three async dummy tools, all CSV-backed. No database."""
from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path

import pandas as pd

from .protocol import Event, Session

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
ORDERS_CSV = DATA_DIR / "orders.csv"
PROCESSED_CSV = DATA_DIR / "processed.csv"
APPROVALS_CSV = DATA_DIR / "approvals.csv"


async def fetch_data() -> pd.DataFrame:
    await asyncio.sleep(0.4)
    return pd.read_csv(ORDERS_CSV)


async def process_logic(df: pd.DataFrame) -> pd.DataFrame:
    await asyncio.sleep(0.4)
    out = pd.DataFrame({
        "order_id": df["order_id"],
        "computed_total": (df["amount"] * 1.1).round(2),
        "flagged": df["amount"] > 100,
    })
    out.to_csv(PROCESSED_CSV, index=False)
    return out


async def request_approval(session: Session, reason: str) -> tuple[bool, bool]:
    """Emit wait_approval to the Manager; return (approved, was_timeout)."""
    await asyncio.sleep(0.2)
    evt = Event(
        character="manager",
        action="wait_approval",
        location="counter",
        text=f"Approve? ({reason})",
    )
    await session.ws.send_json(evt.to_json())  # don't await ack — approval IS the ack

    # Detect timeout vs explicit click by racing the approval future ourselves.
    import asyncio as _a
    loop = _a.get_running_loop()
    fut = loop.create_future()
    session._pending_approvals[evt.event_id] = fut
    timed_out = False
    try:
        approved = await _a.wait_for(fut, timeout=60.0)
    except _a.TimeoutError:
        session._pending_approvals.pop(evt.event_id, None)
        approved = True
        timed_out = True

    _append_approval_row(evt.event_id, approved, reason + (" [auto]" if timed_out else ""))
    return approved, timed_out


def _append_approval_row(event_id: str, approved: bool, reason: str) -> None:
    row = pd.DataFrame([{
        "event_id": event_id,
        "timestamp": datetime.utcnow().isoformat(timespec="seconds"),
        "approved": approved,
        "reason": reason,
    }])
    if APPROVALS_CSV.exists():
        row.to_csv(APPROVALS_CSV, mode="a", header=False, index=False)
    else:
        row.to_csv(APPROVALS_CSV, index=False)
