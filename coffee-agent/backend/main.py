"""FastAPI app + WebSocket orchestrator for the Coffee Shop visualizer."""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

import pandas as pd
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from .protocol import Event, Session
from .tools import ORDERS_CSV, PROCESSED_CSV, APPROVALS_CSV, fetch_data, process_logic, request_approval

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

CUSTOMER_COLORS = [0xef4444, 0xf59e0b, 0xa855f7, 0x06b6d4, 0xec4899, 0x84cc16, 0xf472b6, 0x14b8a6]

# ----- shop economics / day cycle -----
DAY_LENGTH_SEC = 5 * 60          # one in-game day = 5 real minutes
INVENTORY_START = 8              # beans in storage at start of day
INVENTORY_LOW = 3                # restock approval triggered at/under this
RESTOCK_AMOUNT = 8               # how much a single supplier run brings back
COST_PER_BEAN = 1.50             # what restock costs the shop


TOOL_REGISTRY = {
    "fetch_data":       {"station": "storage",  "icon": "DB",     "label": "Inventory DB"},
    "process_logic":    {"station": "counter",  "icon": "FN",     "label": "Order Processor"},
    "request_approval": {"station": "office",   "icon": "HITL",   "label": "Manager Approval"},
    "serve_order":      {"station": "pickup",   "icon": "OUT",    "label": "Serve / Output"},
    "collect_cash":     {"station": "register", "icon": "CASH",   "label": "Register"},
    "restock":          {"station": "external", "icon": "TRUCK",  "label": "External Supplier"},
}


@dataclass
class DayState:
    day_num: int = 1
    started_at: float = field(default_factory=time.time)
    inventory: int = INVENTORY_START
    revenue: float = 0.0
    orders_served: int = 0
    orders_rejected: int = 0
    restocks: int = 0
    restock_cost: float = 0.0
    approvals_requested: int = 0
    approvals_auto: int = 0

    def remaining(self) -> float:
        return max(0.0, DAY_LENGTH_SEC - (time.time() - self.started_at))

    def is_over(self) -> bool:
        return self.remaining() <= 0

    def reset(self):
        self.day_num += 1
        self.started_at = time.time()
        self.inventory = INVENTORY_START
        self.revenue = 0.0
        self.orders_served = 0
        self.orders_rejected = 0
        self.restocks = 0
        self.restock_cost = 0.0
        self.approvals_requested = 0
        self.approvals_auto = 0


DAY_STATES: dict[int, DayState] = {}


def _day(s: Session) -> DayState:
    st = DAY_STATES.get(id(s))
    if st is None:
        st = DayState()
        DAY_STATES[id(s)] = st
    return st


async def _tool_event(s: Session, tool: str, customer: str, phase: str, ack: bool = False):
    """Emit a structured tool-call event so the UI can light up the station."""
    info = TOOL_REGISTRY[tool]
    await s.emit(Event(
        character="system",
        action="tool",
        location=info["station"],
        text=f"{info['label']} • {phase}",
        requires_ack=ack,
        extra={"tool": tool, "phase": phase, "customer": customer,
               "icon": info["icon"], "label": info["label"]},
    ))


async def _emit_inventory(s: Session) -> None:
    st = _day(s)
    await s.emit(Event(
        character="system", action="inventory", location="storage",
        text=f"Beans: {st.inventory}", requires_ack=False,
        extra={"inventory": st.inventory, "low": st.inventory <= INVENTORY_LOW},
    ))


async def _emit_day_clock(s: Session) -> None:
    st = _day(s)
    await s.emit(Event(
        character="system", action="day", location=None,
        text=f"Day {st.day_num} · {int(st.remaining())}s left", requires_ack=False,
        extra={"day": st.day_num, "remaining": int(st.remaining()),
               "length": DAY_LENGTH_SEC},
    ))


@app.get("/")
async def root():
    return {"status": "ok", "ws": "/ws"}


@app.get("/tools")
async def list_tools():
    return TOOL_REGISTRY


@app.get("/sales")
async def sales_summary():
    """Per-customer aggregated sales from orders.csv joined with processed.csv."""
    if not PROCESSED_CSV.exists():
        return {"customers": [], "totals": {"orders": 0, "revenue": 0.0, "approvals": 0}}
    proc = pd.read_csv(PROCESSED_CSV)
    orders = pd.read_csv(ORDERS_CSV)
    merged = proc.merge(orders[["order_id", "customer", "amount"]], on="order_id", how="left")
    by_cust = (
        merged.groupby("customer")
              .agg(orders=("order_id", "count"),
                   revenue=("computed_total", "sum"),
                   flagged=("flagged", "sum"))
              .reset_index()
              .sort_values("revenue", ascending=False)
    )
    customers = [
        {"customer": r.customer, "orders": int(r.orders),
         "revenue": round(float(r.revenue), 2), "flagged": int(r.flagged)}
        for r in by_cust.itertuples()
    ]
    approvals = 0
    if APPROVALS_CSV.exists():
        approvals = int(len(pd.read_csv(APPROVALS_CSV)))
    return {
        "customers": customers,
        "totals": {
            "orders": int(len(merged)),
            "revenue": round(float(merged["computed_total"].sum()), 2),
            "approvals": approvals,
        },
    }


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    session = Session(ws)
    await session.start()
    _day(session)
    clock_task = asyncio.create_task(_clock_loop(session))
    try:
        await _emit_inventory(session)
        await _emit_day_clock(session)
        while True:
            msg = await session.command_queue.get()
            cmd = msg.get("command") or msg.get("type")
            if cmd == "stop_live":
                session.stop_live()
            elif cmd == "start_live":
                session.start_live(lambda: run_random_customer(session))
            elif cmd == "expensive_query" and not session.live_running:
                row = _pick_expensive_row()
                await run_customer_visit(session, row)
            elif cmd == "customer" and not session.live_running:
                await run_random_customer(session)
            elif cmd == "new_day":
                await _end_of_day(session, forced=True)
    except WebSocketDisconnect:
        pass
    finally:
        clock_task.cancel()
        DAY_STATES.pop(id(session), None)
        await session.stop()


async def _clock_loop(s: Session) -> None:
    """Tick the day clock once a second; trigger end-of-day when timer expires."""
    end_of_day_running = False
    try:
        while True:
            await asyncio.sleep(1.0)
            await _emit_day_clock(s)
            st = _day(s)
            if st.is_over() and not end_of_day_running:
                end_of_day_running = True
                try:
                    await _end_of_day(s)
                finally:
                    end_of_day_running = False
    except asyncio.CancelledError:
        pass


# ===================== orchestration =====================

def _pick_expensive_row() -> pd.Series:
    df = pd.read_csv(ORDERS_CSV)
    high = df[df["amount"] > 100]
    return high.iloc[0] if not high.empty else df.iloc[0]


def _pick_random_row() -> pd.Series:
    df = pd.read_csv(ORDERS_CSV)
    return df.sample(1).iloc[0]


async def run_random_customer(s: Session) -> None:
    if _day(s).is_over():
        return
    await run_customer_visit(s, _pick_random_row())


async def _restock_flow(s: Session, requested_by: str) -> None:
    """Maker asks Manager for restock approval; Supplier walks to External and back."""
    st = _day(s)

    # 1. Maker walks to office to ask for approval
    await s.emit(Event("barista_maker", "move", "office", extra={"customer": requested_by}))
    await s.emit(Event("barista_maker", "say", "office",
                       f"Beans low ({st.inventory}) — restock?", extra={"customer": requested_by}))

    await _tool_event(s, "request_approval", requested_by, "start")
    st.approvals_requested += 1
    approved, timed_out = await request_approval(s, f"restock@inv={st.inventory}")
    await _tool_event(s, "request_approval", requested_by, "end")
    if timed_out:
        st.approvals_auto += 1

    verdict = "Approved (auto)" if timed_out else ("Approved" if approved else "Rejected")
    await s.emit(Event("manager", "say", "office", verdict, extra={"customer": requested_by}))
    await s.emit(Event("barista_maker", "move", "counter", extra={"customer": requested_by}))

    if not approved:
        return

    # 2. Supplier goes outside to External Supplier and brings beans back
    await _tool_event(s, "restock", requested_by, "start")
    await s.emit(Event("supplier", "move", "external", extra={"customer": requested_by}))
    await s.emit(Event("supplier", "say", "external",
                       f"Picking up {RESTOCK_AMOUNT} bags", extra={"customer": requested_by}))
    await asyncio.sleep(0.4)
    await s.emit(Event("supplier", "move", "storage", extra={"customer": requested_by}))
    st.inventory += RESTOCK_AMOUNT
    st.restocks += 1
    st.restock_cost += RESTOCK_AMOUNT * COST_PER_BEAN
    await s.emit(Event("supplier", "say", "storage",
                       f"Restocked +{RESTOCK_AMOUNT}", extra={"customer": requested_by}))
    await _emit_inventory(s)
    await _tool_event(s, "restock", requested_by, "end")


async def run_customer_visit(s: Session, row: pd.Series) -> None:
    st = _day(s)
    if st.is_over():
        return

    name = str(row["customer"])
    amount = float(row["amount"])
    color = random.choice(CUSTOMER_COLORS)

    # 1. Customer enters from the LEFT entry door
    await s.emit(Event("customer", "spawn", "entry", text=name,
                       extra={"color": color, "customer": name}))
    await s.emit(Event("customer", "move", "counter", extra={"customer": name}))
    await s.emit(Event("customer", "say", "counter",
                       f"Hi! I'd like a ${amount:.0f} order", extra={"customer": name}))

    # 2. Maker greets
    await s.emit(Event("barista_maker", "say", "counter",
                       f"Coming up, {name}!", extra={"customer": name}))

    # 3. Supplier checks storage
    await s.emit(Event("supplier", "move", "storage", extra={"customer": name}))
    await _tool_event(s, "fetch_data", name, "start")
    await fetch_data()
    await _tool_event(s, "fetch_data", name, "end")
    await s.emit(Event("supplier", "say", "storage",
                       f"{st.inventory} beans on hand", extra={"customer": name}))

    # 4. If inventory low → restock approval flow before serving
    if st.inventory <= INVENTORY_LOW:
        await _restock_flow(s, requested_by=name)

    # 5. Make the coffee — consumes 1 bean
    await _tool_event(s, "process_logic", name, "start")
    await process_logic(pd.DataFrame([row]))
    st.inventory = max(0, st.inventory - 1)
    await _emit_inventory(s)
    await _tool_event(s, "process_logic", name, "end")

    await _tool_event(s, "serve_order", name, "start")
    await s.emit(Event("barista_maker", "move", "pickup", extra={"customer": name}))
    await s.emit(Event("barista_maker", "say", "pickup", "Order ready ☕", extra={"customer": name}))
    await s.emit(Event("customer", "move", "pickup", extra={"customer": name}))
    await s.emit(Event("customer", "say", "pickup", "Thanks!", extra={"customer": name}))
    await _tool_event(s, "serve_order", name, "end")
    await s.emit(Event("barista_maker", "move", "counter", extra={"customer": name}))

    # 6. Customer pays at the cashier
    await s.emit(Event("customer", "move", "register", extra={"customer": name}))
    await _tool_event(s, "collect_cash", name, "start")
    await s.emit(Event("barista_cashier", "say", "register",
                       f"That's ${amount:.2f}", extra={"customer": name}))
    await s.emit(Event("customer", "say", "register", "Here you go!", extra={"customer": name}))
    st.revenue += amount
    st.orders_served += 1
    await s.emit(Event("barista_cashier", "cash", "register",
                       f"+${amount:.2f}", requires_ack=False,
                       extra={"amount": amount, "customer": name}))
    await _tool_event(s, "collect_cash", name, "end")

    # 7. Customer leaves through the RIGHT door
    await s.emit(Event("customer", "move", "door", extra={"customer": name}))
    await s.emit(Event("customer", "despawn", "door", requires_ack=False,
                       extra={"customer": name}))


async def _end_of_day(s: Session, forced: bool = False) -> None:
    """All staff converge at office; manager presents the daily report; reset."""
    st = _day(s)
    if not st.is_over() and not forced:
        return

    was_live = s.live_running
    s.stop_live()

    await s.emit(Event("barista_maker", "move", "office", requires_ack=False))
    await s.emit(Event("barista_cashier", "move", "office", requires_ack=False))
    await s.emit(Event("supplier", "move", "office", requires_ack=False))
    await asyncio.sleep(0.6)

    net = st.revenue - st.restock_cost
    await s.emit(Event("manager", "say", "office",
                       f"Day {st.day_num} report:", requires_ack=False,
                       extra={"customer": "—"}))
    report = {
        "day": st.day_num,
        "revenue": round(st.revenue, 2),
        "restock_cost": round(st.restock_cost, 2),
        "net_savings": round(net, 2),
        "orders_served": st.orders_served,
        "orders_rejected": st.orders_rejected,
        "restocks": st.restocks,
        "approvals_requested": st.approvals_requested,
        "approvals_auto": st.approvals_auto,
        "inventory_left": st.inventory,
    }
    await s.emit(Event(
        character="manager", action="report", location="office",
        text=f"Day {st.day_num} closed", requires_ack=False, extra=report,
    ))

    st.reset()
    await _emit_inventory(s)
    await _emit_day_clock(s)

    await s.emit(Event("barista_maker", "move", "counter", requires_ack=False))
    await s.emit(Event("barista_cashier", "move", "register", requires_ack=False))
    await s.emit(Event("supplier", "move", "storage", requires_ack=False))

    if was_live:
        s.start_live(lambda: run_random_customer(s))
