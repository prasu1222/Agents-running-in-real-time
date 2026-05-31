# ☕ Coffee Shop — Visual Agentic State Machine

A minimal prototype that visualizes agentic tool calls as characters moving around a coffee shop.

- **Barista** (brown) = Orchestrator
- **Supplier** (blue) = Data Tool
- **Manager** (green) = Human-in-the-Loop

Backend = FastAPI + WebSocket. Frontend = single-file Phaser.js. Storage = CSV files (no database).

## Setup (Python 3.12, Windows PowerShell)

```powershell
cd coffee-agent
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn backend.main:app --reload --port 8000
```

Then open `frontend/index.html` directly in a browser. It will connect to `ws://localhost:8000/ws`.

## Use it

1. Click **Run expensive query**.
2. Watch Barista announce → Supplier go to Storage → return with data.
3. Because order #3 has `amount=150 > 100`, Manager walks to the counter and the **Approve** button enables with a 60s drain bar.
4. Click Approve, or wait — timeout = auto-approve.
5. Barista walks to Pickup and serves "Order ready ☕".
6. Inspect `data/processed.csv` and `data/approvals.csv` for the side effects.

## Files

```
coffee-agent/
├── backend/
│   ├── main.py        # FastAPI app + orchestrator state machine
│   ├── tools.py       # 3 async dummy tools (CSV-backed)
│   └── protocol.py    # Event dataclass + ack-gating Session
├── data/
│   ├── orders.csv     # seeded
│   ├── processed.csv  # written by process_logic
│   └── approvals.csv  # appended by request_approval
├── frontend/index.html
└── requirements.txt
```

## Protocol (gated animation)

Backend emits events with `requires_ack: true` and **awaits** an ack before continuing. Parallel moves use `asyncio.gather` over multiple emits. Approval messages double as the ack for `wait_approval` events. Timeout → auto-approve.
